from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
import inspect
import json
import logging
import os
from pathlib import Path
import re
import sys
import threading
import time
from typing import Any, Iterator
import uuid

import boto3
from botocore.exceptions import ClientError
import clickhouse_connect
import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

try:
    from serving.migrations import (
        GENERATION_TABLE_SHORTS,
        STREAM_GENERATION_TABLE_SHORTS,
        ensure_and_migrate_clickhouse_schema,
        ensure_stream_serving_schema,
        fetch_batch_publication_rows,
        fetch_stream_publication_rows,
        get_stream_create_sql,
        rank_batch_generations,
        rank_stream_generations,
        resolve_active_generation,
        resolve_active_stream_generation,
        validate_identifier,
    )
except ImportError:
    from migrations import (  # type: ignore[no-redef]
        GENERATION_TABLE_SHORTS,
        STREAM_GENERATION_TABLE_SHORTS,
        ensure_and_migrate_clickhouse_schema,
        ensure_stream_serving_schema,
        fetch_batch_publication_rows,
        fetch_stream_publication_rows,
        get_stream_create_sql,
        rank_batch_generations,
        rank_stream_generations,
        resolve_active_generation,
        resolve_active_stream_generation,
        validate_identifier,
    )

try:
    from processing.common.manifest import (
        REQUIRED_GOLD_TABLES,
        REQUIRED_STREAM_TABLES,
        ManifestValidationError,
        normalize_warehouse_root,
        validate_publication_manifest,
        validate_stream_manifest,
    )
    from processing.common.s3a import (
        is_s3_not_found_error as _is_not_found_error,
        is_s3_precondition_error as _is_precondition_failed,
        resolve_s3_endpoint,
    )
    from processing.common.time_utils import (
        coerce_utc_datetime as _coerce_utc_datetime,
        parse_utc_date,
    )
except ImportError:
    _repo_root = str(Path(__file__).resolve().parents[1])
    if _repo_root not in sys.path:
        sys.path.insert(0, _repo_root)
    from processing.common.manifest import (
        REQUIRED_GOLD_TABLES,
        REQUIRED_STREAM_TABLES,
        ManifestValidationError,
        normalize_warehouse_root,
        validate_publication_manifest,
        validate_stream_manifest,
    )
    from processing.common.s3a import (
        is_s3_not_found_error as _is_not_found_error,
        is_s3_precondition_error as _is_precondition_failed,
        resolve_s3_endpoint,
    )
    from processing.common.time_utils import (
        coerce_utc_datetime as _coerce_utc_datetime,
        parse_utc_date,
    )


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

DEFAULT_BATCH_ROWS = 200_000
DEFAULT_CREDENTIAL_REFRESH_SECONDS = 900
DEFAULT_EXPIRY_BUFFER_SECONDS = 300

TABLE_SYNC_SPECS: tuple[tuple[str, str, str | None], ...] = (
    ("pageviews_daily", "gold_pageviews_daily", "total_views"),
    ("hourly_traffic_summary", "gold_hourly_traffic_summary", "total_views"),
    ("pageviews_hourly_top", "gold_pageviews_hourly_top", "hourly_views"),
    ("attention_bursts", "gold_attention_bursts", "hourly_views"),
)


class StalePublicationError(ValueError):
    """Raised when a publication attempts to move cutoff_hour backwards without allow_rollback."""


_PUBLISHER_LOCKS: dict[tuple[str, str], threading.Lock] = {}
_PUBLISHER_LOCKS_GUARD = threading.Lock()


def _get_process_publisher_lock(database: str, mode: str) -> threading.Lock:
    key = (database, mode)
    with _PUBLISHER_LOCKS_GUARD:
        lock = _PUBLISHER_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PUBLISHER_LOCKS[key] = lock
        return lock


def _check_cutoff_monotonicity(
    prev_gen: dict[str, Any] | None,
    manifest: dict[str, Any] | None,
    *,
    allow_rollback: bool,
) -> None:
    if allow_rollback or prev_gen is None or manifest is None:
        return
    prev_cutoff = _coerce_utc_datetime(prev_gen.get("cutoff_hour"))
    new_cutoff = _coerce_utc_datetime(manifest.get("cutoff_hour"))
    if prev_cutoff is not None and new_cutoff is not None and new_cutoff < prev_cutoff:
        raise StalePublicationError(
            f"Refusing backwards cutoff_hour {manifest.get('cutoff_hour')!r} < "
            f"active {prev_gen.get('cutoff_hour')!r}; pass allow_rollback=True / --allow-rollback to override."
        )


def _max_published_at(rows: list[dict[str, Any]]) -> datetime | None:
    max_dt: datetime | None = None
    for row in rows:
        dt = _coerce_utc_datetime(row.get("published_at"))
        if dt is not None and (max_dt is None or dt > max_dt):
            max_dt = dt
    return max_dt


def _compute_monotonic_commit_ts(
    prev_gen: dict[str, Any] | None,
    *,
    max_log_ts: datetime | None = None,
) -> datetime:
    commit_ts = datetime.now(timezone.utc)
    floor_dt: datetime | None = _coerce_utc_datetime(max_log_ts)
    if prev_gen is not None:
        prev_dt = _coerce_utc_datetime(prev_gen.get("published_at"))
        if prev_dt is not None and (floor_dt is None or prev_dt > floor_dt):
            floor_dt = prev_dt
    if floor_dt is not None and commit_ts <= floor_dt:
        commit_ts = floor_dt + timedelta(seconds=1)
    return commit_ts


def _put_lock_conditional(
    s3_client: Any,
    bucket: str,
    lock_key: str,
    body: bytes,
    expected_etag: str,
    verify_owner: str | None = None,
) -> str:
    """Write lock payload conditioned on ETag; verifies ownership before any Ceph-RGW fallback."""
    try:
        put_resp = s3_client.put_object(
            Bucket=bucket,
            Key=lock_key,
            Body=body,
            ContentType="application/json",
            IfMatch=expected_etag,
        )
    except ClientError as put_exc:
        check_resp = s3_client.get_object(Bucket=bucket, Key=lock_key)
        cur_etag = str(check_resp.get("ETag") or "").strip()
        if cur_etag != expected_etag:
            raise put_exc
        if verify_owner is not None:
            cur_raw = check_resp["Body"].read()
            cur_doc = json.loads(cur_raw.decode("utf-8") if isinstance(cur_raw, bytes) else cur_raw)
            if cur_doc.get("owner_id") != verify_owner:
                raise put_exc
        stripped_etag = expected_etag.strip('"')
        if stripped_etag and stripped_etag != expected_etag:
            try:
                put_resp = s3_client.put_object(
                    Bucket=bucket,
                    Key=lock_key,
                    Body=body,
                    ContentType="application/json",
                    IfMatch=stripped_etag,
                )
            except ClientError:
                put_resp = s3_client.put_object(
                    Bucket=bucket,
                    Key=lock_key,
                    Body=body,
                    ContentType="application/json",
                )
        else:
            put_resp = s3_client.put_object(
                Bucket=bucket,
                Key=lock_key,
                Body=body,
                ContentType="application/json",
            )
    return str((put_resp or {}).get("ETag") or "").strip()


@contextmanager
def acquire_publisher_lock(
    *,
    s3_client: Any = None,
    bucket: str = "",
    warehouse_prefix: str = "iceberg-warehouse",
    database: str = "wiki_obs",
    mode: str = "batch",
    owner_id: str | None = None,
    lock_ttl_seconds: int = 600,
    wait_timeout_seconds: float = 10.0,
    lock_wait_seconds: float | None = None,
    lock_prefix: str = "",
    renew_interval_seconds: float | None = None,
):
    """Serialize publishers targeting the same ClickHouse database and serving mode.

    Lock lease assumptions beyond ``lock_ttl_seconds`` (default 600s):
    - When ``lock_ttl_seconds > 0``, a background daemon renews the S3 lease every
      ``min(60, lock_ttl_seconds / 3)`` seconds via conditional ``IfMatch`` while work runs.
    - If a paused or slow writer stalls (or renewal fails) past 600s, another publisher may
      reclaim the S3 lock atomically via conditional ``IfMatch``; late exit by the stalled writer
      attempts conditional release with its own ETag and cannot delete the successor's lock.
    - Cutoff-first generation ranking in ``resolve_active_*`` / GC / pin reconciliation
      prevents an out-of-order older-cutoff commit from superseding a newer cutoff in
      readers, GC, or pins, because ClickHouse ``INSERT`` does not enforce server-side
      fencing tokens. Multi-week backfills expected to exceed 600s must either serialize
      via external scheduling or increase ``lock_ttl_seconds``.
    """
    effective_wait = float(wait_timeout_seconds if lock_wait_seconds is None else lock_wait_seconds)
    proc_lock = _get_process_publisher_lock(database, mode)
    acquired_proc = proc_lock.acquire(timeout=effective_wait)
    if not acquired_proc:
        raise RuntimeError(f"Timed out waiting for in-process publisher lock ({database}, {mode}).")

    s3_locked = False
    acquired_etag = ""
    acquired_at_iso = ""
    state_lock = threading.Lock()
    renew_stop = threading.Event()
    renew_thread: threading.Thread | None = None
    resolved_lock_prefix = lock_prefix.strip("/") or f"{warehouse_prefix.strip('/')}/locks"
    lock_key = f"{resolved_lock_prefix}/serving_pub_{mode}_{database}.lock.json"
    holder = owner_id or f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
    try:
        if s3_client is not None and bucket and hasattr(s3_client, "put_object") and hasattr(s3_client, "get_object"):
            deadline = time.monotonic() + max(0.0, effective_wait)
            while True:
                now = datetime.now(timezone.utc)
                now_iso = now.strftime("%Y-%m-%dT%H:%M:%SZ")
                exp_iso = (now + timedelta(seconds=lock_ttl_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
                body = json.dumps(
                    {
                        "schema_version": 1,
                        "owner_id": holder,
                        "database": database,
                        "mode": mode,
                        "status": "HELD",
                        "acquired_at": now_iso,
                        "expires_at": exp_iso,
                        "updated_at": now_iso,
                    },
                    sort_keys=True,
                ).encode("utf-8")
                try:
                    put_resp = s3_client.put_object(
                        Bucket=bucket,
                        Key=lock_key,
                        Body=body,
                        ContentType="application/json",
                        IfNoneMatch="*",
                    )
                    acquired_etag = str((put_resp or {}).get("ETag") or "").strip()
                    acquired_at_iso = now_iso
                    s3_locked = True
                    break
                except TypeError:
                    # Lightweight test stub without IfNoneMatch parameter: keep process-level lock.
                    break
                except ClientError as exc:
                    if not _is_precondition_failed(exc):
                        raise
                    reclaimed = False
                    try:
                        resp = s3_client.get_object(Bucket=bucket, Key=lock_key)
                        existing_etag = str(resp.get("ETag") or "").strip()
                        raw_body = resp["Body"].read()
                        existing = json.loads(
                            raw_body.decode("utf-8") if isinstance(raw_body, bytes) else raw_body
                        )
                        existing_status = str(existing.get("status") or "HELD").upper()
                        exp_dt = _coerce_utc_datetime(existing.get("expires_at"))
                        takeover_allowed = existing_status == "RELEASED" or (
                            exp_dt is not None and exp_dt <= datetime.now(timezone.utc)
                        )
                        if takeover_allowed and existing_etag:
                            acquired_etag = _put_lock_conditional(
                                s3_client, bucket, lock_key, body, existing_etag
                            )
                            acquired_at_iso = now_iso
                            s3_locked = True
                            break
                    except ClientError as inner_exc:
                        if _is_precondition_failed(inner_exc) or _is_not_found_error(inner_exc):
                            reclaimed = True
                    except Exception:
                        pass
                    if time.monotonic() >= deadline:
                        raise RuntimeError(
                            f"Timed out waiting for S3 publisher lock s3://{bucket}/{lock_key}."
                        ) from exc
                    if reclaimed:
                        time.sleep(0.05)
                        continue
                    time.sleep(0.05)

            if s3_locked and acquired_etag and lock_ttl_seconds > 0:
                interval = (
                    min(60.0, float(lock_ttl_seconds) / 3.0)
                    if renew_interval_seconds is None
                    else float(renew_interval_seconds)
                )
                if interval > 0:
                    def _renew_loop() -> None:
                        nonlocal acquired_etag
                        while not renew_stop.wait(interval):
                            with state_lock:
                                if not s3_locked or not acquired_etag or renew_stop.is_set():
                                    break
                                r_now = datetime.now(timezone.utc)
                                r_now_iso = r_now.strftime("%Y-%m-%dT%H:%M:%SZ")
                                r_exp_iso = (r_now + timedelta(seconds=lock_ttl_seconds)).strftime(
                                    "%Y-%m-%dT%H:%M:%SZ"
                                )
                                renew_body = json.dumps(
                                    {
                                        "schema_version": 1,
                                        "owner_id": holder,
                                        "database": database,
                                        "mode": mode,
                                        "status": "HELD",
                                        "acquired_at": acquired_at_iso or r_now_iso,
                                        "expires_at": r_exp_iso,
                                        "updated_at": r_now_iso,
                                    },
                                    sort_keys=True,
                                ).encode("utf-8")
                                try:
                                    new_etag = _put_lock_conditional(
                                        s3_client,
                                        bucket,
                                        lock_key,
                                        renew_body,
                                        acquired_etag,
                                        verify_owner=holder,
                                    )
                                    if new_etag:
                                        acquired_etag = new_etag
                                except Exception as renew_exc:
                                    logger.warning(
                                        "Publisher lock renewal stopped for s3://%s/%s (%s)",
                                        bucket,
                                        lock_key,
                                        type(renew_exc).__name__,
                                    )
                                    break

                    renew_thread = threading.Thread(
                        target=_renew_loop, daemon=True, name="publisher-lock-renew"
                    )
                    renew_thread.start()
        yield
    finally:
        renew_stop.set()
        if renew_thread is not None:
            renew_thread.join(timeout=2.0)
        with state_lock:
            if s3_locked and acquired_etag:
                now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                release_body = json.dumps(
                    {
                        "schema_version": 1,
                        "owner_id": holder,
                        "database": database,
                        "mode": mode,
                        "status": "RELEASED",
                        "expires_at": now_iso,
                        "updated_at": now_iso,
                    },
                    sort_keys=True,
                ).encode("utf-8")
                try:
                    _put_lock_conditional(
                        s3_client,
                        bucket,
                        lock_key,
                        release_body,
                        acquired_etag,
                        verify_owner=holder,
                    )
                except Exception as exc:
                    logger.warning(
                        "Publisher lock release skipped or lost ownership for s3://%s/%s (%s)",
                        bucket,
                        lock_key,
                        type(exc).__name__,
                    )
        proc_lock.release()


def _coerce_expiry_utc(expiry: Any) -> datetime | None:
    if expiry is None:
        return None
    if isinstance(expiry, datetime):
        if expiry.tzinfo is None:
            return expiry.replace(tzinfo=timezone.utc)
        return expiry.astimezone(timezone.utc)
    if isinstance(expiry, str) and expiry.strip():
        text = expiry.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc)
        except ValueError:
            return None
    return None


def get_iceberg_s3_properties_with_expiry(
    region: str,
) -> tuple[dict[str, str], datetime | None, Any]:
    """Fetch fresh AWS credentials plus optional expiry timestamp from boto3."""
    session = boto3.Session(region_name=region)
    creds = session.get_credentials()
    if creds is None:
        raise RuntimeError("Missing object storage credentials.")
    frozen = creds.get_frozen_credentials()
    props = {
        "s3.region": region,
        "s3.access-key-id": frozen.access_key,
        "s3.secret-access-key": frozen.secret_key,
    }
    if frozen.token:
        props["s3.session-token"] = frozen.token
    s3_endpoint = resolve_s3_endpoint(region)
    if s3_endpoint:
        props["s3.endpoint"] = s3_endpoint
        props["s3.path-style-access"] = (
            os.environ.get("S3_PATH_STYLE_ACCESS", "true").strip() or "true"
        )
    expiry = _coerce_expiry_utc(getattr(creds, "_expiry_time", None))
    return props, expiry, creds


def get_iceberg_s3_properties(region: str) -> dict[str, str]:
    """Fetch fresh AWS credentials from boto3 session for PyIceberg FileIO."""
    props, _, _ = get_iceberg_s3_properties_with_expiry(region)
    return props


class CredentialRefreshManager:
    """Tracks temporary AWS credential lifetime and refreshes proactively during long loads."""

    def __init__(
        self,
        region: str,
        refresh_interval_seconds: int = DEFAULT_CREDENTIAL_REFRESH_SECONDS,
        expiry_buffer_seconds: int = DEFAULT_EXPIRY_BUFFER_SECONDS,
        monotonic_fn=None,
        now_fn=None,
    ) -> None:
        self.region = region
        self.refresh_interval_seconds = max(1, int(refresh_interval_seconds))
        self.expiry_buffer_seconds = max(0, int(expiry_buffer_seconds))
        self._monotonic = monotonic_fn or time.monotonic
        self._now = now_fn or (lambda: datetime.now(timezone.utc))
        self._props: dict[str, str] | None = None
        self._expiry: datetime | None = None
        self._creds: Any = None
        self._last_refresh_mono: float = 0.0
        self.refresh_count: int = 0

    def needs_refresh(self) -> bool:
        if self._props is None:
            return True
        if self._creds is not None:
            refresh_needed = getattr(self._creds, "refresh_needed", None)
            if callable(refresh_needed):
                try:
                    if refresh_needed():
                        return True
                except Exception:
                    return True
        if self._expiry is not None:
            remaining = (self._expiry - self._now()).total_seconds()
            if remaining <= self.expiry_buffer_seconds:
                return True
        if (self._monotonic() - self._last_refresh_mono) >= self.refresh_interval_seconds:
            return True
        return False

    def get_properties(self, force: bool = False) -> dict[str, str]:
        if force or self.needs_refresh():
            props, expiry, creds = get_iceberg_s3_properties_with_expiry(self.region)
            self._props = props
            self._expiry = expiry
            self._creds = creds
            self._last_refresh_mono = self._monotonic()
            self.refresh_count += 1
        assert self._props is not None
        return dict(self._props)


def _is_expired_token_error(exc: Exception) -> bool:
    if isinstance(exc, ClientError):
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in ("ExpiredToken", "ExpiredTokenException", "RequestExpired", "InvalidToken"):
            return True
    msg = str(exc)
    return any(
        needle in msg
        for needle in (
            "ExpiredToken",
            "ExpiredTokenException",
            "RequestExpired",
            "TokenRefreshRequired",
            "security token included in the request is expired",
        )
    )


def load_publication_manifest(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    manifest_uri: str = "",
    manifest_prefix: str = "manifests/gold",
) -> dict[str, Any] | None:
    """Load a committed Gold publication manifest from local path or S3."""
    if manifest_uri:
        if manifest_uri.startswith(("s3://", "s3a://")):
            stripped = re.sub(r"^s3a?://", "", manifest_uri)
            m_bucket, _, m_key = stripped.partition("/")
            obj = s3_client.get_object(Bucket=m_bucket, Key=m_key)
            return json.loads(obj["Body"].read().decode("utf-8"))
        return json.loads(Path(manifest_uri).read_text(encoding="utf-8"))

    key = f"{warehouse_prefix.strip('/')}/{manifest_prefix.strip('/')}/latest.json"
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    manifest = json.loads(obj["Body"].read().decode("utf-8"))
    logger.info(
        "Loaded Gold publication manifest s3://%s/%s (run_id=%s status=%s)",
        bucket,
        key,
        manifest.get("run_id"),
        manifest.get("status"),
    )
    return manifest


def load_stream_manifest(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    manifest_uri: str = "",
    session_id: str = "default",
    expected_catalog_type: str | None = None,
    expected_warehouse_root: str | None = None,
    expected_session_id: str | None = None,
) -> dict[str, Any] | None:
    """Load and strictly validate a Stream Serving Manifest v1 from local path or S3."""
    if manifest_uri:
        if manifest_uri.startswith(("s3://", "s3a://")):
            stripped = re.sub(r"^s3a?://", "", manifest_uri)
            m_bucket, _, m_key = stripped.partition("/")
            try:
                obj = s3_client.get_object(Bucket=m_bucket, Key=m_key)
            except ClientError as exc:
                status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                code = str(exc.response.get("Error", {}).get("Code", ""))
                if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                    return None
                raise
            raw = json.loads(obj["Body"].read().decode("utf-8"))
        else:
            p = Path(manifest_uri[len("file://"):] if manifest_uri.startswith("file://") else manifest_uri)
            if not p.exists():
                return None
            raw = json.loads(p.read_text(encoding="utf-8"))
    else:
        key = f"{warehouse_prefix.strip('/')}/manifests/stream/{session_id}/latest.json"
        try:
            obj = s3_client.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        raw = json.loads(obj["Body"].read().decode("utf-8"))

    return validate_stream_manifest(
        raw,
        expected_catalog_type=expected_catalog_type,
        expected_warehouse_root=expected_warehouse_root,
        expected_session_id=expected_session_id,
    )


def load_iceberg_static_table(
    s3_client,
    bucket: str,
    region: str,
    namespace: str,
    table: str,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    s3_properties: dict[str, str] | None = None,
    catalog_uri: str | None = None,
) -> StaticTable:
    """Resolve Iceberg table from HadoopCatalog metadata or an Iceberg REST Catalog."""
    props = s3_properties if s3_properties is not None else get_iceberg_s3_properties(region)
    if catalog_type == "rest":
        resolved_uri = (catalog_uri or os.getenv("ICEBERG_CATALOG_URI", "")).strip()
        if not resolved_uri:
            raise ValueError(
                "catalog_type='rest' requires catalog_uri (--catalog-uri or ICEBERG_CATALOG_URI)."
            )
        from pyiceberg.catalog import load_catalog

        cat = load_catalog(
            "lakehouse",
            type="rest",
            uri=resolved_uri,
            warehouse=f"s3://{bucket}/{warehouse_prefix.strip('/')}",
            **props,
        )
        logger.info("Resolved Iceberg table (%s): %s.%s via %s", catalog_type, namespace, table, resolved_uri)
        return cat.load_table(f"{namespace}.{table}")

    if catalog_type != "hadoop":
        raise ValueError(f"Unsupported catalog_type='{catalog_type}'. Supported types: 'hadoop', 'rest'.")

    hint_key = f"{warehouse_prefix}/{namespace}/{table}/metadata/version-hint.text"
    hint_obj = s3_client.get_object(Bucket=bucket, Key=hint_key)
    version = hint_obj["Body"].read().decode("utf-8").strip()
    metadata_uri = (
        f"s3://{bucket}/{warehouse_prefix}/{namespace}/{table}/metadata/v{version}.metadata.json"
    )
    logger.info("Resolved Iceberg metadata (%s): %s", catalog_type, metadata_uri)
    return StaticTable.from_metadata(metadata_uri, properties=props)


def iter_dates(start_date: date, end_date: date) -> Iterator[date]:
    """Yield every UTC date in [start_date, end_date] inclusive."""
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def ensure_clickhouse_schema(ch_client, database: str = "wiki_obs") -> dict[str, Any]:
    """Verify compatibility, safely migrate v1 schemas to v2, and create missing tables."""
    return ensure_and_migrate_clickhouse_schema(ch_client, database=database)


def _normalize_burst_arrow_batch(batch_table: pa.Table) -> pa.Table:
    """Fill default columns when loading older Iceberg attention_bursts snapshots."""
    num_rows = batch_table.num_rows
    if "baseline_observed_hours" not in batch_table.column_names:
        batch_table = batch_table.append_column(
            "baseline_observed_hours", pa.array([0] * num_rows, type=pa.uint16())
        )
    if "burst_active_hours" not in batch_table.column_names:
        batch_table = batch_table.append_column(
            "burst_active_hours", pa.array([0] * num_rows, type=pa.uint16())
        )
    return batch_table


def _iter_arrow_chunks(
    table: StaticTable,
    day_str: str,
    snapshot_id: int | None,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> Iterator[pa.Table]:
    """Stream strictly bounded-row Arrow tables (`chunk.num_rows <= batch_rows`) from PyIceberg."""
    if batch_rows < 1:
        raise ValueError(f"batch_rows must be >= 1, got {batch_rows}")
    scan = table.scan(
        row_filter=EqualTo("event_date", day_str),
        snapshot_id=snapshot_id,
    )
    reader = scan.to_arrow_batch_reader()
    buffered: list[Any] = []
    buffered_rows = 0
    for rec_batch in reader:
        if rec_batch.num_rows == 0:
            continue
        offset = 0
        remaining = rec_batch.num_rows
        while remaining > 0:
            space = batch_rows - buffered_rows
            take = min(remaining, space)
            piece = (
                rec_batch
                if (offset == 0 and take == rec_batch.num_rows)
                else rec_batch.slice(offset, take)
            )
            buffered.append(piece)
            buffered_rows += piece.num_rows
            offset += take
            remaining -= take
            if buffered_rows == batch_rows:
                yield pa.Table.from_batches(buffered)
                buffered = []
                buffered_rows = 0
    if buffered:
        yield pa.Table.from_batches(buffered)


def publish_day_batches_atomically(
    ch_client,
    database: str,
    ch_table_short: str,
    day: date,
    batches: Iterator[pa.Table],
    views_column: str | None = None,
    run_token: str | None = None,
    summary_table_short: str = "daily_traffic_summary",
) -> tuple[int, int]:
    """Load one UTC day into an isolated staging table, validate, and atomically swap partition.

    Handles empty days cleanly by dropping the target day partition instead of leaving stale rows.
    For `gold_pageviews_daily` (or generation-scoped `*_gold_pageviews_daily`), atomically
    rebuilds & swaps `summary_table_short` for that day.
    """
    day_str = day.isoformat()
    token = run_token or uuid.uuid4().hex[:8]
    target_fqn = f"{database}.{ch_table_short}"
    stg_fqn = f"{database}._stg_{ch_table_short}_{token}"
    summary_fqn = f"{database}.{summary_table_short}"
    summary_stg_fqn = f"{database}._stg_{summary_table_short}_{token}"
    is_daily_table = (
        ch_table_short == "gold_pageviews_daily"
        or ch_table_short.endswith("_gold_pageviews_daily")
    )
    is_bursts_table = (
        ch_table_short == "gold_attention_bursts"
        or ch_table_short.endswith("_gold_attention_bursts")
    )

    expected_rows = 0
    expected_views = 0

    ch_client.command(f"DROP TABLE IF EXISTS {stg_fqn}")
    ch_client.command(f"CREATE TABLE {stg_fqn} AS {target_fqn}")
    try:
        for batch_tbl in batches:
            if batch_tbl.num_rows == 0:
                continue
            if is_bursts_table:
                batch_tbl = _normalize_burst_arrow_batch(batch_tbl)
            expected_rows += batch_tbl.num_rows
            if views_column and views_column in batch_tbl.column_names:
                expected_views += int(
                    sum(v.as_py() or 0 for v in batch_tbl[views_column])
                )
            ch_client.insert_arrow(stg_fqn, batch_tbl)

        if expected_rows == 0:
            logger.info("Empty result for %s on %s -> dropping target partition cleanly", target_fqn, day_str)
            ch_client.command(f"ALTER TABLE {target_fqn} DROP PARTITION '{day_str}'")
            if is_daily_table:
                ch_client.command(f"ALTER TABLE {summary_fqn} DROP PARTITION '{day_str}'")
            return 0, 0

        if views_column:
            stg_row = ch_client.query(
                f"SELECT count(), coalesce(sum({views_column}), 0) FROM {stg_fqn}"
            ).first_row
            stg_rows, stg_views = int(stg_row[0]), int(stg_row[1])
            if stg_rows != expected_rows or stg_views != expected_views:
                raise RuntimeError(
                    f"Staging validation FAILED for {target_fqn} {day_str}: "
                    f"expected=({expected_rows}, {expected_views}) got=({stg_rows}, {stg_views})"
                )
        else:
            stg_rows = int(ch_client.query(f"SELECT count() FROM {stg_fqn}").first_row[0])
            if stg_rows != expected_rows:
                raise RuntimeError(
                    f"Staging row count mismatch for {target_fqn} {day_str}: "
                    f"expected={expected_rows} got={stg_rows}"
                )

        if is_daily_table:
            ch_client.command(f"DROP TABLE IF EXISTS {summary_stg_fqn}")
            ch_client.command(f"CREATE TABLE {summary_stg_fqn} AS {summary_fqn}")
            try:
                ch_client.command(
                    f"""
                    INSERT INTO {summary_stg_fqn}
                    SELECT
                        event_date,
                        language,
                        sum(total_views) AS total_views,
                        sum(desktop_views) AS desktop_views,
                        sum(mobile_views) AS mobile_views,
                        count() AS page_count
                    FROM {stg_fqn}
                    WHERE event_date = toDate('{day_str}')
                    GROUP BY event_date, language
                    """
                )
                sum_views = int(
                    ch_client.query(
                        f"SELECT coalesce(sum(total_views), 0) FROM {summary_stg_fqn}"
                    ).first_row[0]
                )
                if sum_views != expected_views:
                    raise RuntimeError(
                        f"Summary reconciliation FAILED on {day_str}: "
                        f"daily={expected_views} summary={sum_views}"
                    )
                ch_client.command(
                    f"ALTER TABLE {target_fqn} REPLACE PARTITION '{day_str}' FROM {stg_fqn}"
                )
                ch_client.command(
                    f"ALTER TABLE {summary_fqn} REPLACE PARTITION '{day_str}' FROM {summary_stg_fqn}"
                )
            finally:
                ch_client.command(f"DROP TABLE IF EXISTS {summary_stg_fqn}")
        else:
            ch_client.command(
                f"ALTER TABLE {target_fqn} REPLACE PARTITION '{day_str}' FROM {stg_fqn}"
            )

        logger.info(
            "Published %d rows (views=%d) into %s partition %s atomically",
            expected_rows,
            expected_views,
            target_fqn,
            day_str,
        )
        return expected_rows, expected_views
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {stg_fqn}")


def _load_static_table_compat(
    s3_client,
    bucket: str,
    region: str,
    iceberg_table_name: str,
    catalog_type: str,
    warehouse_prefix: str,
    s3_properties: dict[str, str] | None = None,
    ice_namespace: str = "gold",
    catalog_uri: str | None = None,
) -> StaticTable:
    sig = inspect.signature(load_iceberg_static_table)
    kwargs: dict[str, Any] = {
        "catalog_type": catalog_type,
        "warehouse_prefix": warehouse_prefix,
    }
    if "s3_properties" in sig.parameters and s3_properties is not None:
        kwargs["s3_properties"] = s3_properties
    if "catalog_uri" in sig.parameters and catalog_uri is not None:
        kwargs["catalog_uri"] = catalog_uri
    return load_iceberg_static_table(
        s3_client,
        bucket,
        region,
        ice_namespace,
        iceberg_table_name,
        **kwargs,
    )


def sync_table(
    s3_client,
    ch_client,
    bucket: str,
    region: str,
    iceberg_table_name: str,
    ch_table_short: str,
    start_date: date,
    end_date: date,
    database: str = "wiki_obs",
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    snapshot_id: int | None = None,
    views_column: str | None = None,
    batch_rows: int = DEFAULT_BATCH_ROWS,
    summary_table_short: str = "daily_traffic_summary",
    cred_manager: CredentialRefreshManager | None = None,
    max_token_retries: int = 3,
    ice_namespace: str = "gold",
    catalog_uri: str | None = None,
) -> int:
    """Stream one Iceberg Gold/Stream table day-by-day into ClickHouse with credential refresh."""
    database = validate_identifier(database)
    manager = cred_manager or CredentialRefreshManager(region=region)
    total_rows = 0
    table: StaticTable | None = None

    for day in iter_dates(start_date, end_date):
        day_str = day.isoformat()
        for attempt in range(max_token_retries + 1):
            try:
                if table is None or attempt > 0 or manager.needs_refresh():
                    props = manager.get_properties(force=(attempt > 0))
                    table = _load_static_table_compat(
                        s3_client=s3_client,
                        bucket=bucket,
                        region=region,
                        iceberg_table_name=iceberg_table_name,
                        catalog_type=catalog_type,
                        warehouse_prefix=warehouse_prefix,
                        s3_properties=props,
                        ice_namespace=ice_namespace,
                        catalog_uri=catalog_uri,
                    )
                chunks = _iter_arrow_chunks(
                    table=table,
                    day_str=day_str,
                    snapshot_id=snapshot_id,
                    batch_rows=batch_rows,
                )
                rows, _ = publish_day_batches_atomically(
                    ch_client=ch_client,
                    database=database,
                    ch_table_short=ch_table_short,
                    day=day,
                    batches=chunks,
                    views_column=views_column,
                    summary_table_short=summary_table_short,
                )
                total_rows += rows
                break
            except Exception as exc:
                if _is_expired_token_error(exc) and attempt < max_token_retries:
                    logger.warning(
                        "Expired AWS credentials during %s %s load (retry %d/%d); refreshing...",
                        iceberg_table_name,
                        day_str,
                        attempt + 1,
                        max_token_retries,
                    )
                    table = None
                    continue
                raise
    return total_rows


def record_publication(
    ch_client,
    database: str,
    run_id: str,
    start_date: date,
    end_date: date,
    snapshots: dict[str, Any],
    status: str = "COMMITTED",
    generation_id: str = "",
    table_prefix: str = "",
    cutoff_hour: str = "",
    publication_status: str = "",
    coverage_status: str = "",
    expected_hours: int = 0,
    available_hours: int = 0,
    manifest_uri: str = "",
    published_at: datetime | None = None,
) -> None:
    """Append a committed publication record to ClickHouse `publication_log`."""
    ch_client.insert(
        f"{database}.publication_log",
        [
            [
                run_id,
                generation_id or run_id,
                table_prefix,
                published_at or datetime.now(timezone.utc),
                start_date,
                end_date,
                cutoff_hour,
                publication_status,
                coverage_status,
                int(expected_hours),
                int(available_hours),
                manifest_uri,
                status,
                json.dumps(snapshots, sort_keys=True),
            ]
        ],
        column_names=[
            "run_id",
            "generation_id",
            "table_prefix",
            "published_at",
            "start_date",
            "end_date",
            "cutoff_hour",
            "publication_status",
            "coverage_status",
            "expected_hours",
            "available_hours",
            "manifest_uri",
            "status",
            "snapshots_json",
        ],
    )


def _normalize_pin_snapshots(raw_snapshots: Any) -> dict[str, int]:
    if isinstance(raw_snapshots, str):
        try:
            raw_snapshots = json.loads(raw_snapshots)
        except json.JSONDecodeError:
            return {}
    if not isinstance(raw_snapshots, dict):
        return {}
    normalized: dict[str, int] = {}
    for k, v in raw_snapshots.items():
        if isinstance(v, dict):
            v = v.get("snapshot_id")
        if isinstance(v, int) and not isinstance(v, bool) and v > 0:
            normalized[str(k)] = v
    return normalized


def _format_utc_iso(value: Any) -> str:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(value)


def write_active_pins(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    retained_generations: list[dict[str, Any]],
    pin_prefix: str = "",
) -> str:
    """Write `manifests/serving/active_pins.json` so Iceberg maintenance protects active generations."""
    payload = {
        "schema_version": 1,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "retained_generations": [
            {
                "generation_id": g["generation_id"],
                "run_id": g["run_id"],
                "published_at": _format_utc_iso(g["published_at"]),
                "snapshot_ids": _normalize_pin_snapshots(g.get("snapshots_json")),
            }
            for g in retained_generations
        ],
    }
    resolved_pin_prefix = pin_prefix.strip("/") or f"{warehouse_prefix.strip('/')}/manifests/serving"
    key = f"{resolved_pin_prefix}/active_pins.json"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
        ContentType="application/json",
    )
    uri = f"s3://{bucket}/{key}"
    logger.info("Updated active serving pins registry: %s (%d generation(s))", uri, len(retained_generations))
    return uri


def _list_existing_tables(ch_client, database: str) -> set[str]:
    res = ch_client.query(f"SELECT name FROM system.tables WHERE database = '{database}'")
    rows = getattr(res, "result_rows", None) or []
    return {str(r[0]) for r in rows if r}


def verify_active_generation_ready(ch_client, database: str = "wiki_obs") -> dict[str, Any]:
    """Verify an active COMMITTED generation and all 5 physical tables exist in ClickHouse."""
    database = validate_identifier(database)
    gen = resolve_active_generation(ch_client, database=database)
    if gen is None:
        raise RuntimeError(f"ClickHouse database {database!r} has no COMMITTED active generation.")
    prefix = str(gen.get("table_prefix") or "")
    existing = _list_existing_tables(ch_client, database)
    expected = [f"{prefix}{short}" for short in GENERATION_TABLE_SHORTS]
    missing = [name for name in expected if name not in existing]
    if missing:
        raise RuntimeError(
            f"Active generation {gen['generation_id']} in {database!r} is missing tables: {missing}"
        )
    return {
        "status": "ready",
        "generation_id": gen["generation_id"],
        "run_id": gen["run_id"],
        "table_prefix": prefix,
        "tables_verified": len(expected),
    }


def _compute_retained_and_expired_generations(
    ch_client,
    *,
    database: str,
    log_table: str,
    retain_generations: int,
    gc_grace_seconds: int,
    now_utc: datetime | None,
    stream_only: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if stream_only or log_table == "stream_publication_log":
        _, ranked = rank_stream_generations(
            fetch_stream_publication_rows(ch_client, database=database)
        )
    else:
        ranked = rank_batch_generations(
            fetch_batch_publication_rows(ch_client, database=database)
        )

    now = now_utc or datetime.now(timezone.utc)
    seen: set[str] = set()
    generations: list[dict[str, Any]] = []
    for row in ranked:
        gid = str(row.get("generation_id") or "")
        pref_str = str(row.get("table_prefix") or "")
        if not gid or not pref_str or gid in seen:
            continue
        if stream_only and not pref_str.startswith("stream_pub_"):
            continue
        seen.add(gid)
        generations.append(
            {
                "generation_id": gid,
                "run_id": str(row.get("run_id") or ""),
                "table_prefix": pref_str,
                "published_at": row.get("published_at"),
                "snapshots_json": row.get("snapshots_json"),
            }
        )

    retained: list[dict[str, Any]] = []
    expired: list[dict[str, Any]] = []
    keep_n = max(1, int(retain_generations))
    for idx, gen in enumerate(generations):
        pub_dt = _coerce_utc_datetime(gen["published_at"])
        within_grace = (
            gc_grace_seconds > 0
            and pub_dt is not None
            and (now - pub_dt).total_seconds() < gc_grace_seconds
        )
        if idx < keep_n or within_grace:
            retained.append(gen)
        else:
            expired.append(gen)
    return retained, expired


def _gc_generations_common(
    ch_client,
    *,
    database: str,
    log_table: str,
    table_shorts: tuple[str, ...],
    retain_generations: int,
    gc_grace_seconds: int,
    s3_client: Any,
    bucket: str,
    warehouse_prefix: str,
    now_utc: datetime | None,
    stream_only: bool,
) -> list[str]:
    database = validate_identifier(database)
    retained, expired = _compute_retained_and_expired_generations(
        ch_client,
        database=database,
        log_table=log_table,
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        now_utc=now_utc,
        stream_only=stream_only,
    )
    existing_tables = _list_existing_tables(ch_client, database)
    dropped_prefixes: list[str] = []

    for gen in expired:
        prefix = gen["table_prefix"]
        tables_to_drop = [f"{prefix}{short}" for short in table_shorts if f"{prefix}{short}" in existing_tables]
        if not tables_to_drop:
            continue
        for full_short in tables_to_drop:
            ch_client.command(f"DROP TABLE IF EXISTS {database}.{full_short}")
            existing_tables.discard(full_short)
        dropped_prefixes.append(prefix)
        logger.info("GC dropped expired generation tables for %s (%s)", gen["generation_id"], prefix)

    if s3_client is not None and bucket:
        pin_fn = write_stream_active_pins if stream_only else write_active_pins
        pin_fn(
            s3_client=s3_client,
            bucket=bucket,
            warehouse_prefix=warehouse_prefix,
            retained_generations=retained,
        )

    return dropped_prefixes


def reconcile_active_pins(
    ch_client,
    s3_client,
    bucket: str,
    warehouse_prefix: str = "iceberg-warehouse",
    database: str = "wiki_obs",
    retain_generations: int = 5,
    gc_grace_seconds: int = 3600,
    now_utc: datetime | None = None,
    stream: bool = False,
    pin_prefix: str = "",
) -> dict[str, Any]:
    """Recompute retained committed generations from ClickHouse and rewrite active pins without reloading tables."""
    database = validate_identifier(database)
    retained, _ = _compute_retained_and_expired_generations(
        ch_client,
        database=database,
        log_table="stream_publication_log" if stream else "publication_log",
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        now_utc=now_utc,
        stream_only=stream,
    )
    pin_fn = write_stream_active_pins if stream else write_active_pins
    pins_uri = pin_fn(
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
        retained_generations=retained,
        pin_prefix=pin_prefix,
    )
    return {
        "status": "ok",
        "stream": stream,
        "pins_uri": pins_uri,
        "retained_generations": [g["generation_id"] for g in retained],
        "retained_count": len(retained),
    }


def gc_old_generations(
    ch_client,
    database: str = "wiki_obs",
    retain_generations: int = 5,
    gc_grace_seconds: int = 3600,
    s3_client=None,
    bucket: str = "",
    warehouse_prefix: str = "iceberg-warehouse",
    now_utc: datetime | None = None,
) -> list[str]:
    """Drop existing generation tables older than both `retain_generations` and `gc_grace_seconds`."""
    return _gc_generations_common(
        ch_client,
        database=database,
        log_table="publication_log",
        table_shorts=GENERATION_TABLE_SHORTS,
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
        now_utc=now_utc,
        stream_only=False,
    )


def _copy_untouched_partitions(
    ch_client,
    database: str,
    prev_prefix: str,
    new_prefix: str,
    start_date: date,
    end_date: date,
) -> None:
    updated_days = {d.isoformat() for d in iter_dates(start_date, end_date)}
    for short in GENERATION_TABLE_SHORTS:
        prev_tbl = f"{prev_prefix}{short}"
        new_tbl = f"{new_prefix}{short}"
        part_rows = (
            ch_client.query(
                f"""
                SELECT DISTINCT partition
                FROM system.parts
                WHERE database = '{database}' AND table = '{prev_tbl}' AND active = 1
                ORDER BY partition
                """
            ).result_rows
            or []
        )
        for (part,) in part_rows:
            day_str = str(part).strip("'")
            if day_str not in updated_days:
                ch_client.command(
                    f"ALTER TABLE {database}.{new_tbl} REPLACE PARTITION '{day_str}' FROM {database}.{prev_tbl}"
                )


def _verify_generation_cross_table_totals(
    ch_client,
    database: str,
    table_prefix: str,
    start_date: date,
    end_date: date,
) -> None:
    s_str = start_date.isoformat()
    e_str = end_date.isoformat()
    where_sql = f"WHERE event_date BETWEEN toDate('{s_str}') AND toDate('{e_str}')"
    daily_views = int(
        ch_client.query(
            f"SELECT coalesce(sum(total_views), 0) FROM {database}.{table_prefix}gold_pageviews_daily {where_sql}"
        ).first_row[0]
    )
    summary_views = int(
        ch_client.query(
            f"SELECT coalesce(sum(total_views), 0) FROM {database}.{table_prefix}daily_traffic_summary {where_sql}"
        ).first_row[0]
    )
    hourly_views = int(
        ch_client.query(
            f"SELECT coalesce(sum(total_views), 0) FROM {database}.{table_prefix}gold_hourly_traffic_summary {where_sql}"
        ).first_row[0]
    )
    if not (daily_views == summary_views == hourly_views):
        raise RuntimeError(
            f"Cross-table generation verification FAILED for {table_prefix} ({s_str}..{e_str}): "
            f"daily={daily_views}, summary={summary_views}, hourly_summary={hourly_views}"
        )


def _run_post_commit_maintenance(
    *,
    ch_client: Any,
    database: str,
    retain_generations: int,
    gc_grace_seconds: int,
    s3_client: Any,
    bucket: str,
    warehouse_prefix: str,
    stream: bool,
    generation_id: str = "",
    pin_prefix: str = "",
) -> dict[str, Any]:
    """Isolate post-commit GC and pin updates so object-store errors never fail a committed publication."""
    warnings: list[str] = []
    dropped_prefixes: list[str] = []
    gc_fn = gc_old_stream_generations if stream else gc_old_generations

    try:
        dropped_prefixes = gc_fn(
            ch_client=ch_client,
            database=database,
            retain_generations=retain_generations,
            gc_grace_seconds=gc_grace_seconds,
            s3_client=None,
            bucket="",
            warehouse_prefix=warehouse_prefix,
        )
    except Exception as exc:
        op = "post_commit_stream_gc" if stream else "post_commit_gc"
        err_type = type(exc).__name__
        logger.warning(
            "Post-commit maintenance failed operation=%s generation_id=%s error_type=%s",
            op,
            generation_id,
            err_type,
        )
        warnings.append(f"{op} failed for {generation_id} ({err_type})")

    pin_sync_status = "skipped"
    pins_uri: str | None = None
    if s3_client is not None and bucket:
        try:
            pin_res = reconcile_active_pins(
                ch_client=ch_client,
                s3_client=s3_client,
                bucket=bucket,
                warehouse_prefix=warehouse_prefix,
                database=database,
                retain_generations=retain_generations,
                gc_grace_seconds=gc_grace_seconds,
                stream=stream,
                pin_prefix=pin_prefix,
            )
            pin_sync_status = "synced"
            pins_uri = pin_res["pins_uri"]
        except Exception as exc:
            pin_sync_status = "failed"
            op = "stream_active_pin_write" if stream else "active_pin_write"
            err_type = type(exc).__name__
            reconcile_cmd = "--reconcile-pins --stream-pins" if stream else "--reconcile-pins"
            logger.warning(
                "Post-commit maintenance failed operation=%s generation_id=%s error_type=%s remediation=%s",
                op,
                generation_id,
                err_type,
                reconcile_cmd,
            )
            if stream:
                warnings.append(
                    f"active pin write failed ({err_type}); rerun --reconcile-pins --stream-pins "
                    "without reloading tables and pause Iceberg snapshot expiration until verified"
                )
            else:
                warnings.append(
                    f"active pin write failed ({err_type}); rerun --reconcile-pins without reloading tables"
                )

    return {
        "dropped_prefixes": dropped_prefixes,
        "pin_sync_status": pin_sync_status,
        "pins_uri": pins_uri,
        "post_commit_ok": len(warnings) == 0,
        "post_commit_warnings": warnings,
    }


def publish_generation_atomically(
    s3_client,
    ch_client,
    bucket: str,
    region: str,
    start_date: date,
    end_date: date,
    database: str = "wiki_obs",
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    manifest: dict[str, Any] | None = None,
    manifest_uri: str = "",
    batch_rows: int = DEFAULT_BATCH_ROWS,
    credential_refresh_seconds: int = DEFAULT_CREDENTIAL_REFRESH_SECONDS,
    retain_generations: int = 5,
    gc_grace_seconds: int = 3600,
    allow_rollback: bool = False,
    lock_prefix: str = "",
    pin_prefix: str = "",
    catalog_uri: str | None = None,
) -> dict[str, Any]:
    """Publish a complete 5-table immutable generation and flip `publication_log` atomically."""
    database = validate_identifier(database)
    stage_utc = datetime.now(timezone.utc)
    rand_hex = uuid.uuid4().hex[:6]
    generation_id = f"gen-{stage_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
    gen_token = f"g_{stage_utc.strftime('%Y%m%dT%H%M%S')}_{rand_hex}"
    table_prefix = f"pub_{gen_token}_"

    run_id = (
        manifest["run_id"]
        if manifest is not None
        else f"load-{stage_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
    )

    with acquire_publisher_lock(
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
        database=database,
        mode="batch",
        lock_prefix=lock_prefix,
    ):
        prev_gen = resolve_active_generation(ch_client, database=database)
        _check_cutoff_monotonicity(prev_gen, manifest, allow_rollback=allow_rollback)
        prev_prefix = prev_gen["table_prefix"] if prev_gen is not None else None

        cred_manager = CredentialRefreshManager(
            region=region,
            refresh_interval_seconds=credential_refresh_seconds,
        )

        pinned_snapshots: dict[str, int | None] = {}
        counts: dict[str, int] = {}
        committed = False
        commit_ts: datetime | None = None

        try:
            for short in GENERATION_TABLE_SHORTS:
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{table_prefix}{short}")
                ch_client.command(
                    f"CREATE TABLE {database}.{table_prefix}{short} AS {database}.{short}"
                )

            if prev_prefix is not None:
                _copy_untouched_partitions(
                    ch_client=ch_client,
                    database=database,
                    prev_prefix=prev_prefix,
                    new_prefix=table_prefix,
                    start_date=start_date,
                    end_date=end_date,
                )

            for iceberg_name, ch_short, views_col in TABLE_SYNC_SPECS:
                snap_id = None
                if manifest is not None:
                    snap_id = manifest.get("tables", {}).get(iceberg_name, {}).get("snapshot_id")
                pinned_snapshots[iceberg_name] = snap_id
                counts[iceberg_name] = sync_table(
                    s3_client=s3_client,
                    ch_client=ch_client,
                    bucket=bucket,
                    region=region,
                    iceberg_table_name=iceberg_name,
                    ch_table_short=f"{table_prefix}{ch_short}",
                    start_date=start_date,
                    end_date=end_date,
                    database=database,
                    catalog_type=catalog_type,
                    warehouse_prefix=warehouse_prefix,
                    snapshot_id=snap_id,
                    views_column=views_col,
                    batch_rows=batch_rows,
                    summary_table_short=f"{table_prefix}daily_traffic_summary",
                    cred_manager=cred_manager,
                    catalog_uri=catalog_uri,
                )

            _verify_generation_cross_table_totals(
                ch_client=ch_client,
                database=database,
                table_prefix=table_prefix,
                start_date=start_date,
                end_date=end_date,
            )

            max_log_ts = _max_published_at(fetch_batch_publication_rows(ch_client, database=database))
            if allow_rollback and prev_gen is not None:
                fence_ts = _compute_monotonic_commit_ts(prev_gen, max_log_ts=max_log_ts)
                commit_ts = fence_ts + timedelta(seconds=1)
                ch_client.insert(
                    f"{database}.publication_log",
                    [
                        [
                            f"rollback-{generation_id}",
                            "",
                            "",
                            fence_ts,
                            start_date,
                            end_date,
                            str((manifest or {}).get("cutoff_hour") or ""),
                            "rollback",
                            str((manifest or {}).get("coverage_status") or ""),
                            0,
                            0,
                            manifest_uri,
                            "ROLLBACK",
                            "{}",
                        ],
                        [
                            run_id,
                            generation_id,
                            table_prefix,
                            commit_ts,
                            start_date,
                            end_date,
                            str((manifest or {}).get("cutoff_hour") or ""),
                            str((manifest or {}).get("publication_status") or ""),
                            str((manifest or {}).get("coverage_status") or ""),
                            int((manifest or {}).get("expected_hours") or 0),
                            int((manifest or {}).get("available_hours") or 0),
                            manifest_uri,
                            "COMMITTED",
                            json.dumps(pinned_snapshots, sort_keys=True),
                        ],
                    ],
                    column_names=[
                        "run_id",
                        "generation_id",
                        "table_prefix",
                        "published_at",
                        "start_date",
                        "end_date",
                        "cutoff_hour",
                        "publication_status",
                        "coverage_status",
                        "expected_hours",
                        "available_hours",
                        "manifest_uri",
                        "status",
                        "snapshots_json",
                    ],
                )
            else:
                commit_ts = _compute_monotonic_commit_ts(prev_gen, max_log_ts=max_log_ts)
                record_publication(
                    ch_client=ch_client,
                    database=database,
                    run_id=run_id,
                    start_date=start_date,
                    end_date=end_date,
                    snapshots=pinned_snapshots,
                    status="COMMITTED",
                    generation_id=generation_id,
                    table_prefix=table_prefix,
                    cutoff_hour=str((manifest or {}).get("cutoff_hour") or ""),
                    publication_status=str((manifest or {}).get("publication_status") or ""),
                    coverage_status=str((manifest or {}).get("coverage_status") or ""),
                    expected_hours=int((manifest or {}).get("expected_hours") or 0),
                    available_hours=int((manifest or {}).get("available_hours") or 0),
                    manifest_uri=manifest_uri,
                    published_at=commit_ts,
                )
            committed = True
        finally:
            if not committed:
                for short in GENERATION_TABLE_SHORTS:
                    try:
                        ch_client.command(f"DROP TABLE IF EXISTS {database}.{table_prefix}{short}")
                    except Exception as cleanup_exc:
                        logger.warning(
                            "Cleanup failed operation=%s generation_id=%s table=%s.%s%s error_type=%s",
                            "uncommitted_generation_cleanup",
                            generation_id,
                            database,
                            table_prefix,
                            short,
                            type(cleanup_exc).__name__,
                        )

        post = _run_post_commit_maintenance(
            ch_client=ch_client,
            database=database,
            retain_generations=retain_generations,
            gc_grace_seconds=gc_grace_seconds,
            s3_client=s3_client,
            bucket=bucket,
            warehouse_prefix=warehouse_prefix,
            stream=False,
            generation_id=generation_id,
            pin_prefix=pin_prefix,
        )

    return {
        "status": "committed",
        "committed": True,
        "run_id": run_id,
        "generation_id": generation_id,
        "table_prefix": table_prefix,
        "published_at": commit_ts,
        "counts": counts,
        "snapshots": pinned_snapshots,
        **post,
    }


def write_stream_active_pins(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    retained_generations: list[dict[str, Any]],
    pin_prefix: str = "",
) -> str:
    """Write `manifests/serving/stream_active_pins.json` protecting active stream snapshots."""
    payload = {
        "schema_version": 1,
        "source_mode": "stream",
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "retained_generations": [
            {
                "generation_id": g["generation_id"],
                "run_id": g["run_id"],
                "published_at": _format_utc_iso(g["published_at"]),
                "snapshot_ids": _normalize_pin_snapshots(g.get("snapshots_json")),
            }
            for g in retained_generations
        ],
    }
    resolved_pin_prefix = pin_prefix.strip("/") or f"{warehouse_prefix.strip('/')}/manifests/serving"
    key = f"{resolved_pin_prefix}/stream_active_pins.json"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{bucket}/{key}"


def gc_old_stream_generations(
    ch_client,
    database: str = "wiki_obs",
    retain_generations: int = 5,
    gc_grace_seconds: int = 3600,
    s3_client=None,
    bucket: str = "",
    warehouse_prefix: str = "iceberg-warehouse",
    now_utc: datetime | None = None,
) -> list[str]:
    """Drop existing stream_pub_* generation tables without ever touching batch pub_* tables."""
    return _gc_generations_common(
        ch_client,
        database=database,
        log_table="stream_publication_log",
        table_shorts=STREAM_GENERATION_TABLE_SHORTS,
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
        now_utc=now_utc,
        stream_only=True,
    )


def _stream_window_dates(manifest: dict[str, Any]) -> list[date]:
    etr = manifest.get("event_time_range") or {}
    s_raw = etr.get("start_hour") or ""
    e_raw = etr.get("end_hour") or ""
    if not s_raw or not e_raw:
        return []
    s_dt = datetime.fromisoformat(s_raw.replace("Z", "+00:00")).astimezone(timezone.utc).date()
    e_dt = datetime.fromisoformat(e_raw.replace("Z", "+00:00")).astimezone(timezone.utc).date()
    return list(iter_dates(s_dt, e_dt))


def _verify_stream_generation_invariants(
    ch_client,
    database: str,
    table_prefix: str,
) -> tuple[int, int]:
    sum_fqn = f"{database}.{table_prefix}stream_hourly_traffic_summary"
    top_fqn = f"{database}.{table_prefix}stream_pageviews_hourly_top"

    sum_stats = ch_client.query(
        f"SELECT count(), coalesce(sum(total_views), 0) FROM {sum_fqn}"
    ).first_row
    sum_rows = int(sum_stats[0])
    sum_views = int(sum_stats[1])

    bad = ch_client.query(
        f"""
        SELECT count()
        FROM (
            SELECT event_hour, language, sum(hourly_views) AS top_views
            FROM {top_fqn}
            GROUP BY event_hour, language
        ) AS t
        LEFT JOIN {sum_fqn} AS s
          ON t.event_hour = s.event_hour AND t.language = s.language
        WHERE s.total_views IS NULL OR t.top_views > s.total_views
        """
    ).first_row
    if int(bad[0]) > 0:
        raise RuntimeError(
            f"Stream generation cross-table invariant FAILED for {table_prefix}: "
            f"{int(bad[0])} hour/language bucket(s) had top_views > summary total_views"
        )
    return sum_rows, sum_views


def _peak_rss_mb() -> float:
    try:
        import resource

        # ru_maxrss is KiB on Linux
        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)
    except Exception:
        return 0.0


def _pins_registry_covers_generation(
    s3_client: Any,
    bucket: str,
    warehouse_prefix: str,
    generation_id: str,
    pinned_snapshots: dict[str, int],
    *,
    stream: bool,
    pin_prefix: str = "",
) -> bool:
    if s3_client is None or not bucket or not hasattr(s3_client, "get_object"):
        return False
    fname = "stream_active_pins.json" if stream else "active_pins.json"
    base_prefix = pin_prefix.strip("/") or f"{warehouse_prefix.strip('/')}/manifests/serving"
    key = f"{base_prefix}/{fname}"
    try:
        resp = s3_client.get_object(Bucket=bucket, Key=key)
        raw_body = resp["Body"].read()
        doc = json.loads(raw_body.decode("utf-8") if isinstance(raw_body, bytes) else raw_body)
    except Exception:
        return False
    for gen in doc.get("retained_generations", []):
        if isinstance(gen, dict) and gen.get("generation_id") == generation_id:
            if _normalize_pin_snapshots(gen.get("snapshot_ids")) == pinned_snapshots:
                return True
    return False


def publish_stream_generation_atomically(
    s3_client,
    ch_client,
    bucket: str,
    region: str,
    manifest: dict[str, Any],
    database: str = "wiki_obs",
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    manifest_uri: str = "",
    batch_rows: int = DEFAULT_BATCH_ROWS,
    credential_refresh_seconds: int = DEFAULT_CREDENTIAL_REFRESH_SECONDS,
    retain_generations: int = 5,
    gc_grace_seconds: int = 3600,
    fence_check=None,
    ice_namespace: str = "streaming",
    allow_rollback: bool = False,
    lock_prefix: str = "",
    pin_prefix: str = "",
    catalog_uri: str | None = None,
) -> dict[str, Any]:
    """Publish an isolated stream generation inside ClickHouse (no-op if same session & snapshots unchanged)."""
    database = validate_identifier(database)
    validate_stream_manifest(manifest)
    ensure_stream_serving_schema(ch_client, database=database)

    spec_pairs = (
        ("hourly_traffic_summary", "stream_hourly_traffic_summary", "total_views"),
        ("pageviews_hourly_top", "stream_pageviews_hourly_top", "hourly_views"),
    )
    pinned_snapshots = {
        ice_name: int(manifest["tables"][ice_name]["snapshot_id"])
        for ice_name, _, _ in spec_pairs
    }

    with acquire_publisher_lock(
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
        database=database,
        mode="stream",
        lock_prefix=lock_prefix,
    ):
        prev = resolve_active_stream_generation(ch_client, database=database)
        same_session = prev is not None and str(prev.get("session_id") or "") == str(manifest["session_id"])
        if same_session and _normalize_pin_snapshots(prev.get("snapshots_json")) == pinned_snapshots:
            pin_sync_status = "skipped"
            pins_uri: str | None = None
            post_commit_warnings: list[str] = []
            if s3_client is not None and bucket:
                if _pins_registry_covers_generation(
                    s3_client,
                    bucket,
                    warehouse_prefix,
                    prev["generation_id"],
                    pinned_snapshots,
                    stream=True,
                    pin_prefix=pin_prefix,
                ):
                    pin_sync_status = "synced"
                    base_pin = pin_prefix.strip("/") or f"{warehouse_prefix.strip('/')}/manifests/serving"
                    pins_uri = f"s3://{bucket}/{base_pin}/stream_active_pins.json"
                else:
                    try:
                        pin_res = reconcile_active_pins(
                            ch_client=ch_client,
                            s3_client=s3_client,
                            bucket=bucket,
                            warehouse_prefix=warehouse_prefix,
                            database=database,
                            retain_generations=retain_generations,
                            gc_grace_seconds=gc_grace_seconds,
                            stream=True,
                            pin_prefix=pin_prefix,
                        )
                        pin_sync_status = "synced"
                        pins_uri = pin_res["pins_uri"]
                    except Exception as exc:
                        pin_sync_status = "failed"
                        err_type = type(exc).__name__
                        logger.warning(
                            "Post-commit maintenance failed operation=%s generation_id=%s error_type=%s remediation=%s",
                            "stream_noop_pin_reconcile",
                            prev["generation_id"],
                            err_type,
                            "--reconcile-pins --stream-pins",
                        )
                        post_commit_warnings.append(
                            f"active pin write failed ({err_type}); rerun --reconcile-pins --stream-pins "
                            "without reloading tables and pause Iceberg snapshot expiration until verified"
                        )
            return {
                "status": "noop",
                "committed": False,
                "reason": "unchanged_snapshots",
                "generation_id": prev["generation_id"],
                "session_id": manifest["session_id"],
                "table_prefix": prev["table_prefix"],
                "snapshots": pinned_snapshots,
                "load_rows": 0,
                "load_bytes": 0,
                "load_elapsed_ms": 0,
                "pin_sync_status": pin_sync_status,
                "pins_uri": pins_uri,
                "post_commit_ok": len(post_commit_warnings) == 0,
                "post_commit_warnings": post_commit_warnings,
            }

        if same_session:
            _check_cutoff_monotonicity(prev, manifest, allow_rollback=allow_rollback)

        t0 = time.monotonic()
        stage_utc = datetime.now(timezone.utc)
        rand_hex = uuid.uuid4().hex[:6]
        generation_id = f"sgen-{stage_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
        gen_token = f"sg_{stage_utc.strftime('%Y%m%dT%H%M%S')}_{rand_hex}"
        table_prefix = f"stream_pub_{gen_token}_"

        cred_manager = CredentialRefreshManager(
            region=region,
            refresh_interval_seconds=credential_refresh_seconds,
        )
        window_dates = _stream_window_dates(manifest)
        counts: dict[str, int] = {}
        committed = False
        commit_ts: datetime | None = None

        try:
            for ch_short in STREAM_GENERATION_TABLE_SHORTS:
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{table_prefix}{ch_short}")
                ch_client.command(
                    get_stream_create_sql(
                        database, ch_short, override_table=f"{table_prefix}{ch_short}"
                    )
                )

            if window_dates:
                start_d, end_d = window_dates[0], window_dates[-1]
                for ice_name, ch_short, views_col in spec_pairs:
                    raw_table = str(manifest["tables"][ice_name].get("table") or ice_name).strip()
                    tparts = [p for p in raw_table.split(".") if p]
                    resolved_ns = tparts[-2] if len(tparts) >= 2 else ice_namespace
                    resolved_tbl = tparts[-1] if tparts else ice_name
                    snap_id = pinned_snapshots[ice_name]
                    counts[ice_name] = sync_table(
                        s3_client=s3_client,
                        ch_client=ch_client,
                        bucket=bucket,
                        region=region,
                        iceberg_table_name=resolved_tbl,
                        ch_table_short=f"{table_prefix}{ch_short}",
                        start_date=start_d,
                        end_date=end_d,
                        database=database,
                        catalog_type=catalog_type,
                        warehouse_prefix=warehouse_prefix,
                        snapshot_id=snap_id,
                        views_column=views_col,
                        batch_rows=batch_rows,
                        cred_manager=cred_manager,
                        ice_namespace=resolved_ns,
                        catalog_uri=catalog_uri,
                    )
            else:
                for ice_name, _, _ in spec_pairs:
                    counts[ice_name] = 0

            _verify_stream_generation_invariants(ch_client, database=database, table_prefix=table_prefix)

            if fence_check is not None:
                fence_check()

            max_log_ts = _max_published_at(fetch_stream_publication_rows(ch_client, database=database))
            cov = manifest["coverage"]
            etr = manifest["event_time_range"]
            insert_rows: list[list[Any]] = []
            if allow_rollback and prev is not None and same_session:
                fence_ts = _compute_monotonic_commit_ts(prev, max_log_ts=max_log_ts)
                commit_ts = fence_ts + timedelta(seconds=1)
                insert_rows.append(
                    [
                        f"rollback-{generation_id}",
                        manifest["session_id"],
                        "",
                        "",
                        fence_ts,
                        "",
                        "",
                        str(manifest.get("cutoff_hour") or ""),
                        "provisional",
                        "full",
                        0,
                        0,
                        0,
                        0,
                        0,
                        manifest_uri,
                        "ROLLBACK",
                        "{}",
                    ]
                )
            else:
                commit_ts = _compute_monotonic_commit_ts(prev, max_log_ts=max_log_ts)
            insert_rows.append(
                [
                    manifest["run_id"],
                    manifest["session_id"],
                    generation_id,
                    table_prefix,
                    commit_ts,
                    str(etr.get("start_hour") or ""),
                    str(etr.get("end_hour") or ""),
                    str(manifest.get("cutoff_hour") or ""),
                    str(manifest.get("publication_status") or "provisional"),
                    str(cov.get("coverage_scope") or "full"),
                    int(cov.get("expected_hours") or 0),
                    int(cov.get("complete_hours") or 0),
                    int(cov.get("in_progress_hours") or 0),
                    int(cov.get("missing_hours") or 0),
                    int(cov.get("zero_view_hours") or 0),
                    manifest_uri,
                    "COMMITTED",
                    json.dumps(pinned_snapshots, sort_keys=True),
                ]
            )
            ch_client.insert(
                f"{database}.stream_publication_log",
                insert_rows,
                column_names=[
                    "run_id",
                    "session_id",
                    "generation_id",
                    "table_prefix",
                    "published_at",
                    "start_hour",
                    "end_hour",
                    "cutoff_hour",
                    "publication_status",
                    "coverage_scope",
                    "expected_hours",
                    "complete_hours",
                    "in_progress_hours",
                    "missing_hours",
                    "zero_view_hours",
                    "manifest_uri",
                    "status",
                    "snapshots_json",
                ],
            )
            committed = True
        finally:
            if not committed:
                for ch_short in STREAM_GENERATION_TABLE_SHORTS:
                    try:
                        ch_client.command(f"DROP TABLE IF EXISTS {database}.{table_prefix}{ch_short}")
                    except Exception:
                        pass

        post = _run_post_commit_maintenance(
            ch_client=ch_client,
            database=database,
            retain_generations=retain_generations,
            gc_grace_seconds=gc_grace_seconds,
            s3_client=s3_client,
            bucket=bucket,
            warehouse_prefix=warehouse_prefix,
            stream=True,
            generation_id=generation_id,
            pin_prefix=pin_prefix,
        )

    load_bytes: int | None = None
    try:
        byte_row = ch_client.query(
            f"""
            SELECT coalesce(sum(total_bytes), 0)
            FROM system.tables
            WHERE database = '{database}'
              AND name IN (
                '{table_prefix}stream_hourly_traffic_summary',
                '{table_prefix}stream_pageviews_hourly_top'
              )
            """
        ).first_row
        load_bytes = int(byte_row[0]) if byte_row and byte_row[0] is not None else 0
    except Exception as exc:
        err_type = type(exc).__name__
        logger.warning(
            "Post-commit maintenance failed operation=%s generation_id=%s error_type=%s",
            "stream_byte_metrics",
            generation_id,
            err_type,
        )
        post["post_commit_warnings"].append(
            f"post-commit stream byte-metrics query failed ({err_type}); load_bytes unavailable"
        )
        post["post_commit_ok"] = False

    elapsed_ms = int((time.monotonic() - t0) * 1000)
    return {
        "status": "committed",
        "committed": True,
        "run_id": manifest["run_id"],
        "session_id": manifest["session_id"],
        "generation_id": generation_id,
        "table_prefix": table_prefix,
        "published_at": commit_ts,
        "counts": counts,
        "snapshots": pinned_snapshots,
        "load_rows": sum(counts.values()),
        "load_bytes": load_bytes,
        "load_elapsed_ms": elapsed_ms,
        "peak_rss_mb": _peak_rss_mb(),
        **post,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load Iceberg Gold tables from S3 into ClickHouse serving layer atomically."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="sg-sin-1", help="Object storage region")
    parser.add_argument("--ch-host", default=os.getenv("CH_HOST", "clickhouse"), help="ClickHouse hostname")
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")), help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default=os.getenv("CH_USER", "wiki_obs"), help="ClickHouse username")
    parser.add_argument("--ch-password", default=os.getenv("CH_PASSWORD", ""), help="ClickHouse password")
    parser.add_argument(
        "--ch-secure",
        action="store_true",
        default=os.getenv("CH_SECURE", "").lower() in ("1", "true", "yes"),
        help="Enable HTTPS/TLS when connecting to ClickHouse",
    )
    parser.add_argument("--database", default=os.getenv("CH_DB", "wiki_obs"), help="ClickHouse target database")
    parser.add_argument("--start-date", required=False, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=False, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "rest"],
        default="hadoop",
        help="Iceberg catalog backend ('hadoop' or 'rest')",
    )
    parser.add_argument(
        "--catalog-uri",
        default=os.getenv("ICEBERG_CATALOG_URI", ""),
        help="Iceberg REST catalog endpoint URI (required when --catalog-type=rest)",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default="iceberg-warehouse",
        help="S3 prefix for the Iceberg warehouse root",
    )
    parser.add_argument(
        "--manifest-uri",
        default="",
        help="Explicit S3 or local path to a committed Gold publication manifest JSON",
    )
    parser.add_argument(
        "--require-manifest",
        action="store_true",
        help="Fail instead of reading unpinned latest catalog metadata if no Gold manifest exists",
    )
    parser.add_argument(
        "--ignore-manifest",
        action="store_true",
        help="Skip manifest lookup and load latest catalog snapshots directly",
    )
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=DEFAULT_BATCH_ROWS,
        help="Maximum rows per Arrow batch streamed into ClickHouse staging (RAM bound)",
    )
    parser.add_argument(
        "--credential-refresh-seconds",
        type=int,
        default=DEFAULT_CREDENTIAL_REFRESH_SECONDS,
        help="Proactively refresh temporary AWS credentials after this many seconds",
    )
    parser.add_argument(
        "--retain-generations",
        type=int,
        default=5,
        help="Minimum number of committed ClickHouse serving generations to retain during GC",
    )
    parser.add_argument(
        "--gc-grace-seconds",
        type=int,
        default=3600,
        help="Grace window in seconds before old committed generation tables may be dropped",
    )
    parser.add_argument(
        "--fence-token",
        type=int,
        default=None,
        help="Optional monotonic coordinator fence token checked against the manifest",
    )
    parser.add_argument(
        "--allow-rollback",
        action="store_true",
        help="Explicitly allow publishing an older cutoff_hour than the currently active generation",
    )
    parser.add_argument(
        "--verify-active-generation",
        action="store_true",
        help="Verify that ClickHouse has a COMMITTED generation with all 5 tables present",
    )
    parser.add_argument(
        "--reconcile-pins",
        action="store_true",
        help="Rewrite S3 active serving pins from ClickHouse committed log without reloading tables",
    )
    parser.add_argument(
        "--stream-pins",
        action="store_true",
        help="When combined with --reconcile-pins, reconcile stream_active_pins.json instead of batch pins",
    )
    parser.add_argument(
        "--lock-prefix",
        default="",
        help="Optional S3 prefix for publisher lock files (defaults to {warehouse_prefix}/locks)",
    )
    parser.add_argument(
        "--pin-prefix",
        default="",
        help="Optional S3 prefix for active_pins.json / stream_active_pins.json (defaults to {warehouse_prefix}/manifests/serving)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    ch_kwargs: dict[str, Any] = {
        "host": args.ch_host,
        "port": args.ch_port,
        "username": args.ch_user,
        "password": args.ch_password,
        "database": args.database,
    }
    if args.ch_secure:
        ch_kwargs["secure"] = True

    if args.verify_active_generation:
        ch_client = clickhouse_connect.get_client(**ch_kwargs)
        try:
            verdict = verify_active_generation_ready(ch_client, database=args.database)
        except Exception as exc:
            logger.error("Active generation verification FAILED: %s", exc)
            return 1
        logger.info(
            "ACTIVE GENERATION VERIFIED generation_id=%s prefix=%s tables=%d",
            verdict["generation_id"],
            verdict["table_prefix"],
            verdict["tables_verified"],
        )
        return 0

    if args.reconcile_pins:
        if args.retain_generations < 1 or args.gc_grace_seconds < 0:
            logger.error("--retain-generations must be >= 1 and --gc-grace-seconds >= 0")
            return 2
        s3_client = boto3.client("s3", region_name=args.region, endpoint_url=resolve_s3_endpoint(args.region))
        ch_client = clickhouse_connect.get_client(**ch_kwargs)
        res = reconcile_active_pins(
            ch_client=ch_client,
            s3_client=s3_client,
            bucket=args.bucket,
            warehouse_prefix=args.warehouse_prefix,
            database=args.database,
            retain_generations=args.retain_generations,
            gc_grace_seconds=args.gc_grace_seconds,
            stream=args.stream_pins,
            pin_prefix=args.pin_prefix,
        )
        logger.info(
            "RECONCILE PINS COMPLETE uri=%s retained=%d stream=%s",
            res["pins_uri"],
            res["retained_count"],
            res["stream"],
        )
        return 0

    if args.start_date is None or args.end_date is None:
        logger.error("--start-date and --end-date are required for batch loading")
        return 2
    if args.ignore_manifest and args.require_manifest:
        logger.error("Conflicting flags: --ignore-manifest cannot be combined with --require-manifest.")
        return 2
    if args.ignore_manifest and args.manifest_uri:
        logger.error("Conflicting flags: --ignore-manifest cannot be combined with --manifest-uri.")
        return 2
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2
    if args.batch_rows < 1:
        logger.error("--batch-rows must be >= 1")
        return 2
    if args.credential_refresh_seconds < 1:
        logger.error("--credential-refresh-seconds must be >= 1")
        return 2
    if args.retain_generations < 1:
        logger.error("--retain-generations must be >= 1")
        return 2
    if args.gc_grace_seconds < 0:
        logger.error("--gc-grace-seconds must be >= 0")
        return 2

    s3_client = boto3.client("s3", region_name=args.region, endpoint_url=resolve_s3_endpoint(args.region))

    manifest = None
    resolved_manifest_uri = args.manifest_uri
    if not args.ignore_manifest:
        manifest = load_publication_manifest(
            s3_client=s3_client,
            bucket=args.bucket,
            warehouse_prefix=args.warehouse_prefix,
            manifest_uri=args.manifest_uri,
        )
        if manifest is None and args.require_manifest:
            logger.error("No committed Gold publication manifest found (--require-manifest set).")
            return 1
        if manifest is not None:
            scheme = "s3a"
            expected_warehouse_root = f"{scheme}://{args.bucket}/{args.warehouse_prefix}"
            try:
                validate_publication_manifest(
                    manifest,
                    expected_catalog_type=args.catalog_type,
                    expected_warehouse_root=expected_warehouse_root,
                    req_start_date=args.start_date,
                    req_end_date=args.end_date,
                )
                if args.fence_token is not None and "fence_token" in manifest:
                    m_fence = manifest.get("fence_token")
                    if m_fence is None or isinstance(m_fence, bool):
                        raise ManifestValidationError(
                            f"Manifest fence_token={m_fence!r} is invalid; expected {args.fence_token}."
                        )
                    try:
                        m_fence_int = int(m_fence)
                    except (TypeError, ValueError) as exc:
                        raise ManifestValidationError(
                            f"Manifest fence_token={m_fence!r} is not an integer."
                        ) from exc
                    if m_fence_int != int(args.fence_token):
                        raise ManifestValidationError(
                            f"Manifest fence_token={m_fence_int} does not match expected --fence-token={args.fence_token}."
                        )
            except ManifestValidationError as exc:
                logger.error("Manifest validation FAILED before ClickHouse mutation: %s", exc)
                return 1
            if not resolved_manifest_uri:
                resolved_manifest_uri = (
                    f"s3://{args.bucket}/{args.warehouse_prefix.strip('/')}/manifests/gold/{manifest['run_id']}.json"
                )

    ch_client = clickhouse_connect.get_client(**ch_kwargs)

    ensure_clickhouse_schema(ch_client, database=args.database)

    result = publish_generation_atomically(
        s3_client=s3_client,
        ch_client=ch_client,
        bucket=args.bucket,
        region=args.region,
        start_date=args.start_date,
        end_date=args.end_date,
        database=args.database,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
        manifest=manifest,
        manifest_uri=resolved_manifest_uri,
        batch_rows=args.batch_rows,
        credential_refresh_seconds=args.credential_refresh_seconds,
        retain_generations=args.retain_generations,
        gc_grace_seconds=args.gc_grace_seconds,
        allow_rollback=args.allow_rollback,
        lock_prefix=args.lock_prefix,
        pin_prefix=args.pin_prefix,
        catalog_uri=args.catalog_uri or None,
    )
    counts = result["counts"]
    fence_log = f" fence_token={args.fence_token}" if args.fence_token is not None else ""
    logger.info(
        "SYNC COMPLETE run_id=%s generation_id=%s prefix=%s%s post_commit_ok=%s pin_sync=%s daily_rows=%d "
        "hourly_summary_rows=%d hourly_top_rows=%d burst_rows=%d",
        result["run_id"],
        result["generation_id"],
        result["table_prefix"],
        fence_log,
        result.get("post_commit_ok", True),
        result.get("pin_sync_status", "unknown"),
        counts["pageviews_daily"],
        counts["hourly_traffic_summary"],
        counts["pageviews_hourly_top"],
        counts["attention_bursts"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
