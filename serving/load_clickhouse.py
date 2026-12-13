from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import inspect
import json
import logging
import os
from pathlib import Path
import re
import sys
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
        get_stream_create_sql,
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
        get_stream_create_sql,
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
    from processing.common.s3a import resolve_s3_endpoint
except ImportError:
    REQUIRED_GOLD_TABLES = (
        "pageviews_daily",
        "hourly_traffic_summary",
        "pageviews_hourly_top",
        "attention_bursts",
    )
    REQUIRED_STREAM_TABLES = (
        "hourly_traffic_summary",
        "pageviews_hourly_top",
    )

    def resolve_s3_endpoint() -> str | None:  # type: ignore[misc]
        for var in ("S3_ENDPOINT", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
            val = os.environ.get(var, "").strip()
            if val:
                return val
        return None

    class ManifestValidationError(ValueError):
        """Raised when a Gold publication manifest violates the strict publication contract."""

    def normalize_warehouse_root(uri: str) -> str:
        cleaned = str(uri or "").strip().rstrip("/")
        if cleaned.startswith("s3a://"):
            cleaned = "s3://" + cleaned[len("s3a://") :]
        return cleaned

    def _parse_iso_utc_datetime(value: Any, field_name: str) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise ManifestValidationError(
                f"Manifest field '{field_name}' must be a non-empty ISO UTC timestamp string."
            )
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ManifestValidationError(
                f"Manifest field '{field_name}' has invalid timestamp '{value}'."
            ) from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def validate_publication_manifest(
        manifest: Any,
        expected_catalog_type: str | None = None,
        expected_warehouse_root: str | None = None,
        req_start_date: date | str | None = None,
        req_end_date: date | str | None = None,
    ) -> dict[str, Any]:
        if not isinstance(manifest, dict):
            raise ManifestValidationError("Manifest must be a JSON object.")
        sv = manifest.get("schema_version")
        if not isinstance(sv, int) or isinstance(sv, bool) or sv not in (1, 2):
            raise ManifestValidationError(f"Invalid schema_version={sv!r}.")
        if not isinstance(manifest.get("run_id"), str) or not manifest["run_id"].strip():
            raise ManifestValidationError("Manifest run_id must be non-empty.")
        if manifest.get("status") != "COMMITTED":
            raise ManifestValidationError(f"Non-COMMITTED manifest: {manifest.get('status')!r}.")
        ct = manifest.get("catalog_type")
        if not isinstance(ct, str) or not ct.strip():
            raise ManifestValidationError("Manifest catalog_type missing.")
        if expected_catalog_type is not None and ct != expected_catalog_type:
            raise ManifestValidationError(f"catalog_type mismatch: {ct!r} != {expected_catalog_type!r}.")
        wr = manifest.get("warehouse_root")
        if not isinstance(wr, str) or not wr.strip():
            raise ManifestValidationError("Manifest warehouse_root missing.")
        if expected_warehouse_root is not None and (
            normalize_warehouse_root(wr) != normalize_warehouse_root(expected_warehouse_root)
        ):
            raise ManifestValidationError(f"warehouse_root mismatch: {wr!r} != {expected_warehouse_root!r}.")
        try:
            m_start = datetime.strptime(str(manifest.get("start_date", "")), "%Y-%m-%d").date()
            m_end = datetime.strptime(str(manifest.get("end_date", "")), "%Y-%m-%d").date()
        except ValueError as exc:
            raise ManifestValidationError("Invalid start_date/end_date in manifest.") from exc
        if m_end < m_start:
            raise ManifestValidationError("Manifest end_date < start_date.")
        if req_start_date is not None:
            rs = req_start_date if isinstance(req_start_date, date) else datetime.strptime(str(req_start_date), "%Y-%m-%d").date()
            if m_start > rs:
                raise ManifestValidationError("Manifest start_date does not cover requested start_date.")
        if req_end_date is not None:
            re_ = req_end_date if isinstance(req_end_date, date) else datetime.strptime(str(req_end_date), "%Y-%m-%d").date()
            if m_end < re_:
                raise ManifestValidationError("Manifest end_date does not cover requested end_date.")
        tables = manifest.get("tables")
        if not isinstance(tables, dict):
            raise ManifestValidationError("Manifest tables must be a dict.")
        for t in REQUIRED_GOLD_TABLES:
            entry = tables.get(t)
            if not isinstance(entry, dict):
                raise ManifestValidationError(f"Missing table {t} in manifest.")
            sid = entry.get("snapshot_id")
            if not isinstance(sid, int) or isinstance(sid, bool) or sid <= 0:
                raise ManifestValidationError(f"Invalid snapshot_id for {t}: {sid!r}.")
        if sv >= 2:
            cov = manifest.get("coverage_status")
            pub = manifest.get("publication_status")
            if cov not in ("complete", "partial"):
                raise ManifestValidationError(f"Invalid v2 coverage_status={cov!r}.")
            if pub not in ("final", "provisional"):
                raise ManifestValidationError(f"Invalid v2 publication_status={pub!r}.")
            if (cov == "complete" and pub != "final") or (cov == "partial" and pub != "provisional"):
                raise ManifestValidationError(
                    f"Inconsistent manifest v2 status pair: coverage_status={cov!r}, publication_status={pub!r}."
                )
            _parse_iso_utc_datetime(manifest.get("cutoff_hour"), "cutoff_hour")
            eh = manifest.get("expected_hours")
            ah = manifest.get("available_hours")
            if not isinstance(eh, int) or isinstance(eh, bool) or eh < 0:
                raise ManifestValidationError("Invalid v2 expected_hours.")
            if not isinstance(ah, int) or isinstance(ah, bool) or ah < 0 or ah > eh:
                raise ManifestValidationError("Invalid v2 available_hours.")
            if cov == "complete" and (
                eh != (m_end - m_start).days * 24 + 24
                or ah != eh
                or manifest.get("missing_hours")
                or manifest.get("unpublished_hours")
            ):
                raise ManifestValidationError("Final coverage must include every hour of the date range.")
        return manifest

    def validate_stream_manifest(
        manifest: Any,
        expected_catalog_type: str | None = None,
        expected_warehouse_root: str | None = None,
        expected_session_id: str | None = None,
    ) -> dict[str, Any]:
        if not isinstance(manifest, dict):
            raise ManifestValidationError("Stream manifest must be a JSON object.")
        if manifest.get("schema_version") != 1 or manifest.get("source_mode") != "stream":
            raise ManifestValidationError("Invalid stream manifest schema_version or source_mode.")
        if manifest.get("status") != "COMMITTED" or manifest.get("publication_status") != "provisional":
            raise ManifestValidationError("Stream manifest must have status=COMMITTED and publication_status=provisional.")
        for req_str in ("run_id", "session_id", "catalog_type", "warehouse_root"):
            if not isinstance(manifest.get(req_str), str) or not manifest[req_str].strip():
                raise ManifestValidationError(f"Stream manifest missing {req_str}.")
        if expected_session_id is not None and manifest["session_id"] != expected_session_id:
            raise ManifestValidationError("Stream manifest session_id mismatch.")
        if expected_catalog_type is not None and manifest["catalog_type"] != expected_catalog_type:
            raise ManifestValidationError("Stream manifest catalog_type mismatch.")
        if expected_warehouse_root is not None and (
            normalize_warehouse_root(manifest["warehouse_root"]) != normalize_warehouse_root(expected_warehouse_root)
        ):
            raise ManifestValidationError("Stream manifest warehouse_root mismatch.")
        tables = manifest.get("tables")
        if not isinstance(tables, dict):
            raise ManifestValidationError("Stream manifest tables must be a dict.")
        for t in REQUIRED_STREAM_TABLES:
            entry = tables.get(t)
            sid = entry.get("snapshot_id") if isinstance(entry, dict) else None
            if not isinstance(sid, int) or isinstance(sid, bool) or sid <= 0:
                raise ManifestValidationError(f"Invalid snapshot_id for stream table {t}.")
        etr = manifest.get("event_time_range")
        if not isinstance(etr, dict) or "start_hour" not in etr or "end_hour" not in etr:
            raise ManifestValidationError("Stream manifest missing event_time_range.")
        if etr["start_hour"] or etr["end_hour"]:
            s_dt = _parse_iso_utc_datetime(etr["start_hour"], "start_hour")
            e_dt = _parse_iso_utc_datetime(etr["end_hour"], "end_hour")
            if e_dt < s_dt:
                raise ManifestValidationError("Stream manifest end_hour < start_hour.")
        _parse_iso_utc_datetime(manifest.get("cutoff_hour"), "cutoff_hour")
        cov = manifest.get("coverage")
        if not isinstance(cov, dict) or cov.get("coverage_scope") not in ("full", "subset"):
            raise ManifestValidationError("Stream manifest invalid coverage.")
        if not isinstance(manifest.get("source_versions"), dict):
            raise ManifestValidationError("Stream manifest invalid source_versions.")
        return manifest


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


def parse_utc_date(value: str) -> date:
    """Parse YYYY-MM-DD into a date object."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date format '{value}'. Expected YYYY-MM-DD."
        ) from exc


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
        raise RuntimeError("No AWS credentials found in environment, ~/.aws, or IMDSv2.")
    frozen = creds.get_frozen_credentials()
    props = {
        "s3.region": region,
        "s3.access-key-id": frozen.access_key,
        "s3.secret-access-key": frozen.secret_key,
    }
    if frozen.token:
        props["s3.session-token"] = frozen.token
    s3_endpoint = resolve_s3_endpoint()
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
    glue_client=None,
    s3_properties: dict[str, str] | None = None,
) -> StaticTable:
    """Resolve Iceberg metadata from HadoopCatalog or AWS Glue using fresh credentials."""
    if catalog_type == "glue":
        glue = glue_client or boto3.client("glue", region_name=region)
        resp = glue.get_table(DatabaseName=namespace, Name=table)
        metadata_uri = resp["Table"]["Parameters"]["metadata_location"]
    else:
        hint_key = f"{warehouse_prefix}/{namespace}/{table}/metadata/version-hint.text"
        hint_obj = s3_client.get_object(Bucket=bucket, Key=hint_key)
        version = hint_obj["Body"].read().decode("utf-8").strip()
        metadata_uri = (
            f"s3://{bucket}/{warehouse_prefix}/{namespace}/{table}/metadata/v{version}.metadata.json"
        )
    logger.info("Resolved Iceberg metadata (%s): %s", catalog_type, metadata_uri)
    props = s3_properties if s3_properties is not None else get_iceberg_s3_properties(region)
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
) -> StaticTable:
    sig = inspect.signature(load_iceberg_static_table)
    kwargs: dict[str, Any] = {
        "catalog_type": catalog_type,
        "warehouse_prefix": warehouse_prefix,
    }
    if "s3_properties" in sig.parameters and s3_properties is not None:
        kwargs["s3_properties"] = s3_properties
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
    key = f"{warehouse_prefix.strip('/')}/manifests/serving/active_pins.json"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
        ContentType="application/json",
    )
    uri = f"s3://{bucket}/{key}"
    logger.info("Updated active serving pins registry: %s (%d generation(s))", uri, len(retained_generations))
    return uri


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
    """Drop generation tables older than both `retain_generations` and `gc_grace_seconds`."""
    rows = (
        ch_client.query(
            f"""
            SELECT generation_id, run_id, table_prefix, published_at, snapshots_json
            FROM {database}.publication_log
            WHERE status = 'COMMITTED' AND table_prefix != '' AND generation_id != ''
            ORDER BY published_at DESC
            """
        ).result_rows
        or []
    )
    now = now_utc or datetime.now(timezone.utc)
    seen: set[str] = set()
    generations: list[dict[str, Any]] = []
    for gen_id, run_id, prefix, pub_at, snaps in rows:
        gid = str(gen_id)
        if gid in seen:
            continue
        seen.add(gid)
        generations.append(
            {
                "generation_id": gid,
                "run_id": str(run_id),
                "table_prefix": str(prefix),
                "published_at": pub_at,
                "snapshots_json": snaps,
            }
        )

    retained: list[dict[str, Any]] = []
    dropped_prefixes: list[str] = []
    keep_n = max(1, int(retain_generations))

    for idx, gen in enumerate(generations):
        pub_dt = gen["published_at"]
        within_grace = False
        if isinstance(pub_dt, datetime):
            dt_utc = pub_dt if pub_dt.tzinfo is not None else pub_dt.replace(tzinfo=timezone.utc)
            within_grace = (now - dt_utc).total_seconds() < gc_grace_seconds

        if idx < keep_n or within_grace:
            retained.append(gen)
        else:
            prefix = gen["table_prefix"]
            for short in GENERATION_TABLE_SHORTS:
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{prefix}{short}")
            dropped_prefixes.append(prefix)
            logger.info("GC dropped expired generation tables for %s (%s)", gen["generation_id"], prefix)

    if s3_client is not None and bucket:
        write_active_pins(
            s3_client=s3_client,
            bucket=bucket,
            warehouse_prefix=warehouse_prefix,
            retained_generations=retained,
        )

    return dropped_prefixes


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
) -> dict[str, Any]:
    """Publish a complete 5-table immutable generation and flip `publication_log` atomically."""
    now_utc = datetime.now(timezone.utc)
    rand_hex = uuid.uuid4().hex[:6]
    generation_id = f"gen-{now_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
    gen_token = f"g_{now_utc.strftime('%Y%m%dT%H%M%S')}_{rand_hex}"
    table_prefix = f"pub_{gen_token}_"

    run_id = (
        manifest["run_id"]
        if manifest is not None
        else f"load-{now_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
    )

    prev_gen = resolve_active_generation(ch_client, database=database)
    prev_prefix = prev_gen["table_prefix"] if prev_gen is not None else None

    cred_manager = CredentialRefreshManager(
        region=region,
        refresh_interval_seconds=credential_refresh_seconds,
    )

    pinned_snapshots: dict[str, int | None] = {}
    counts: dict[str, int] = {}
    committed = False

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
            )

        _verify_generation_cross_table_totals(
            ch_client=ch_client,
            database=database,
            table_prefix=table_prefix,
            start_date=start_date,
            end_date=end_date,
        )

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
            published_at=now_utc,
        )
        committed = True
    finally:
        if not committed:
            for short in GENERATION_TABLE_SHORTS:
                try:
                    ch_client.command(f"DROP TABLE IF EXISTS {database}.{table_prefix}{short}")
                except Exception as cleanup_exc:
                    logger.warning(
                        "Failed to clean up uncommitted generation table %s.%s%s: %s",
                        database,
                        table_prefix,
                        short,
                        cleanup_exc,
                    )

    gc_old_generations(
        ch_client=ch_client,
        database=database,
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
    )

    return {
        "run_id": run_id,
        "generation_id": generation_id,
        "table_prefix": table_prefix,
        "counts": counts,
        "snapshots": pinned_snapshots,
    }


def write_stream_active_pins(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    retained_generations: list[dict[str, Any]],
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
    key = f"{warehouse_prefix.strip('/')}/manifests/serving/stream_active_pins.json"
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
    """Drop expired stream_pub_* generation tables without ever touching batch pub_* tables."""
    rows = (
        ch_client.query(
            f"""
            SELECT generation_id, run_id, table_prefix, published_at, snapshots_json
            FROM {database}.stream_publication_log
            WHERE status = 'COMMITTED' AND table_prefix != '' AND generation_id != ''
            ORDER BY published_at DESC
            """
        ).result_rows
        or []
    )
    now = now_utc or datetime.now(timezone.utc)
    seen: set[str] = set()
    generations: list[dict[str, Any]] = []
    for gen_id, run_id, prefix, pub_at, snaps in rows:
        gid = str(gen_id)
        if gid in seen or not str(prefix).startswith("stream_pub_"):
            continue
        seen.add(gid)
        generations.append(
            {
                "generation_id": gid,
                "run_id": str(run_id),
                "table_prefix": str(prefix),
                "published_at": pub_at,
                "snapshots_json": snaps,
            }
        )

    retained: list[dict[str, Any]] = []
    dropped_prefixes: list[str] = []
    keep_n = max(1, int(retain_generations))

    for idx, gen in enumerate(generations):
        pub_dt = gen["published_at"]
        within_grace = False
        if isinstance(pub_dt, datetime):
            dt_utc = pub_dt if pub_dt.tzinfo is not None else pub_dt.replace(tzinfo=timezone.utc)
            within_grace = (now - dt_utc).total_seconds() < gc_grace_seconds

        if idx < keep_n or within_grace:
            retained.append(gen)
        else:
            prefix = gen["table_prefix"]
            for short in STREAM_GENERATION_TABLE_SHORTS:
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{prefix}{short}")
            dropped_prefixes.append(prefix)

    if s3_client is not None and bucket:
        write_stream_active_pins(
            s3_client=s3_client,
            bucket=bucket,
            warehouse_prefix=warehouse_prefix,
            retained_generations=retained,
        )

    return dropped_prefixes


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
) -> dict[str, Any]:
    """Publish an isolated stream generation inside ClickHouse (no-op if snapshots unchanged)."""
    database = validate_identifier(database)
    validate_stream_manifest(manifest)
    ensure_stream_serving_schema(ch_client, database=database)

    # Map ClickHouse short names to Stream Manifest table keys
    spec_pairs = (
        ("hourly_traffic_summary", "stream_hourly_traffic_summary", "total_views"),
        ("pageviews_hourly_top", "stream_pageviews_hourly_top", "hourly_views"),
    )
    pinned_snapshots = {
        ice_name: int(manifest["tables"][ice_name]["snapshot_id"])
        for ice_name, _, _ in spec_pairs
    }

    prev = resolve_active_stream_generation(ch_client, database=database)
    if prev is not None and _normalize_pin_snapshots(prev.get("snapshots_json")) == pinned_snapshots:
        return {
            "status": "noop",
            "reason": "unchanged_snapshots",
            "generation_id": prev["generation_id"],
            "table_prefix": prev["table_prefix"],
            "snapshots": pinned_snapshots,
            "load_rows": 0,
            "load_bytes": 0,
            "load_elapsed_ms": 0,
        }

    t0 = time.monotonic()
    now_utc = datetime.now(timezone.utc)
    rand_hex = uuid.uuid4().hex[:6]
    generation_id = f"sgen-{now_utc.strftime('%Y%m%dT%H%M%SZ')}-{rand_hex}"
    gen_token = f"sg_{now_utc.strftime('%Y%m%dT%H%M%S')}_{rand_hex}"
    table_prefix = f"stream_pub_{gen_token}_"

    cred_manager = CredentialRefreshManager(
        region=region,
        refresh_interval_seconds=credential_refresh_seconds,
    )
    window_dates = _stream_window_dates(manifest)
    counts: dict[str, int] = {}
    committed = False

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
                )
        else:
            for ice_name, _, _ in spec_pairs:
                counts[ice_name] = 0

        _verify_stream_generation_invariants(ch_client, database=database, table_prefix=table_prefix)

        if fence_check is not None:
            fence_check()

        cov = manifest["coverage"]
        etr = manifest["event_time_range"]
        ch_client.insert(
            f"{database}.stream_publication_log",
            [
                [
                    manifest["run_id"],
                    manifest["session_id"],
                    generation_id,
                    table_prefix,
                    now_utc,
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
            ],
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

    gc_old_stream_generations(
        ch_client=ch_client,
        database=database,
        retain_generations=retain_generations,
        gc_grace_seconds=gc_grace_seconds,
        s3_client=s3_client,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
    )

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
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    return {
        "status": "committed",
        "run_id": manifest["run_id"],
        "session_id": manifest["session_id"],
        "generation_id": generation_id,
        "table_prefix": table_prefix,
        "counts": counts,
        "snapshots": pinned_snapshots,
        "load_rows": sum(counts.values()),
        "load_bytes": load_bytes,
        "load_elapsed_ms": elapsed_ms,
        "peak_rss_mb": _peak_rss_mb(),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load Iceberg Gold tables from S3 into ClickHouse serving layer atomically."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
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
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "glue"],
        default="hadoop",
        help="Iceberg catalog backend (hadoop for local/single-node, glue for distributed EMR)",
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
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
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

    s3_client = boto3.client("s3", region_name=args.region, endpoint_url=resolve_s3_endpoint())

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
            scheme = "s3" if args.catalog_type == "glue" else "s3a"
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

    ch_kwargs: dict[str, Any] = {
        "host": args.ch_host,
        "port": args.ch_port,
        "username": args.ch_user,
        "password": args.ch_password,
        "database": args.database,
    }
    if args.ch_secure:
        ch_kwargs["secure"] = True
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
    )
    counts = result["counts"]
    fence_log = f" fence_token={args.fence_token}" if args.fence_token is not None else ""
    logger.info(
        "SYNC COMPLETE run_id=%s generation_id=%s prefix=%s%s daily_rows=%d "
        "hourly_summary_rows=%d hourly_top_rows=%d burst_rows=%d",
        result["run_id"],
        result["generation_id"],
        result["table_prefix"],
        fence_log,
        counts["pageviews_daily"],
        counts["hourly_traffic_summary"],
        counts["pageviews_hourly_top"],
        counts["attention_bursts"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
