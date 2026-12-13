from __future__ import annotations

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import boto3
from botocore.exceptions import ClientError
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

WIKIMEDIA_BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
USER_AGENT = "wikipedia-attention-observation/0.2 (data-engineering-study; contact: local-dev)"
SPOOL_MAX_BYTES = 32 * 1024 * 1024  # 32 MB RAM buffer before spilling to /tmp

_thread_local = threading.local()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def canonical_domains_str(target_domains: set[bytes]) -> str:
    """Return canonical sorted comma-separated domain list for S3 metadata comparison."""
    return ",".join(sorted(d.decode("utf-8") for d in target_domains))


def build_wikimedia_url(ts: datetime) -> str:
    """Build the official Wikimedia hourly pageview dump URL for a UTC hour."""
    year = ts.strftime("%Y")
    year_month = ts.strftime("%Y-%m")
    filename = f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    return f"{WIKIMEDIA_BASE_URL}/{year}/{year_month}/{filename}"


def build_s3_key(ts: datetime, prefix: str = "raw/pageviews") -> str:
    """Build a Hive-partitioned S3 object key for a UTC hour."""
    filename = f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    return (
        f"{prefix}/year={ts.strftime('%Y')}/month={ts.strftime('%m')}"
        f"/day={ts.strftime('%d')}/hour={ts.strftime('%H')}/{filename}"
    )


def iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every UTC hour from start to end inclusive."""
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def create_http_session() -> requests.Session:
    """Create an HTTP session with retry backoff and Wikimedia-compliant User-Agent."""
    retry_strategy = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "HEAD"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _resolve_s3_endpoint() -> str | None:
    for var in ("S3_ENDPOINT", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
        val = os.environ.get(var, "").strip()
        if val:
            return val
    return None


def get_thread_clients(region: str) -> tuple[requests.Session, Any]:
    """Return thread-local HTTP session and S3 client for safe concurrent ingestion."""
    if not hasattr(_thread_local, "http_session"):
        _thread_local.http_session = create_http_session()
    if not hasattr(_thread_local, "s3_client"):
        endpoint_url = _resolve_s3_endpoint()
        _thread_local.s3_client = boto3.Session(region_name=region).client(
            "s3", endpoint_url=endpoint_url
        )
    return _thread_local.http_session, _thread_local.s3_client


def inspect_existing_object(s3_client, bucket: str, key: str) -> dict[str, str] | None:
    """Return S3 user metadata dict if object exists, None on 404, raise on other errors."""
    try:
        resp = s3_client.head_object(Bucket=bucket, Key=key)
        raw_meta = resp.get("Metadata") or {}
        return {k.lower(): str(v) for k, v in raw_meta.items()}
    except ClientError as exc:
        status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        err_code = str(exc.response.get("Error", {}).get("Code", ""))
        if status_code == 404 or err_code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def object_exists(s3_client, bucket: str, key: str) -> bool:
    """Backward-compatible existence helper."""
    return inspect_existing_object(s3_client, bucket, key) is not None


def ingest_hour(
    session: requests.Session,
    s3_client,
    bucket: str,
    ts: datetime,
    target_domains: set[bytes],
    dry_run: bool = False,
    overwrite_on_domain_mismatch: bool = False,
    prefix: str = "raw/pageviews",
    backfill_originals: bool = False,
) -> dict[str, Any]:
    """Stream, filter by target domains, re-compress, and upload one hourly dump to S3.

    Verifies existing S3 object domain metadata before skipping so changing `--domains`
    never silently reuses an incompatible raw object.
    """
    url = build_wikimedia_url(ts)
    key = build_s3_key(ts, prefix=prefix)
    utc_hour = ts.strftime("%Y-%m-%dT%H:00:00Z")
    requested_domains = canonical_domains_str(target_domains)

    original_key = build_s3_key(ts, prefix="raw/originals")
    if key == original_key:
        raise ValueError("Selected data must use a separate prefix")
    existing_meta = inspect_existing_object(s3_client, bucket, key)
    if existing_meta is not None:
        existing_domains = ",".join(
            sorted(d.strip() for d in existing_meta.get("domains", "").split(",") if d.strip())
        )
        if existing_domains and existing_domains != requested_domains:
            if not overwrite_on_domain_mismatch:
                logger.error(
                    "DOMAIN MISMATCH s3://%s/%s existing_domains=%s requested_domains=%s "
                    "(pass --overwrite-on-domain-mismatch to re-ingest)",
                    bucket,
                    key,
                    existing_domains,
                    requested_domains,
                )
                return {
                    "utc_hour": utc_hour,
                    "source_url": url,
                    "s3_key": key,
                    "status": "domain_mismatch",
                    "requested_domains": requested_domains,
                    "existing_domains": existing_domains,
                    "total_rows": 0,
                    "kept_rows": 0,
                    "raw_bytes": 0,
                    "compressed_bytes": 0,
                    "sha256": None,
                }
            logger.warning(
                "RE-INGEST on domain mismatch s3://%s/%s (%s -> %s)",
                bucket,
                key,
                existing_domains,
                requested_domains,
            )
        else:
            needs_original_backfill = backfill_originals and (
                not existing_meta.get("original_sha256")
                or inspect_existing_object(s3_client, bucket, original_key) is None
            )
            if not needs_original_backfill:
                if not existing_domains:
                    logger.warning(
                        "SKIP legacy object without domains metadata: s3://%s/%s", bucket, key
                    )
                else:
                    logger.info("SKIP already exists (domains=%s): s3://%s/%s", existing_domains, bucket, key)
                return {
                    "utc_hour": utc_hour,
                    "source_url": url,
                    "s3_key": key,
                    "status": "skipped",
                    "requested_domains": requested_domains,
                    "existing_domains": existing_domains or None,
                    "total_rows": int(existing_meta.get("total_rows", 0)),
                    "kept_rows": int(existing_meta.get("kept_rows", 0)),
                    "raw_bytes": int(existing_meta.get("raw_bytes", 0)),
                    "compressed_bytes": int(existing_meta.get("compressed_bytes", 0)),
                    "sha256": existing_meta.get("sha256"),
                    "original_key": existing_meta.get("original_key"),
                    "original_sha256": existing_meta.get("original_sha256"),
                    "original_bytes": int(existing_meta.get("original_bytes", 0)),
                }
            logger.info(
                "BACKFILL ORIGINAL for existing selected object: s3://%s/%s",
                bucket,
                original_key,
            )

    if dry_run:
        logger.info("DRY-RUN would ingest %s -> s3://%s/%s", url, bucket, key)
        return {
            "utc_hour": utc_hour,
            "source_url": url,
            "s3_key": key,
            "status": "dry_run",
            "requested_domains": requested_domains,
            "existing_domains": None,
            "total_rows": 0,
            "kept_rows": 0,
            "raw_bytes": 0,
            "compressed_bytes": 0,
            "sha256": None,
        }

    logger.info("START streaming %s -> s3://%s/%s", url, bucket, key)
    started_at = time.monotonic()
    total_rows = 0
    kept_rows = 0
    raw_bytes = 0
    compressed_bytes = 0
    sha256_hex: str | None = None

    with session.get(url, stream=True, timeout=(10, 120)) as response:
        if response.status_code == 404:
            logger.warning("MISSING upstream dump (404): %s", url)
            return {
                "utc_hour": utc_hour,
                "source_url": url,
                "s3_key": key,
                "status": "missing",
                "requested_domains": requested_domains,
                "existing_domains": None,
                "total_rows": 0,
                "kept_rows": 0,
                "raw_bytes": 0,
                "compressed_bytes": 0,
                "sha256": None,
            }
        response.raise_for_status()
        response.raw.decode_content = False

        with (
            tempfile.TemporaryFile() as original,
            tempfile.SpooledTemporaryFile(max_size=SPOOL_MAX_BYTES) as buffer,
        ):
            source_hash = hashlib.sha256()
            while chunk := response.raw.read(1024 * 1024):
                source_hash.update(chunk)
                original.write(chunk)
            original_bytes = original.tell()
            if not original_bytes:
                raise ValueError(f"Empty dump for {utc_hour}")
            original.seek(0)
            with (
                gzip.GzipFile(fileobj=original, mode="rb") as gz_in,
                gzip.GzipFile(fileobj=buffer, mode="wb", compresslevel=6, mtime=0) as gz_out,
            ):
                for line in gz_in:
                    total_rows += 1
                    space_idx = line.find(b" ")
                    if space_idx != -1 and line[:space_idx] in target_domains:
                        gz_out.write(line)
                        kept_rows += 1
                        raw_bytes += len(line)

            compressed_bytes = int(buffer.tell())
            buffer.seek(0)
            hasher = hashlib.sha256()
            while True:
                chunk = buffer.read(65536)
                if not chunk:
                    break
                hasher.update(chunk)
            sha256_hex = hasher.hexdigest()

            original.seek(0)
            source_meta = {
                "source_url": url,
                "utc_hour": utc_hour,
                "original_key": original_key,
                "original_sha256": source_hash.hexdigest(),
                "original_bytes": str(original_bytes),
            }
            try:
                s3_client.put_object(
                    Bucket=bucket, Key=original_key, Body=original,
                    ContentType="application/gzip", Metadata=source_meta,
                    ChecksumSHA256=base64.b64encode(source_hash.digest()).decode("ascii"),
                    IfNoneMatch="*",
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "PreconditionFailed":
                    raise
                prior = inspect_existing_object(s3_client, bucket, original_key)
                if not prior or prior.get("original_sha256") != source_hash.hexdigest():
                    raise ValueError(f"Original dump conflict for {utc_hour}") from exc

            buffer.seek(0)
            s3_client.put_object(
                Bucket=bucket, Key=key, Body=buffer, ContentType="application/gzip",
                Metadata={
                    **source_meta,
                    "domains": requested_domains,
                    "total_rows": str(total_rows),
                    "kept_rows": str(kept_rows),
                    "raw_bytes": str(raw_bytes),
                    "compressed_bytes": str(compressed_bytes),
                    "sha256": sha256_hex,
                },
                **({"IfNoneMatch": "*"} if existing_meta is None else {}),
            )

    elapsed = time.monotonic() - started_at
    logger.info(
        "DONE s3://%s/%s kept=%d/%d rows compressed=%dB sha256=%s in %.2fs",
        bucket,
        key,
        kept_rows,
        total_rows,
        compressed_bytes,
        (sha256_hex or "")[:12],
        elapsed,
    )
    return {
        "utc_hour": utc_hour,
        "source_url": url,
        "s3_key": key,
        "status": "uploaded",
        "requested_domains": requested_domains,
        "existing_domains": requested_domains,
        "total_rows": total_rows,
        "kept_rows": kept_rows,
        "raw_bytes": raw_bytes,
        "compressed_bytes": compressed_bytes,
        "sha256": sha256_hex,
        "original_key": original_key,
        "original_sha256": source_hash.hexdigest(),
        "original_bytes": original_bytes,
    }


def write_manifest(
    manifest: dict[str, Any],
    manifest_out: str | None = None,
    s3_client=None,
    bucket: str | None = None,
    manifest_s3_prefix: str | None = None,
) -> None:
    """Persist structured ingestion coverage manifest locally and/or to S3."""
    payload = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    if manifest_out:
        out_path = Path(manifest_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(payload)
        logger.info("Wrote local ingestion manifest: %s", out_path)

    if s3_client is not None and bucket and manifest_s3_prefix:
        prefix = manifest_s3_prefix.strip("/")
        key = f"{prefix}/{manifest['run_id']}.json"
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=payload,
            ContentType="application/json",
        )
        logger.info("Wrote S3 ingestion manifest: s3://%s/%s", bucket, key)


def parse_utc_hour(value: str) -> datetime:
    """Parse an ISO hour string (YYYY-MM-DDTHH) into a timezone-aware UTC datetime."""
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid hour format '{value}'. Expected YYYY-MM-DDTHH (e.g. 2026-11-01T00)."
        ) from exc
    return dt.replace(tzinfo=timezone.utc)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream and filter Wikimedia hourly pageview dumps into S3 raw layer."
    )
    parser.add_argument("--bucket", required=True, help="Target S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--start", required=True, type=parse_utc_hour, help="Start UTC hour (YYYY-MM-DDTHH)")
    parser.add_argument("--end", required=True, type=parse_utc_hour, help="End UTC hour inclusive (YYYY-MM-DDTHH)")
    parser.add_argument(
        "--domains",
        default="en,en.m,vi,vi.m",
        help="Comma-separated Wikimedia domain codes to keep",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Number of concurrent hourly download workers (keep <= 4 to respect Wikimedia limits)",
    )
    parser.add_argument("--sleep-seconds", type=float, default=0.5, help="Per-worker delay between uploads")
    parser.add_argument("--dry-run", action="store_true", help="Plan actions without uploading")
    parser.add_argument(
        "--overwrite-on-domain-mismatch",
        action="store_true",
        help="Re-ingest raw objects whose existing S3 domains metadata differs from --domains",
    )
    parser.add_argument(
        "--backfill-originals",
        action="store_true",
        help="Backfill immutable raw/originals/ archives and link metadata for existing selected raw objects",
    )
    parser.add_argument(
        "--allow-missing",
        action="store_true",
        help="Return exit code 0 even if upstream 404 hours are missing (marks coverage as partial)",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Optional run identifier for manifest tracking (default: ingest-<UTC timestamp>)",
    )
    parser.add_argument(
        "--manifest-s3-prefix",
        default="manifests/ingestion",
        help="S3 prefix for hourly ingestion coverage manifests (pass empty string to disable)",
    )
    parser.add_argument(
        "--manifest-out",
        default="",
        help="Optional local JSON file path for writing the ingestion manifest",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
        return 2
    if args.workers < 1:
        logger.error("--workers must be >= 1")
        return 2

    target_domains = {d.strip().encode("utf-8") for d in args.domains.split(",") if d.strip()}
    if not target_domains:
        logger.error("--domains must contain at least one domain code")
        return 2

    run_id = args.run_id or f"ingest-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    started_at = datetime.now(timezone.utc).isoformat()
    hours = list(iter_hours(args.start, args.end))
    logger.info("Scheduled %d UTC hour(s) with %d worker(s) run_id=%s", len(hours), args.workers, run_id)

    def _run_one(ts: datetime) -> dict[str, Any]:
        session, s3_client = get_thread_clients(args.region)
        try:
            result = ingest_hour(
                session=session,
                s3_client=s3_client,
                bucket=args.bucket,
                ts=ts,
                target_domains=target_domains,
                dry_run=args.dry_run,
                overwrite_on_domain_mismatch=args.overwrite_on_domain_mismatch,
                backfill_originals=args.backfill_originals,
            )
        except Exception as exc:
            logger.exception("FAILED ingesting %s: %s", ts.isoformat(), exc)
            return {
                "utc_hour": ts.strftime("%Y-%m-%dT%H:00:00Z"),
                "source_url": build_wikimedia_url(ts),
                "s3_key": build_s3_key(ts),
                "status": "failed",
                "requested_domains": canonical_domains_str(target_domains),
                "existing_domains": None,
                "total_rows": 0,
                "kept_rows": 0,
                "raw_bytes": 0,
                "compressed_bytes": 0,
                "sha256": None,
                "error": str(exc),
            }
        if result["status"] == "uploaded" and args.sleep_seconds > 0:
            time.sleep(args.sleep_seconds)
        return result

    counts = {
        "uploaded": 0,
        "skipped": 0,
        "missing": 0,
        "domain_mismatch": 0,
        "failed": 0,
        "dry_run": 0,
    }
    hour_results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(_run_one, ts): ts for ts in hours}
        for future in as_completed(futures):
            result = future.result()
            counts[result["status"]] += 1
            hour_results.append(result)

    hour_results.sort(key=lambda r: r["utc_hour"])
    is_complete = (
        counts["missing"] == 0
        and counts["failed"] == 0
        and counts["domain_mismatch"] == 0
    )
    manifest = {
        "run_id": run_id,
        "started_at": started_at,
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "bucket": args.bucket,
        "start_hour": args.start.strftime("%Y-%m-%dT%H:00:00Z"),
        "end_hour": args.end.strftime("%Y-%m-%dT%H:00:00Z"),
        "domains": canonical_domains_str(target_domains),
        "expected_hours": len(hours),
        "coverage_status": "complete" if is_complete else "partial",
        "counts": counts,
        "totals": {
            "total_rows": sum(int(h.get("total_rows", 0)) for h in hour_results),
            "kept_rows": sum(int(h.get("kept_rows", 0)) for h in hour_results),
            "original_hours": sum(bool(h.get("original_sha256")) for h in hour_results),
            "total_original_bytes": sum(h.get("original_bytes", 0) for h in hour_results),
            "total_raw_bytes": sum(int(h.get("raw_bytes", 0)) for h in hour_results),
            "total_compressed_bytes": sum(int(h.get("compressed_bytes", 0)) for h in hour_results),
        },
        "hours": hour_results,
    }

    s3_for_manifest = None
    if not args.dry_run and args.manifest_s3_prefix:
        _, s3_for_manifest = get_thread_clients(args.region)

    if args.manifest_out or s3_for_manifest is not None:
        write_manifest(
            manifest=manifest,
            manifest_out=args.manifest_out or None,
            s3_client=s3_for_manifest,
            bucket=args.bucket,
            manifest_s3_prefix=args.manifest_s3_prefix or None,
        )

    logger.info("SUMMARY coverage=%s %s", manifest["coverage_status"], counts)

    if counts["failed"] > 0 or counts["domain_mismatch"] > 0:
        return 1
    if counts["missing"] > 0 and not args.allow_missing:
        logger.error(
            "INCOMPLETE COVERAGE: %d/%d hour(s) missing upstream (pass --allow-missing to override)",
            counts["missing"],
            len(hours),
        )
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
