import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import logging
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator

import boto3
from botocore.exceptions import ClientError
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

WIKIMEDIA_BASE_URL = "https://dumps.wikimedia.org/other/pageviews"
USER_AGENT = "wikipedia-attention-observation/0.1 (data-engineering-study; contact: local-dev)"
SPOOL_MAX_BYTES = 32 * 1024 * 1024  # 32 MB RAM buffer before spilling to /tmp

_thread_local = threading.local()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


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


def get_thread_clients(region: str) -> tuple[requests.Session, object]:
    """Return thread-local HTTP session and S3 client for safe concurrent ingestion."""
    if not hasattr(_thread_local, "http_session"):
        _thread_local.http_session = create_http_session()
    if not hasattr(_thread_local, "s3_client"):
        _thread_local.s3_client = boto3.Session(region_name=region).client("s3")
    return _thread_local.http_session, _thread_local.s3_client


def object_exists(s3_client, bucket: str, key: str) -> bool:
    """Return True if the S3 object already exists; raise on non-404 errors."""
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status_code == 404:
            return False
        raise

def ingest_hour(
    session: requests.Session,
    s3_client,
    bucket: str,
    ts: datetime,
    target_domains: set[bytes],
    dry_run: bool = False,
) -> str:
    """Stream, filter by target domains, re-compress, and upload one hourly dump to S3."""
    url = build_wikimedia_url(ts)
    key = build_s3_key(ts)

    if object_exists(s3_client, bucket, key):
        logger.info("SKIP already exists: s3://%s/%s", bucket, key)
        return "skipped"

    if dry_run:
        logger.info("DRY-RUN would ingest %s -> s3://%s/%s", url, bucket, key)
        return "dry_run"

    logger.info("START streaming %s -> s3://%s/%s", url, bucket, key)
    started_at = time.monotonic()
    total_rows = 0
    kept_rows = 0

    with session.get(url, stream=True, timeout=(10, 120)) as response:
        if response.status_code == 404:
            logger.warning("MISSING upstream dump (404): %s", url)
            return "missing"
        response.raise_for_status()
        response.raw.decode_content = False

        with tempfile.SpooledTemporaryFile(max_size=SPOOL_MAX_BYTES) as buffer:
            with (
                gzip.GzipFile(fileobj=response.raw, mode="rb") as gz_in,
                gzip.GzipFile(fileobj=buffer, mode="wb", compresslevel=6) as gz_out,
            ):
                for line in gz_in:
                    total_rows += 1
                    space_idx = line.find(b" ")
                    if space_idx != -1 and line[:space_idx] in target_domains:
                        gz_out.write(line)
                        kept_rows += 1

            buffer.seek(0)
            s3_client.upload_fileobj(
                Fileobj=buffer,
                Bucket=bucket,
                Key=key,
                ExtraArgs={
                    "ContentType": "application/gzip",
                    "Metadata": {
                        "source_url": url,
                        "utc_hour": ts.strftime("%Y-%m-%dT%H:00:00Z"),
                        "domains": ",".join(sorted(d.decode("utf-8") for d in target_domains)),
                        "total_rows": str(total_rows),
                        "kept_rows": str(kept_rows),
                    },
                },
            )

    elapsed = time.monotonic() - started_at
    logger.info(
        "DONE s3://%s/%s kept=%d/%d rows in %.2fs",
        bucket,
        key,
        kept_rows,
        total_rows,
        elapsed,
    )
    return "uploaded"

def parse_utc_hour(value: str) -> datetime:
    """Parse an ISO hour string (YYYY-MM-DDTHH) into a timezone-aware UTC datetime."""
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid hour format '{value}'. Expected YYYY-MM-DDTHH (e.g. 2026-11-01T00)."
        ) from exc
    return dt.replace(tzinfo=timezone.utc)


def parse_args() -> argparse.Namespace:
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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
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

    hours = list(iter_hours(args.start, args.end))
    logger.info("Scheduled %d UTC hour(s) with %d worker(s)", len(hours), args.workers)

    def _run_one(ts: datetime) -> str:
        session, s3_client = get_thread_clients(args.region)
        status = ingest_hour(
            session=session,
            s3_client=s3_client,
            bucket=args.bucket,
            ts=ts,
            target_domains=target_domains,
            dry_run=args.dry_run,
        )
        if status == "uploaded" and args.sleep_seconds > 0:
            time.sleep(args.sleep_seconds)
        return status

    counts = {"uploaded": 0, "skipped": 0, "missing": 0, "dry_run": 0}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(_run_one, ts): ts for ts in hours}
        for future in as_completed(futures):
            status = future.result()
            counts[status] += 1

    logger.info("SUMMARY %s", counts)
    return 0


if __name__ == "__main__":
    sys.exit(main())
