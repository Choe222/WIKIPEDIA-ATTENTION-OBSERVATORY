import argparse
import gzip
import json
import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Iterator
from urllib.parse import unquote

import boto3
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def parse_utc_hour(value: str) -> datetime:
    """Parse YYYY-MM-DDTHH into a timezone-aware UTC datetime."""
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid hour format '{value}'. Expected YYYY-MM-DDTHH."
        ) from exc
    return dt.replace(tzinfo=timezone.utc)


def iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every UTC hour in [start, end] inclusive."""
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def build_s3_key(ts: datetime, prefix: str = "raw/pageviews") -> str:
    """Build the Hive-partitioned S3 object key for a UTC hour."""
    filename = f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    return (
        f"{prefix}/year={ts.strftime('%Y')}/month={ts.strftime('%m')}"
        f"/day={ts.strftime('%d')}/hour={ts.strftime('%H')}/{filename}"
    )

def parse_pageview_line(raw_line: bytes, event_hour_iso: str) -> dict | None:
    """Parse one raw Wikimedia pageview line into a structured JSON-ready dict."""
    parts = raw_line.decode("utf-8", errors="replace").strip().split(" ")
    if len(parts) < 3:
        return None
    domain_code, raw_title, raw_views = parts[0], parts[1], parts[2]
    if domain_code not in ("en", "en.m", "vi", "vi.m"):
        return None
    try:
        views = int(raw_views)
    except ValueError:
        return None
    if views <= 0:
        return None

    language = domain_code.split(".")[0]
    platform = "mobile" if domain_code.endswith(".m") else "desktop"
    return {
        "event_hour": event_hour_iso,
        "language": language,
        "platform": platform,
        "page_title": unquote(raw_title),
        "view_count": views,
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }


def replay_hour(
    s3_client,
    producer: Producer,
    bucket: str,
    topic: str,
    ts: datetime,
    rate_limit: float,
    max_events: int,
) -> int:
    """Stream one historical hourly S3 gzip file into Kafka at a controlled rate."""
    key = build_s3_key(ts)
    event_hour_iso = ts.strftime("%Y-%m-%dT%H:00:00Z")
    logger.info("REPLAY START s3://%s/%s -> topic=%s", bucket, key, topic)

    obj = s3_client.get_object(Bucket=bucket, Key=key)
    sent = 0
    window_start = time.monotonic()

    with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
        for raw_line in gz:
            event = parse_pageview_line(raw_line, event_hour_iso)
            if event is None:
                continue

            msg_key = f"{event['language']}:{event['page_title']}".encode("utf-8")
            msg_val = json.dumps(event, ensure_ascii=False).encode("utf-8")

            while True:
                try:
                    producer.produce(topic=topic, key=msg_key, value=msg_val)
                    break
                except BufferError:
                    producer.poll(0.1)

            sent += 1
            if sent % 500 == 0:
                producer.poll(0)

            if rate_limit > 0:
                expected_elapsed = sent / rate_limit
                actual_elapsed = time.monotonic() - window_start
                if expected_elapsed > actual_elapsed:
                    time.sleep(expected_elapsed - actual_elapsed)

            if max_events > 0 and sent >= max_events:
                break

    producer.flush(timeout=30)
    elapsed = max(time.monotonic() - window_start, 1e-6)
    logger.info(
        "REPLAY DONE key=%s sent=%d elapsed=%.2fs effective_rate=%.1f events/s",
        key,
        sent,
        elapsed,
        sent / elapsed,
    )
    return sent

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay historical S3 Wikimedia pageview dumps into Kafka."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--bootstrap-servers", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="wiki.pageviews.raw", help="Target Kafka topic")
    parser.add_argument("--start", required=True, type=parse_utc_hour, help="Start UTC hour (YYYY-MM-DDTHH)")
    parser.add_argument("--end", required=True, type=parse_utc_hour, help="End UTC hour inclusive (YYYY-MM-DDTHH)")
    parser.add_argument(
        "--rate-limit",
        type=float,
        default=2000.0,
        help="Target events per second (0 for unlimited throughput)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Optional cap on events per hour for quick smoke tests (0 for full file)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
        return 2

    s3_client = boto3.client("s3", region_name=args.region)
    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "linger.ms": 20,
            "batch.size": 65536,
            "compression.type": "lz4",
            "acks": "1",
        }
    )

    total_sent = 0
    for ts in iter_hours(args.start, args.end):
        total_sent += replay_hour(
            s3_client=s3_client,
            producer=producer,
            bucket=args.bucket,
            topic=args.topic,
            ts=ts,
            rate_limit=args.rate_limit,
            max_events=args.max_events,
        )

    logger.info("REPLAY SUMMARY total_sent=%d", total_sent)
    return 0


if __name__ == "__main__":
    sys.exit(main())
