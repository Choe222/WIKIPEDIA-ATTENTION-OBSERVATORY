from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import gzip
import json
import logging
import sys
import time
from typing import Iterator

import boto3
from confluent_kafka import Producer

try:
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        normalize_raw_pageview_line,
    )
except ImportError:
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        normalize_raw_pageview_line,
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


class DeliveryTracker:
    """Track Kafka delivery callbacks so enqueue counts are never mistaken for delivered records."""

    def __init__(self) -> None:
        self.delivered = 0
        self.failed = 0
        self.last_error: str | None = None

    def callback(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            self.last_error = str(err)
            if self.failed <= 5:
                logger.error("Kafka delivery FAILED: %s", err)
        else:
            self.delivered += 1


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


def parse_pageview_line(
    raw_line: bytes,
    event_hour_iso: str,
    line_no: int = 0,
    allowed_domains: tuple[str, ...] = ALLOWED_DOMAINS,
) -> dict | None:
    """Parse one raw Wikimedia line using the exact shared Silver normalization contract."""
    normalized = normalize_raw_pageview_line(raw_line, allowed_domains=allowed_domains)
    if normalized is None:
        return None
    language, platform, page_title, views = normalized
    return {
        "event_hour": event_hour_iso,
        "language": language,
        "platform": platform,
        "page_title": page_title,
        "view_count": views,
        "line_id": f"{event_hour_iso}:{line_no}",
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
    flush_timeout: float = 30.0,
) -> dict[str, int]:
    """Stream one historical hourly S3 gzip file into Kafka with verified delivery accounting."""
    key = build_s3_key(ts)
    event_hour_iso = ts.strftime("%Y-%m-%dT%H:00:00Z")
    logger.info("REPLAY START s3://%s/%s -> topic=%s", bucket, key, topic)

    obj = s3_client.get_object(Bucket=bucket, Key=key)
    tracker = DeliveryTracker()
    enqueued = 0
    seen_keys: set[tuple[str, str, str]] = set()
    total_views = 0
    window_start = time.monotonic()

    with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
        for line_no, raw_line in enumerate(gz, start=1):
            event = parse_pageview_line(raw_line, event_hour_iso, line_no=line_no)
            if event is None:
                continue

            msg_key = f"{event['language']}:{event['platform']}:{event['page_title']}".encode("utf-8")
            msg_val = json.dumps(event, ensure_ascii=False).encode("utf-8")

            while True:
                try:
                    producer.produce(
                        topic=topic,
                        key=msg_key,
                        value=msg_val,
                        on_delivery=tracker.callback,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)

            enqueued += 1
            seen_keys.add((event["language"], event["platform"], event["page_title"]))
            total_views += int(event["view_count"])
            if enqueued % 500 == 0:
                producer.poll(0)

            if rate_limit > 0:
                expected_elapsed = enqueued / rate_limit
                actual_elapsed = time.monotonic() - window_start
                if expected_elapsed > actual_elapsed:
                    time.sleep(expected_elapsed - actual_elapsed)

            if max_events > 0 and enqueued >= max_events:
                break

    remaining = producer.flush(timeout=flush_timeout)
    elapsed = max(time.monotonic() - window_start, 1e-6)
    stats = {
        "enqueued": enqueued,
        "delivered": tracker.delivered,
        "failed": tracker.failed,
        "pending_after_flush": int(remaining),
    }

    if tracker.failed > 0 or remaining > 0 or tracker.delivered != enqueued:
        raise RuntimeError(
            f"Kafka delivery incomplete for {key}: {stats} (last_error={tracker.last_error})"
        )

    logger.info(
        "REPLAY DONE key=%s delivered=%d/%d elapsed=%.2fs effective_rate=%.1f events/s",
        key,
        tracker.delivered,
        enqueued,
        elapsed,
        tracker.delivered / elapsed,
    )
    logger.info(
        "REPLAY GROUND_TRUTH hour=%s distinct_keys=%d total_views=%d",
        event_hour_iso,
        len(seen_keys),
        total_views,
    )
    return stats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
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
    parser.add_argument(
        "--acks",
        default="all",
        choices=["all", "1", "0"],
        help="Kafka producer acks setting (default: all; note single-broker HA still requires RF>=3)",
    )
    parser.add_argument(
        "--flush-timeout",
        type=float,
        default=30.0,
        help="Seconds to wait for broker delivery acknowledgements on flush",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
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
            "acks": args.acks,
            "enable.idempotence": args.acks == "all",
        }
    )

    total_delivered = 0
    try:
        for ts in iter_hours(args.start, args.end):
            stats = replay_hour(
                s3_client=s3_client,
                producer=producer,
                bucket=args.bucket,
                topic=args.topic,
                ts=ts,
                rate_limit=args.rate_limit,
                max_events=args.max_events,
                flush_timeout=args.flush_timeout,
            )
            total_delivered += stats["delivered"]
    except Exception as exc:
        logger.error("REPLAY FAILED: %s", exc)
        return 1

    logger.info("REPLAY SUMMARY total_delivered=%d", total_delivered)
    return 0


if __name__ == "__main__":
    sys.exit(main())
