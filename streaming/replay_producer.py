from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
import logging
from pathlib import Path
import sys
import tempfile
import threading
import time
from typing import Iterator

import boto3
from confluent_kafka import Producer

try:
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        SourceChecksumAccumulator,
        build_versioned_line_id,
        compute_source_version,
        normalize_raw_pageview_line,
    )
    from processing.common.s3a import resolve_s3_endpoint
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        SourceChecksumAccumulator,
        build_versioned_line_id,
        compute_source_version,
        normalize_raw_pageview_line,
    )
    from processing.common.s3a import resolve_s3_endpoint

CHUNK_SIZE_BYTES = 1024 * 1024
MAX_SPOOL_BYTES = 32 * 1024 * 1024
_EMIT_LOCK = threading.Lock()
_LAST_EMIT_NS = 0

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


def _next_source_emitted_at() -> str:
    """Return a strictly monotonic UTC ISO-8601 timestamp per replay invocation."""
    global _LAST_EMIT_NS
    with _EMIT_LOCK:
        now_ns = time.time_ns()
        if now_ns <= _LAST_EMIT_NS:
            now_ns = _LAST_EMIT_NS + 1000  # advance by 1 microsecond to preserve ISO ordering
        _LAST_EMIT_NS = now_ns
    dt = datetime.fromtimestamp(now_ns / 1_000_000_000, tz=timezone.utc)
    return dt.isoformat()


def spool_and_hash_body(
    body,
    chunk_size: int = CHUNK_SIZE_BYTES,
    max_spool_bytes: int = MAX_SPOOL_BYTES,
) -> tuple[tempfile.SpooledTemporaryFile, str]:
    """Stream an S3 body in 1 MiB chunks through SHA-256 into a 32 MiB SpooledTemporaryFile."""
    hasher = hashlib.sha256()
    spool = tempfile.SpooledTemporaryFile(max_size=max_spool_bytes)
    try:
        while True:
            chunk = body.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
            spool.write(chunk)
        spool.seek(0)
    except Exception:
        spool.close()
        raise
    finally:
        if hasattr(body, "close"):
            try:
                body.close()
            except Exception:
                pass
    return spool, compute_source_version(hasher.hexdigest())


def parse_pageview_line(
    raw_line: bytes,
    event_hour_iso: str,
    line_no: int = 0,
    allowed_domains: tuple[str, ...] = ALLOWED_DOMAINS,
    source_version: str | None = None,
    source_emitted_at: str | None = None,
    source_key: str | None = None,
    source_revision: int = 1,
    coverage_scope: str = "full",
) -> dict | None:
    """Parse one raw Wikimedia line using the exact shared Silver normalization contract."""
    normalized = normalize_raw_pageview_line(raw_line, allowed_domains=allowed_domains)
    if normalized is None:
        return None
    language, platform, page_title, views = normalized
    emitted_at = datetime.now(timezone.utc).isoformat()
    if source_version is not None and str(source_version).strip():
        resolved_version = compute_source_version(source_version)
        line_id = build_versioned_line_id(event_hour_iso, resolved_version, line_no)
    else:
        resolved_version = "legacy-unknown"
        line_id = f"{event_hour_iso}:{line_no}"
    return {
        "record_type": "data",
        "event_hour": event_hour_iso,
        "language": language,
        "platform": platform,
        "page_title": page_title,
        "view_count": views,
        "source_key": source_key or "",
        "source_version": resolved_version,
        "source_revision": int(source_revision),
        "source_emitted_at": source_emitted_at or emitted_at,
        "line_id": line_id,
        "coverage_scope": coverage_scope,
        "emitted_at": emitted_at,
    }


def _produce_with_backpressure(
    producer: Producer,
    topic: str,
    key: bytes,
    value: bytes,
    tracker: DeliveryTracker,
) -> None:
    while True:
        try:
            producer.produce(
                topic=topic,
                key=key,
                value=value,
                on_delivery=tracker.callback,
            )
            return
        except BufferError:
            producer.poll(0.1)


def replay_hour(
    s3_client,
    producer: Producer,
    bucket: str,
    topic: str,
    ts: datetime,
    rate_limit: float,
    max_events: int,
    flush_timeout: float = 30.0,
    source_version: str | None = None,
    source_emitted_at: str | None = None,
    report_ground_truth: bool = False,
    source_revision: int = 1,
    source_key: str | None = None,
    speedup_factor: float = 0.0,
) -> dict[str, object]:
    """Stream one historical hourly S3 gzip file into Kafka followed by a verified completion marker."""
    if source_revision < 1:
        raise ValueError("source_revision must be >= 1")
    key = build_s3_key(ts)
    resolved_source_key = source_key.strip() if source_key and source_key.strip() else key
    coverage_scope = "subset" if max_events > 0 else "full"
    event_hour_iso = ts.strftime("%Y-%m-%dT%H:00:00Z")
    logger.info("REPLAY START s3://%s/%s -> topic=%s", bucket, key, topic)

    obj = s3_client.get_object(Bucket=bucket, Key=key)
    obj_meta = {str(k).lower(): str(v) for k, v in (obj.get("Metadata") or {}).items()}
    kept_hint = int(obj_meta.get("kept_rows") or 0)
    if rate_limit <= 0 and speedup_factor > 0:
        base_rps = (kept_hint / 3600.0) if kept_hint > 0 else 100.0
        rate_limit = round(base_rps * speedup_factor, 3)
    spool, computed_version = spool_and_hash_body(obj["Body"])
    resolved_version = (
        compute_source_version(source_version)
        if source_version is not None and str(source_version).strip()
        else computed_version
    )
    resolved_emitted_at = source_emitted_at or _next_source_emitted_at()

    tracker = DeliveryTracker()
    checksum_acc = SourceChecksumAccumulator()
    enqueued = 0
    expected_keys = set()
    window_start = time.monotonic()

    try:
        with gzip.GzipFile(fileobj=spool, mode="rb") as gz:
            for line_no, raw_line in enumerate(gz, start=1):
                event = parse_pageview_line(
                    raw_line,
                    event_hour_iso,
                    line_no=line_no,
                    source_version=resolved_version,
                    source_emitted_at=resolved_emitted_at,
                    source_key=resolved_source_key,
                    source_revision=source_revision,
                    coverage_scope=coverage_scope,
                )
                if event is None:
                    continue

                msg_key = f"{event['language']}:{event['platform']}:{event['page_title']}".encode("utf-8")
                msg_val = json.dumps(event, ensure_ascii=False).encode("utf-8")
                _produce_with_backpressure(producer, topic, msg_key, msg_val, tracker)

                enqueued += 1
                checksum_acc.add(
                    event_hour_iso=event_hour_iso,
                    source_version=resolved_version,
                    line_id=event["line_id"],
                    language=event["language"],
                    platform=event["platform"],
                    page_title=event["page_title"],
                    view_count=event["view_count"],
                )
                if report_ground_truth:
                    expected_keys.add((event["language"], event["platform"], event["page_title"]))
                if enqueued % 500 == 0:
                    producer.poll(0)

                if rate_limit > 0:
                    expected_elapsed = enqueued / rate_limit
                    actual_elapsed = time.monotonic() - window_start
                    if expected_elapsed > actual_elapsed:
                        time.sleep(expected_elapsed - actual_elapsed)

                if max_events > 0 and enqueued >= max_events:
                    break
    finally:
        spool.close()

    remaining = producer.flush(timeout=flush_timeout)
    if tracker.failed > 0 or remaining > 0 or tracker.delivered != enqueued:
        data_stats = {
            "enqueued": enqueued,
            "delivered": tracker.delivered,
            "failed": tracker.failed,
            "pending_after_flush": int(remaining),
        }
        raise RuntimeError(
            f"Kafka delivery incomplete for {key}: {data_stats} (last_error={tracker.last_error})"
        )

    completion_payload = {
        "record_type": "completion",
        "event_hour": event_hour_iso,
        "source_key": resolved_source_key,
        "source_version": resolved_version,
        "source_revision": int(source_revision),
        "expected_record_count": checksum_acc.record_count,
        "expected_total_views": checksum_acc.total_views,
        "canonical_checksum": checksum_acc.canonical_checksum,
        "coverage_scope": coverage_scope,
        "max_events": int(max_events),
        "emitted_at": datetime.now(timezone.utc).isoformat(),
    }
    completion_tracker = DeliveryTracker()
    completion_key = (
        f"__completion__|{event_hour_iso}|{resolved_version}|{int(source_revision)}".encode("utf-8")
    )
    completion_val = json.dumps(completion_payload, ensure_ascii=False).encode("utf-8")
    _produce_with_backpressure(producer, topic, completion_key, completion_val, completion_tracker)
    completion_remaining = producer.flush(timeout=flush_timeout)
    if (
        completion_tracker.failed > 0
        or completion_remaining > 0
        or completion_tracker.delivered != 1
    ):
        raise RuntimeError(
            f"Kafka completion delivery incomplete for {key}: "
            f"delivered={completion_tracker.delivered}, failed={completion_tracker.failed}, "
            f"pending={completion_remaining} (last_error={completion_tracker.last_error})"
        )

    elapsed = max(time.monotonic() - window_start, 1e-6)
    stats = {
        "enqueued": enqueued,
        "delivered": tracker.delivered,
        "failed": tracker.failed,
        "pending_after_flush": int(remaining),
        "completion_delivered": completion_tracker.delivered,
        "expected_record_count": checksum_acc.record_count,
        "expected_total_views": checksum_acc.total_views,
        "canonical_checksum": checksum_acc.canonical_checksum,
        "source_revision": int(source_revision),
        "source_key": resolved_source_key,
        "coverage_scope": coverage_scope,
        "event_hour": event_hour_iso,
        "effective_rate_eps": round(tracker.delivered / elapsed, 3),
        "speedup_factor": float(speedup_factor),
    }

    logger.info(
        "REPLAY DONE key=%s source_version=%s rev=%d scope=%s source_emitted_at=%s "
        "delivered=%d/%d views=%d checksum=%s elapsed=%.2fs effective_rate=%.1f events/s",
        key,
        resolved_version,
        int(source_revision),
        coverage_scope,
        resolved_emitted_at,
        tracker.delivered,
        enqueued,
        checksum_acc.total_views,
        checksum_acc.canonical_checksum,
        elapsed,
        tracker.delivered / elapsed,
    )
    if report_ground_truth:
        logger.info("REPLAY GROUND_TRUTH %s", json.dumps({
            "event_hour": event_hour_iso,
            "source_key": resolved_source_key,
            "source_version": resolved_version,
            "source_revision": int(source_revision),
            "coverage_scope": coverage_scope,
            "delivered": tracker.delivered,
            "expected_record_count": checksum_acc.record_count,
            "expected_keys": len(expected_keys),
            "expected_total_views": checksum_acc.total_views,
            "canonical_checksum": checksum_acc.canonical_checksum,
            "expected_distinct_hours": int(enqueued > 0),
        }, sort_keys=True))
    return stats


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay historical S3 Wikimedia pageview dumps into Kafka."
    )
    parser.add_argument("--report-ground-truth", action="store_true", help="Report source totals for a bounded replay experiment (requires --max-events > 0)")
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
    parser.add_argument(
        "--source-version",
        default="",
        help="Optional explicit source_version override (default: sha256:<12-hex> of raw gzip bytes)",
    )
    parser.add_argument(
        "--source-revision",
        type=int,
        default=1,
        help="Authoritative monotonic source revision (>= 1) for ordered corrections",
    )
    parser.add_argument(
        "--source-key",
        default="",
        help="Optional logical source key (default: Hive-partitioned S3 object key)",
    )
    parser.add_argument(
        "--speedup-factor",
        type=float,
        default=0.0,
        help="Optional historical replay speedup multiplier when --rate-limit 0 (scales hourly density / 3600 * factor)",
    )
    parser.add_argument(
        "--run-id",
        default="",
        help="Optional replay run identifier recorded in the replay manifest",
    )
    parser.add_argument(
        "--manifest-out",
        default="",
        help="Optional local JSON path for the replay input manifest",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.report_ground_truth and args.max_events <= 0:
        logger.error("--report-ground-truth requires a bounded --max-events")
        return 2
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
        return 2
    if args.source_revision < 1:
        logger.error("--source-revision must be >= 1")
        return 2
    if args.speedup_factor < 0:
        logger.error("--speedup-factor must be >= 0")
        return 2

    run_id = args.run_id or f"replay-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    started_at = datetime.now(timezone.utc).isoformat()
    s3_client = boto3.client("s3", region_name=args.region, endpoint_url=resolve_s3_endpoint())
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
    hour_manifests: list[dict[str, object]] = []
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
                source_version=args.source_version or None,
                report_ground_truth=args.report_ground_truth,
                source_revision=args.source_revision,
                source_key=args.source_key or None,
                speedup_factor=args.speedup_factor,
            )
            total_delivered += int(stats["delivered"])
            hour_manifests.append(stats)
    except Exception as exc:
        logger.error("REPLAY FAILED: %s", exc)
        return 1

    if args.manifest_out:
        out_path = Path(args.manifest_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_payload = {
            "run_id": run_id,
            "topic": args.topic,
            "bucket": args.bucket,
            "start_hour": args.start.strftime("%Y-%m-%dT%H:00:00Z"),
            "end_hour": args.end.strftime("%Y-%m-%dT%H:00:00Z"),
            "rate_limit": args.rate_limit,
            "speedup_factor": args.speedup_factor,
            "source_revision": args.source_revision,
            "started_at": started_at,
            "completed_at": datetime.now(timezone.utc).isoformat(),
            "total_delivered": total_delivered,
            "hours": hour_manifests,
        }
        out_path.write_text(json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        logger.info("Wrote replay manifest: %s", out_path)

    logger.info("REPLAY SUMMARY run_id=%s total_delivered=%d", run_id, total_delivered)
    return 0


if __name__ == "__main__":
    sys.exit(main())
