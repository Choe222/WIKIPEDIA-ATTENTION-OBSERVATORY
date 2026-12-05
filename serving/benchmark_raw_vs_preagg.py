import argparse
import gzip
import logging
import statistics
import sys
import time
from collections import defaultdict
from datetime import date, datetime
from urllib.parse import unquote

import boto3
import clickhouse_connect

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def parse_utc_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date format '{value}'. Expected YYYY-MM-DD."
        ) from exc


def list_raw_keys_for_date(s3_client, bucket: str, target_date: date) -> list[str]:
    """List all raw hourly gzip objects stored for a target UTC date."""
    prefix = (
        f"raw/pageviews/year={target_date.strftime('%Y')}/"
        f"month={target_date.strftime('%m')}/day={target_date.strftime('%d')}/"
    )
    keys: list[str] = []
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            if item["Key"].endswith(".gz"):
                keys.append(item["Key"])
    return sorted(keys)


def raw_q1_top_pages(s3_client, bucket: str, keys: list[str], language: str) -> int:
    """Q1 Raw: Decompress raw gzip files, aggregate per page, and return top 20."""
    target_domains = {f"{language}", f"{language}.m"}
    counts: dict[str, int] = defaultdict(int)
    for key in keys:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
            for line in gz:
                parts = line.decode("utf-8", errors="replace").split(" ")
                if len(parts) >= 3 and parts[0] in target_domains:
                    counts[unquote(parts[1])] += int(parts[2])
    top20 = sorted(counts.items(), key=lambda kv: kv[1], reverse=True)[:20]
    return len(top20)


def raw_q2_traffic_summary(s3_client, bucket: str, keys: list[str]) -> int:
    """Q2 Raw: Scan raw gzip files to compute desktop/mobile totals per language."""
    totals: dict[tuple[str, str], int] = defaultdict(int)
    for key in keys:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
            for line in gz:
                parts = line.decode("utf-8", errors="replace").split(" ")
                if len(parts) >= 3 and parts[0] in ("en", "en.m", "vi", "vi.m"):
                    lang = parts[0].split(".")[0]
                    plat = "mobile" if parts[0].endswith(".m") else "desktop"
                    totals[(lang, plat)] += int(parts[2])
    return len(totals)


def raw_q3_long_tail(s3_client, bucket: str, keys: list[str], language: str) -> int:
    """Q3 Raw: Scan raw gzip files to compute page-view long-tail buckets."""
    target_domains = {f"{language}", f"{language}.m"}
    counts: dict[str, int] = defaultdict(int)
    for key in keys:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
            for line in gz:
                parts = line.decode("utf-8", errors="replace").split(" ")
                if len(parts) >= 3 and parts[0] in target_domains:
                    counts[parts[1]] += int(parts[2])
    buckets: dict[str, int] = defaultdict(int)
    for v in counts.values():
        if v < 10:
            buckets["1-9"] += 1
        elif v < 100:
            buckets["10-99"] += 1
        elif v < 1000:
            buckets["100-999"] += 1
        else:
            buckets["1000+"] += 1
    return len(buckets)


def time_median_ms(fn, runs: int) -> float:
    """Execute fn `runs` times and return median elapsed time in milliseconds."""
    samples: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(samples)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Raw S3 gzip queries vs ClickHouse preaggregated Gold/MV tables."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--ch-host", default="clickhouse", help="ClickHouse hostname")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default="wiki_obs", help="ClickHouse username")
    parser.add_argument("--target-date", required=True, type=parse_utc_date, help="UTC date to benchmark (YYYY-MM-DD)")
    parser.add_argument("--language", default="en", choices=["en", "vi"], help="Target language for Q1/Q3")
    parser.add_argument("--runs", type=int, default=3, help="Number of timed repetitions per query")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    s3_client = boto3.client("s3", region_name=args.region)
    ch_client = clickhouse_connect.get_client(
        host=args.ch_host, port=args.ch_port, username=args.ch_user, database="wiki_obs"
    )

    keys = list_raw_keys_for_date(s3_client, args.bucket, args.target_date)
    if not keys:
        logger.error("No raw gzip objects found for %s", args.target_date)
        return 1
    logger.info("Benchmarking date=%s with %d raw hourly file(s), runs=%d", args.target_date, len(keys), args.runs)

    d_str = args.target_date.isoformat()
    lang = args.language

    q1_sql = f"""
        SELECT page_title, total_views, daily_rank
        FROM wiki_obs.gold_pageviews_daily
        WHERE language = '{lang}' AND event_date = '{d_str}'
        ORDER BY daily_rank ASC
        LIMIT 20
    """
    q2_sql = f"""
        SELECT language, sum(total_views), sum(desktop_views), sum(mobile_views), sum(page_count)
        FROM wiki_obs.daily_traffic_summary
        WHERE event_date = '{d_str}'
        GROUP BY language
    """
    q3_sql = f"""
        SELECT
            multiIf(total_views < 10, '1-9', total_views < 100, '10-99', total_views < 1000, '100-999', '1000+') AS bucket,
            count() AS pages
        FROM wiki_obs.gold_pageviews_daily
        WHERE language = '{lang}' AND event_date = '{d_str}'
        GROUP BY bucket
    """

    # Warm up ClickHouse page cache once before timing
    ch_client.query(q1_sql)
    ch_client.query(q2_sql)
    ch_client.query(q3_sql)

    benchmarks = [
        (
            "Q1_top20_pages",
            lambda: raw_q1_top_pages(s3_client, args.bucket, keys, lang),
            lambda: ch_client.query(q1_sql),
        ),
        (
            "Q2_daily_traffic_mv",
            lambda: raw_q2_traffic_summary(s3_client, args.bucket, keys),
            lambda: ch_client.query(q2_sql),
        ),
        (
            "Q3_long_tail_buckets",
            lambda: raw_q3_long_tail(s3_client, args.bucket, keys, lang),
            lambda: ch_client.query(q3_sql),
        ),
    ]

    print("\n| Query | Raw S3 gzip (ms) | ClickHouse Preagg (ms) | Speedup | Target >=10x |")
    print("| :--- | ---: | ---: | ---: | :--- |")
    all_passed = True
    for name, raw_fn, ch_fn in benchmarks:
        raw_ms = time_median_ms(raw_fn, args.runs)
        ch_ms = time_median_ms(ch_fn, args.runs)
        speedup = raw_ms / max(ch_ms, 0.01)
        passed = speedup >= 10.0
        all_passed = all_passed and passed
        print(f"| {name} | {raw_ms:.1f} | {ch_ms:.2f} | {speedup:.1f}x | {'PASS' if passed else 'FAIL'} |")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
