from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime
import gzip
import logging
import os
import statistics
import sys
import time
from typing import Any

import boto3
import clickhouse_connect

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


def _iter_normalized_raw_lines(
    s3_client, bucket: str, keys: list[str], allowed_domains: tuple[str, ...]
):
    """Stream raw gzipped lines through the exact shared Silver normalization contract."""
    for key in keys:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
        with gzip.GzipFile(fileobj=obj["Body"], mode="rb") as gz:
            for line in gz:
                parsed = normalize_raw_pageview_line(line, allowed_domains=allowed_domains)
                if parsed is not None:
                    yield parsed


def raw_q1_top_pages(
    s3_client, bucket: str, keys: list[str], language: str, limit: int = 20
) -> list[tuple[str, int]]:
    """Q1 Raw: Decompress raw gzip files using Silver's exact filter/decode rules, return Top-N."""
    target_domains = (language, f"{language}.m")
    counts: dict[str, int] = defaultdict(int)
    for _lang, _plat, title, views in _iter_normalized_raw_lines(
        s3_client, bucket, keys, target_domains
    ):
        counts[title] += views
    # Deterministic tie-breaking matching Gold's `orderBy(total_views DESC, page_title ASC)`
    ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:limit]
    return ranked


def raw_q2_traffic_summary(
    s3_client, bucket: str, keys: list[str]
) -> dict[str, dict[str, int]]:
    """Q2 Raw: Compute desktop/mobile/total views & distinct page counts per language."""
    page_views: dict[tuple[str, str], list[int]] = {}
    for lang, plat, title, views in _iter_normalized_raw_lines(
        s3_client, bucket, keys, ALLOWED_DOMAINS
    ):
        acc = page_views.get((lang, title))
        if acc is None:
            acc = [0, 0]
            page_views[(lang, title)] = acc
        if plat == "desktop":
            acc[0] += views
        else:
            acc[1] += views

    summary: dict[str, dict[str, int]] = {}
    for (lang, _title), (desk, mob) in page_views.items():
        s = summary.setdefault(
            lang, {"total_views": 0, "desktop_views": 0, "mobile_views": 0, "page_count": 0}
        )
        s["desktop_views"] += desk
        s["mobile_views"] += mob
        s["total_views"] += desk + mob
        s["page_count"] += 1
    return summary


def raw_q3_long_tail(
    s3_client, bucket: str, keys: list[str], language: str
) -> dict[str, int]:
    """Q3 Raw: Compute long-tail page buckets using Silver's exact decode & namespace rules."""
    target_domains = (language, f"{language}.m")
    counts: dict[str, int] = defaultdict(int)
    for _lang, _plat, title, views in _iter_normalized_raw_lines(
        s3_client, bucket, keys, target_domains
    ):
        counts[title] += views

    buckets: dict[str, int] = {"1-9": 0, "10-99": 0, "100-999": 0, "1000+": 0}
    for v in counts.values():
        if v < 10:
            buckets["1-9"] += 1
        elif v < 100:
            buckets["10-99"] += 1
        elif v < 1000:
            buckets["100-999"] += 1
        else:
            buckets["1000+"] += 1
    return {k: v for k, v in buckets.items() if v > 0}


def verify_q1_equivalence(
    raw_res: list[tuple[str, int]], ch_rows: list[tuple[Any, ...]]
) -> None:
    ch_norm = [(str(r[0]), int(r[1])) for r in ch_rows]
    if raw_res != ch_norm:
        raise AssertionError(
            f"Q1 semantic mismatch between Raw and ClickHouse:\n  raw={raw_res[:5]}\n  ch ={ch_norm[:5]}"
        )


def verify_q2_equivalence(
    raw_res: dict[str, dict[str, int]], ch_rows: list[tuple[Any, ...]]
) -> None:
    ch_norm = {
        str(r[0]): {
            "total_views": int(r[1]),
            "desktop_views": int(r[2]),
            "mobile_views": int(r[3]),
            "page_count": int(r[4]),
        }
        for r in ch_rows
    }
    if raw_res != ch_norm:
        raise AssertionError(
            f"Q2 semantic mismatch between Raw and ClickHouse:\n  raw={raw_res}\n  ch ={ch_norm}"
        )


def verify_q3_equivalence(
    raw_res: dict[str, int], ch_rows: list[tuple[Any, ...]]
) -> None:
    ch_norm = {str(r[0]): int(r[1]) for r in ch_rows if int(r[1]) > 0}
    if raw_res != ch_norm:
        raise AssertionError(
            f"Q3 semantic mismatch between Raw and ClickHouse:\n  raw={raw_res}\n  ch ={ch_norm}"
        )


def time_cold_and_warm_ms(fn, runs: int) -> tuple[float, float, Any]:
    """Run fn `runs` times; return (cold_ms, warm_median_ms, first_result)."""
    samples: list[float] = []
    first_result = None
    for idx in range(runs):
        t0 = time.perf_counter()
        res = fn()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if idx == 0:
            first_result = res
        samples.append(elapsed_ms)
    cold_ms = samples[0]
    warm_ms = statistics.median(samples[1:]) if len(samples) > 1 else samples[0]
    return cold_ms, warm_ms, first_result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Raw S3 gzip queries vs ClickHouse preaggregated tables with equivalence checks."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--ch-host", default=os.getenv("CH_HOST", "clickhouse"), help="ClickHouse hostname")
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")), help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default=os.getenv("CH_USER", "wiki_obs"), help="ClickHouse username")
    parser.add_argument("--ch-password", default=os.getenv("CH_PASSWORD", ""), help="ClickHouse password")
    parser.add_argument("--database", default=os.getenv("CH_DB", "wiki_obs"), help="ClickHouse database")
    parser.add_argument("--target-date", required=True, type=parse_utc_date, help="UTC date to benchmark (YYYY-MM-DD)")
    parser.add_argument("--language", default="en", choices=["en", "vi"], help="Target language for Q1/Q3")
    parser.add_argument("--runs", type=int, default=3, help="Number of timed repetitions per query (run 1 = cold)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.runs < 1:
        logger.error("--runs must be >= 1")
        return 2

    s3_client = boto3.client("s3", region_name=args.region)
    ch_client = clickhouse_connect.get_client(
        host=args.ch_host,
        port=args.ch_port,
        username=args.ch_user,
        password=args.ch_password,
        database=args.database,
    )

    keys = list_raw_keys_for_date(s3_client, args.bucket, args.target_date)
    if not keys:
        logger.error("No raw gzip objects found for %s", args.target_date)
        return 1
    logger.info("Benchmarking date=%s with %d raw hourly file(s), runs=%d", args.target_date, len(keys), args.runs)

    d_str = args.target_date.isoformat()
    lang = args.language
    db = args.database

    q1_sql = f"""
        SELECT page_title, total_views
        FROM {db}.gold_pageviews_daily
        WHERE language = %(lang)s AND event_date = toDate(%(d)s)
        ORDER BY daily_rank ASC, page_title ASC
        LIMIT 20
    """
    q2_sql = f"""
        SELECT language, sum(total_views), sum(desktop_views), sum(mobile_views), sum(page_count)
        FROM {db}.daily_traffic_summary
        WHERE event_date = toDate(%(d)s)
        GROUP BY language
    """
    q3_sql = f"""
        SELECT
            multiIf(total_views < 10, '1-9', total_views < 100, '10-99', total_views < 1000, '100-999', '1000+') AS bucket,
            count() AS pages
        FROM {db}.gold_pageviews_daily
        WHERE language = %(lang)s AND event_date = toDate(%(d)s)
        GROUP BY bucket
    """

    benchmarks = [
        (
            "Q1_top20_pages",
            lambda: raw_q1_top_pages(s3_client, args.bucket, keys, lang),
            lambda: ch_client.query(q1_sql, parameters={"lang": lang, "d": d_str}).result_rows,
            verify_q1_equivalence,
        ),
        (
            "Q2_daily_traffic_summary",
            lambda: raw_q2_traffic_summary(s3_client, args.bucket, keys),
            lambda: ch_client.query(q2_sql, parameters={"d": d_str}).result_rows,
            verify_q2_equivalence,
        ),
        (
            "Q3_long_tail_buckets",
            lambda: raw_q3_long_tail(s3_client, args.bucket, keys, lang),
            lambda: ch_client.query(q3_sql, parameters={"lang": lang, "d": d_str}).result_rows,
            verify_q3_equivalence,
        ),
    ]

    print(
        "\n> Note: Total speedup reflects combined engine (Python gzip vs ClickHouse C++ columnar), "
        "network I/O (S3 vs local), storage format, and preaggregation — with verified semantic equivalence.\n"
    )
    print("| Query | Equivalence | Raw Cold (ms) | Raw Warm (ms) | CH Cold (ms) | CH Warm (ms) | Warm Speedup | Target >=10x |")
    print("| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |")

    all_passed = True
    for name, raw_fn, ch_fn, verifier in benchmarks:
        raw_cold, raw_warm, raw_res = time_cold_and_warm_ms(raw_fn, args.runs)
        ch_cold, ch_warm, ch_res = time_cold_and_warm_ms(ch_fn, args.runs)
        try:
            verifier(raw_res, ch_res)
            eq_status = "PASS"
        except AssertionError as exc:
            logger.error("%s", exc)
            eq_status = "FAIL"
            all_passed = False

        speedup = raw_warm / max(ch_warm, 0.01)
        passed = eq_status == "PASS" and speedup >= 10.0
        all_passed = all_passed and passed
        print(
            f"| {name} | {eq_status} | {raw_cold:.1f} | {raw_warm:.1f} | "
            f"{ch_cold:.2f} | {ch_warm:.2f} | {speedup:.1f}x | {'PASS' if passed else 'FAIL'} |"
        )

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
