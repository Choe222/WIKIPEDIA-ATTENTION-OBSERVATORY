from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime
import gzip
import json
import logging
import os
from pathlib import Path
import statistics
import sys
import time
from typing import Any

import boto3
import clickhouse_connect

try:
    from serving.migrations import resolve_active_generation, validate_identifier, validate_table_prefix
except ImportError:
    from migrations import resolve_active_generation, validate_identifier, validate_table_prefix  # type: ignore[no-redef]

try:
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        normalize_raw_pageview_line,
    )
    from processing.common.s3a import resolve_s3_endpoint
except ImportError:
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        normalize_raw_pageview_line,
    )
    from processing.common.s3a import resolve_s3_endpoint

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
    expected = [
        f"{prefix}hour={hour:02}/pageviews-{target_date:%Y%m%d}-{hour:02}0000.gz"
        for hour in range(24)
    ]
    if sorted(keys) != expected:
        raise ValueError(f"Expected exactly 24 hourly gzip files for {target_date}, found {len(keys)}")
    return expected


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


def build_benchmark_queries(database: str, table_prefix: str = "") -> tuple[str, str, str]:
    """Build Q1/Q2/Q3 ClickHouse queries pinned to a committed generation prefix."""
    database = validate_identifier(database)
    prefix = validate_table_prefix(table_prefix)
    daily_tbl = f"{database}.{prefix}gold_pageviews_daily"
    summary_tbl = f"{database}.{prefix}daily_traffic_summary"
    q1_sql = f"""
        SELECT page_title, total_views
        FROM {daily_tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(d)s)
        ORDER BY daily_rank ASC, page_title ASC
        LIMIT 20
    """
    q2_sql = f"""
        SELECT language, sum(total_views), sum(desktop_views), sum(mobile_views), sum(page_count)
        FROM {summary_tbl}
        WHERE event_date = toDate(%(d)s)
        GROUP BY language
    """
    q3_sql = f"""
        SELECT
            multiIf(total_views < 10, '1-9', total_views < 100, '10-99', total_views < 1000, '100-999', '1000+') AS bucket,
            count() AS pages
        FROM {daily_tbl}
        WHERE language = %(lang)s AND event_date = toDate(%(d)s)
        GROUP BY bucket
    """
    return q1_sql, q2_sql, q3_sql


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Raw S3 gzip queries vs ClickHouse preaggregated tables with equivalence checks."
    )
    parser.add_argument("--bucket", default="", help="S3 lakehouse bucket name (required unless --mode same_engine)")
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
    parser.add_argument("--database", default=os.getenv("CH_DB", "wiki_obs"), help="ClickHouse database")
    parser.add_argument("--target-date", required=True, type=parse_utc_date, help="UTC date to benchmark (YYYY-MM-DD)")
    parser.add_argument("--language", default="en", choices=["en", "vi"], help="Target language for Q1/Q3")
    parser.add_argument("--runs", type=int, default=3, help="Number of timed repetitions per query (run 1 = cold)")
    parser.add_argument(
        "--mode",
        choices=["all", "raw_vs_preagg", "same_engine"],
        default="all",
        help="Benchmark suite mode: all (raw+same-engine), raw_vs_preagg, or same_engine",
    )
    parser.add_argument("--iterations", type=int, default=5, help="Iterations for same-engine ClickHouse benchmark")
    parser.add_argument(
        "--build-refresh-seconds",
        type=float,
        default=None,
        help="Optional measured ClickHouse publication/refresh build time (seconds) to record alongside E01 stats",
    )
    parser.add_argument("--output-json", default="", help="Optional output JSON path for benchmark evidence")
    return parser.parse_args(argv)


def _extract_query_stats(result: Any) -> tuple[int, int]:
    """Extract (read_rows, read_bytes) from clickhouse_connect QueryResult.summary when present."""
    summary = getattr(result, "summary", None)
    if not isinstance(summary, dict):
        return 0, 0
    try:
        rows = int(summary.get("read_rows") or 0)
    except (TypeError, ValueError):
        rows = 0
    try:
        num_bytes = int(summary.get("read_bytes") or 0)
    except (TypeError, ValueError):
        num_bytes = 0
    return rows, num_bytes


def _query_storage_stats(ch_client, database: str, table_prefix: str) -> dict[str, Any]:
    """Read ClickHouse storage footprint for detail vs preaggregated tables."""
    detail_name = f"{table_prefix}gold_pageviews_daily"
    preagg_name = f"{table_prefix}daily_traffic_summary"
    res = ch_client.query(
        """
        SELECT name, coalesce(total_rows, 0), coalesce(total_bytes, 0)
        FROM system.tables
        WHERE database = %(db)s
          AND name IN (%(detail)s, %(preagg)s)
        """,
        parameters={"db": database, "detail": detail_name, "preagg": preagg_name},
    )
    stats_map = {str(r[0]): (int(r[1] or 0), int(r[2] or 0)) for r in res.result_rows}
    detail_rows, detail_bytes = stats_map.get(detail_name, (0, 0))
    preagg_rows, preagg_bytes = stats_map.get(preagg_name, (0, 0))
    return {
        "detail_table": detail_name,
        "preagg_table": preagg_name,
        "detail_rows": detail_rows,
        "detail_bytes": detail_bytes,
        "preagg_rows": preagg_rows,
        "preagg_bytes": preagg_bytes,
        "storage_overhead_ratio": round(preagg_bytes / max(detail_bytes, 1), 6),
    }


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.runs < 1 or args.iterations < 1:
        logger.error("--runs and --iterations must be >= 1")
        return 2
    if args.mode in ("all", "raw_vs_preagg") and not str(args.bucket).strip():
        logger.error("--bucket is required when --mode is %s", args.mode)
        return 2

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

    d_str = args.target_date.isoformat()
    lang = args.language
    db = args.database

    active_gen = resolve_active_generation(ch_client, database=db)
    table_prefix = active_gen["table_prefix"] if active_gen is not None else ""
    if active_gen is not None:
        logger.info(
            "Pinned ClickHouse generation=%s table_prefix=%r",
            active_gen["generation_id"],
            table_prefix,
        )

    all_passed = True
    report: dict[str, Any] = {
        "target_date": d_str,
        "language": lang,
        "database": db,
        "generation_id": active_gen["generation_id"] if active_gen is not None else None,
        "table_prefix": table_prefix,
        "mode": args.mode,
    }

    if args.mode in ("all", "raw_vs_preagg"):
        s3_client = boto3.client("s3", region_name=args.region, endpoint_url=resolve_s3_endpoint())
        try:
            keys = list_raw_keys_for_date(s3_client, args.bucket, args.target_date)
        except ValueError as exc:
            logger.error("%s", exc)
            return 1
        logger.info("Benchmarking date=%s with %d raw hourly file(s), runs=%d", args.target_date, len(keys), args.runs)

        q1_sql, q2_sql, q3_sql = build_benchmark_queries(db, table_prefix=table_prefix)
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

        raw_results = []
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
            raw_results.append({
                "query": name,
                "equivalence": eq_status,
                "raw_cold_ms": round(raw_cold, 3),
                "raw_warm_ms": round(raw_warm, 3),
                "ch_cold_ms": round(ch_cold, 3),
                "ch_warm_ms": round(ch_warm, 3),
                "warm_speedup": round(speedup, 3),
                "passed": passed,
            })
        report["raw_vs_preagg"] = raw_results

    if args.mode in ("all", "same_engine"):
        same_engine = benchmark_clickhouse_detail_vs_preagg(
            ch_client=ch_client,
            database=db,
            table_prefix=table_prefix,
            target_date=args.target_date,
            iterations=args.iterations,
            include_storage_stats=True,
            build_refresh_seconds=args.build_refresh_seconds,
        )
        report["same_engine"] = same_engine
        st_info = same_engine.get("storage_stats", {})
        print("\n### Same-Engine ClickHouse Benchmark (Detail vs Preaggregated)\n")
        print(
            "| Target Date | Detail Med (ms) | Preagg Med (ms) | Speedup | "
            "Detail Read Rows/Bytes | Preagg Read Rows/Bytes | Preagg Storage Overhead |"
        )
        print("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
        print(
            f"| {same_engine['target_date']} | {same_engine['detail_median_ms']:.3f} | "
            f"{same_engine['preagg_median_ms']:.3f} | {same_engine['speedup']:.3f}x | "
            f"{same_engine['detail_read_rows']} / {same_engine['detail_read_bytes']} B | "
            f"{same_engine['preagg_read_rows']} / {same_engine['preagg_read_bytes']} B | "
            f"{st_info.get('preagg_bytes', 0)} B / {st_info.get('detail_bytes', 0)} B "
            f"({st_info.get('storage_overhead_ratio', 0.0):.4f}x) |"
        )

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    return 0 if all_passed else 1


def benchmark_clickhouse_detail_vs_preagg(
    ch_client,
    database: str,
    table_prefix: str,
    target_date: date,
    iterations: int = 5,
    include_storage_stats: bool = False,
    build_refresh_seconds: float | None = None,
) -> dict[str, Any]:
    """Same-engine ClickHouse comparison: detailed gold_pageviews_daily vs preaggregated daily_traffic_summary."""
    if iterations < 1:
        raise ValueError("iterations must be >= 1")
    prefix = validate_table_prefix(table_prefix)
    d_str = target_date.isoformat()
    detail_sql = f"""
        SELECT
            language,
            sum(total_views) AS total_views,
            sum(desktop_views) AS desktop_views,
            sum(mobile_views) AS mobile_views,
            count() AS page_count
        FROM {database}.{prefix}gold_pageviews_daily
        WHERE event_date = toDate(%(d)s)
        GROUP BY language
        ORDER BY language ASC
    """
    preagg_sql = f"""
        SELECT
            language,
            sum(total_views) AS total_views,
            sum(desktop_views) AS desktop_views,
            sum(mobile_views) AS mobile_views,
            sum(page_count) AS page_count
        FROM {database}.{prefix}daily_traffic_summary
        WHERE event_date = toDate(%(d)s)
        GROUP BY language
        ORDER BY language ASC
    """

    def _run(sql: str) -> tuple[list[float], list[tuple[Any, ...]], int, int]:
        latencies: list[float] = []
        last_rows: list[tuple[Any, ...]] = []
        read_rows_samples: list[int] = []
        read_bytes_samples: list[int] = []
        for _ in range(iterations):
            t0 = time.perf_counter()
            res = ch_client.query(sql, parameters={"d": d_str})
            latencies.append((time.perf_counter() - t0) * 1000.0)
            last_rows = [tuple(r) for r in res.result_rows]
            rr, rb = _extract_query_stats(res)
            read_rows_samples.append(rr)
            read_bytes_samples.append(rb)
        return (
            latencies,
            last_rows,
            int(statistics.median(read_rows_samples)),
            int(statistics.median(read_bytes_samples)),
        )

    detail_ms, detail_rows, detail_read_rows, detail_read_bytes = _run(detail_sql)
    preagg_ms, preagg_rows, preagg_read_rows, preagg_read_bytes = _run(preagg_sql)
    if detail_rows != preagg_rows:
        raise RuntimeError(
            f"Same-engine ClickHouse equivalence FAILED for {d_str}: "
            f"detail={detail_rows} != preagg={preagg_rows}"
        )

    detail_med = statistics.median(detail_ms)
    preagg_med = statistics.median(preagg_ms)
    out: dict[str, Any] = {
        "target_date": d_str,
        "iterations": iterations,
        "rows_match": True,
        "row_count": len(detail_rows),
        "detail_median_ms": round(detail_med, 3),
        "preagg_median_ms": round(preagg_med, 3),
        "detail_mean_ms": round(statistics.mean(detail_ms), 3),
        "preagg_mean_ms": round(statistics.mean(preagg_ms), 3),
        "detail_read_rows": detail_read_rows,
        "detail_read_bytes": detail_read_bytes,
        "preagg_read_rows": preagg_read_rows,
        "preagg_read_bytes": preagg_read_bytes,
        "build_refresh_seconds": build_refresh_seconds,
        "speedup": round(detail_med / max(preagg_med, 1e-6), 3),
    }
    if include_storage_stats:
        out["storage_stats"] = _query_storage_stats(ch_client, database=database, table_prefix=prefix)
    return out


if __name__ == "__main__":
    sys.exit(main())
