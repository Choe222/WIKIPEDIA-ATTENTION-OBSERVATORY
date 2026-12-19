from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
import hashlib
import json
import logging
from pathlib import Path
import statistics
import sys
import time
from typing import Any

from pyspark.sql import SparkSession

from processing.common.spark_utils import create_iceberg_spark_session as create_spark_session
from processing.common.time_utils import parse_utc_date

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def canonical_rows_hash(rows: list[Any]) -> str:
    """Compute canonical SHA-256 hash of collected Spark rows outside the timer."""
    norm = [tuple(r) if not isinstance(r, (list, tuple)) else tuple(r) for r in rows]
    payload = json.dumps(norm, default=str, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def extract_executed_scan_metrics(df: Any) -> dict[str, Any]:
    """Extract post-execution Spark plan metrics (files read, scan bytes, output rows, times)."""
    metrics_out: dict[str, int] = {}
    plan_nodes: list[str] = []
    try:
        jexec = df._jdf.queryExecution()
        root = jexec.executedPlan()
        stack = [root]
        seen: set[int] = set()
        while stack:
            node = stack.pop()
            node_id = hash(node.toString())
            if node_id in seen:
                continue
            seen.add(node_id)
            plan_nodes.append(str(node.nodeName()))
            try:
                m_map = node.metrics()
                it = m_map.iterator()
                while it.hasNext():
                    kv = it.next()
                    m_name = str(kv._1())
                    m_val = int(kv._2().value())
                    if any(k in m_name.lower() for k in ("file", "byte", "row", "time", "partition")):
                        metrics_out[m_name] = metrics_out.get(m_name, 0) + m_val
            except Exception:
                pass
            try:
                children = node.children()
                for i in range(children.size()):
                    stack.append(children.apply(i))
            except Exception:
                pass
    except Exception:
        pass
    return {"plan_operators": plan_nodes[:25], "metrics": metrics_out}


def time_query_samples_ms(
    spark: SparkSession, sql: str, runs: int
) -> tuple[list[float], float]:
    """Warm up once, run SQL `runs` times, and return (samples_ms, median_ms)."""
    spark.sql(sql).collect()
    samples: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return samples, statistics.median(samples)


def _latest_snapshot_id(spark: SparkSession, table_name: str) -> str | None:
    try:
        rows = spark.sql(
            f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
        return str(rows[0].snapshot_id) if rows else None
    except Exception:
        return None


def run_abba_suite(
    spark: SparkSession,
    *,
    day_only_table: str,
    day_lang_table: str,
    start_date: date,
    end_date: date,
    abba_pairs: int,
) -> dict[str, Any]:
    """Run controlled AB/BA pairs across EN/VI/All and narrow/full windows with SHA-256 parity."""
    mid_date = start_date + timedelta(days=1) if (end_date - start_date).days >= 1 else start_date
    windows = [
        ("narrow_1d", f"{mid_date.isoformat()} 00:00:00", f"{(mid_date + timedelta(days=1)).isoformat()} 00:00:00"),
        ("full_window", f"{start_date.isoformat()} 00:00:00", f"{(end_date + timedelta(days=1)).isoformat()} 00:00:00"),
    ]
    specs: list[tuple[str, str, str, str]] = []
    for win_lbl, s_ts, e_ts in windows:
        for lang_lbl, lang_clause in (("vi", "AND language = 'vi'"), ("en", "AND language = 'en'")):
            specs.append(
                (
                    f"{win_lbl}_{lang_lbl}_topk",
                    win_lbl,
                    lang_lbl,
                    f"""
                    SELECT page_title, SUM(view_count) AS views
                    FROM {{table}}
                    WHERE event_hour >= TIMESTAMP '{s_ts}'
                      AND event_hour < TIMESTAMP '{e_ts}'
                      {lang_clause}
                    GROUP BY page_title
                    ORDER BY views DESC, page_title ASC
                    LIMIT 20
                    """,
                )
            )
        specs.append(
            (
                f"{win_lbl}_all_topk",
                win_lbl,
                "all",
                f"""
                SELECT language, page_title, SUM(view_count) AS views
                FROM {{table}}
                WHERE event_hour >= TIMESTAMP '{s_ts}'
                  AND event_hour < TIMESTAMP '{e_ts}'
                GROUP BY language, page_title
                ORDER BY views DESC, language ASC, page_title ASC
                LIMIT 20
                """,
            )
        )
        specs.append(
            (
                f"{win_lbl}_all_totals",
                win_lbl,
                "all",
                f"""
                SELECT language, SUM(view_count) AS total_views, COUNT(*) AS rows
                FROM {{table}}
                WHERE event_hour >= TIMESTAMP '{s_ts}'
                  AND event_hour < TIMESTAMP '{e_ts}'
                GROUP BY language
                ORDER BY language ASC
                """,
            )
        )

    tables = {"day_only": day_only_table, "day_lang": day_lang_table}
    snapshots_before = {lbl: _latest_snapshot_id(spark, tbl) for lbl, tbl in tables.items()}
    results_by_query: list[dict[str, Any]] = []
    all_parity_ok = True

    for qid, win_lbl, scope_lbl, sql_tmpl in specs:
        # 1 unmeasured warm-up per layout
        expected_hash: str | None = None
        for layout_lbl in ("day_only", "day_lang"):
            w_rows = spark.sql(sql_tmpl.format(table=tables[layout_lbl])).collect()
            w_hash = canonical_rows_hash(w_rows)
            if expected_hash is None:
                expected_hash = w_hash
            elif w_hash != expected_hash:
                all_parity_ok = False

        pair_records: list[dict[str, Any]] = []
        latencies: dict[str, list[float]] = {"day_only": [], "day_lang": []}
        last_metrics: dict[str, dict[str, Any]] = {}
        parity_ok = True

        for p_idx in range(1, abba_pairs + 1):
            order = ("day_only", "day_lang") if p_idx % 2 == 1 else ("day_lang", "day_only")
            pair_rec: dict[str, Any] = {"pair_index": p_idx, "order": "->".join(order)}
            for layout_lbl in order:
                sql = sql_tmpl.format(table=tables[layout_lbl])
                t0 = time.monotonic()
                df = spark.sql(sql)
                rows = df.collect()
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                r_hash = canonical_rows_hash(rows)
                if r_hash != expected_hash:
                    parity_ok = False
                    all_parity_ok = False
                scan_info = extract_executed_scan_metrics(df)
                last_metrics[layout_lbl] = scan_info
                latencies[layout_lbl].append(round(elapsed_ms, 3))
                pair_rec[f"{layout_lbl}_ms"] = round(elapsed_ms, 3)
                pair_rec[f"{layout_lbl}_hash"] = r_hash[:16]
                pair_rec[f"{layout_lbl}_scan_metrics"] = scan_info
            pair_rec["diff_lang_minus_only_ms"] = round(pair_rec["day_lang_ms"] - pair_rec["day_only_ms"], 3)
            pair_records.append(pair_rec)

        med_only = round(statistics.median(latencies["day_only"]), 3)
        med_lang = round(statistics.median(latencies["day_lang"]), 3)
        results_by_query.append(
            {
                "query_id": qid,
                "window": win_lbl,
                "scope": scope_lbl,
                "expected_hash": expected_hash,
                "parity_ok": parity_ok,
                "day_only_samples_ms": latencies["day_only"],
                "day_lang_samples_ms": latencies["day_lang"],
                "day_only_median_ms": med_only,
                "day_lang_median_ms": med_lang,
                "median_diff_lang_minus_only_ms": round(med_lang - med_only, 3),
                "median_ratio_only_over_lang": round(med_only / max(med_lang, 0.001), 4),
                "last_executed_metrics": last_metrics,
                "pairs": pair_records,
            }
        )

    snapshots_after = {lbl: _latest_snapshot_id(spark, tbl) for lbl, tbl in tables.items()}
    snapshots_immutable = snapshots_before == snapshots_after and all(snapshots_before.values())
    return {
        "abba_pairs": abba_pairs,
        "all_parity_ok": all_parity_ok,
        "snapshots_before": snapshots_before,
        "snapshots_after": snapshots_after,
        "snapshots_immutable": snapshots_immutable,
        "metrics_note": "Scan metrics come from Spark executedPlan SQL metrics (network NIC bytes not measured = N/A).",
        "queries": results_by_query,
    }


def time_query_median_ms(spark: SparkSession, sql: str, runs: int) -> float:
    """Warm up once, run SQL `runs` times, and return median latency in ms."""
    _, median_ms = time_query_samples_ms(spark, sql, runs)
    return median_ms


def _partition_has_language(spark: SparkSession, files_table: str) -> bool:
    """Inspect `{table}.files` schema to determine whether partition struct contains `language`."""
    schema = spark.table(files_table).schema
    for field in schema.fields:
        if field.name == "partition" and hasattr(field.dataType, "fields"):
            return any(sub.name == "language" for sub in field.dataType.fields)
    return False


def benchmark_layout(
    spark: SparkSession,
    label: str,
    table_name: str,
    start_ts: str,
    end_ts: str,
    runs: int,
    write_seconds: float | None = None,
) -> dict[str, Any]:
    """Measure file metadata stats, partition-pruned scan volume, and query latencies for one Iceberg table."""
    files_tbl = f"{table_name}.files"
    file_stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS file_count,
            COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes
        FROM {files_tbl}
        """
    ).collect()[0]
    total_files = int(file_stats.file_count)
    total_bytes = int(file_stats.total_bytes)

    if _partition_has_language(spark, files_tbl):
        vi_stats = spark.sql(
            f"""
            SELECT
                COUNT(*) AS file_count,
                COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes
            FROM {files_tbl}
            WHERE partition.language = 'vi'
            """
        ).collect()[0]
        vi_pruned_files = int(vi_stats.file_count)
        vi_pruned_bytes = int(vi_stats.total_bytes)
    else:
        vi_pruned_files = total_files
        vi_pruned_bytes = total_bytes

    pruned_bytes_saved_pct = (
        (1.0 - (float(vi_pruned_bytes) / float(total_bytes))) * 100.0
        if total_bytes > 0
        else 0.0
    )

    q1_vi_pruned_sql = f"""
        SELECT page_title, SUM(view_count) AS views
        FROM {table_name}
        WHERE language = 'vi'
          AND event_hour >= TIMESTAMP '{start_ts}'
          AND event_hour < TIMESTAMP '{end_ts}'
        GROUP BY page_title
        ORDER BY views DESC
        LIMIT 20
    """
    q2_full_scan_sql = f"""
        SELECT language, SUM(view_count) AS total_views, COUNT(*) AS rows
        FROM {table_name}
        WHERE event_hour >= TIMESTAMP '{start_ts}'
          AND event_hour < TIMESTAMP '{end_ts}'
        GROUP BY language
    """

    q1_samples, q1_ms = time_query_samples_ms(spark, q1_vi_pruned_sql, runs)
    q2_samples, q2_ms = time_query_samples_ms(spark, q2_full_scan_sql, runs)

    return {
        "label": label,
        "table": table_name,
        "file_count": total_files,
        "total_bytes": total_bytes,
        "total_mib": float(total_bytes) / (1024.0 * 1024.0),
        "vi_pruned_files": vi_pruned_files,
        "vi_pruned_bytes": vi_pruned_bytes,
        "vi_pruned_mib": float(vi_pruned_bytes) / (1024.0 * 1024.0),
        "pruned_bytes_saved_pct": round(pruned_bytes_saved_pct, 2),
        "q1_vi_ms": round(q1_ms, 3),
        "q1_vi_samples_ms": [round(x, 3) for x in q1_samples],
        "q2_full_ms": round(q2_ms, 3),
        "q2_full_samples_ms": [round(x, 3) for x in q2_samples],
        "write_seconds": write_seconds,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Iceberg Silver storage layouts (day_lang vs day_only)."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="sg-sin-1", help="Object storage region")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop"],
        default="hadoop",
        help="Hadoop Iceberg catalog",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default="iceberg-warehouse",
        help="S3 prefix for Iceberg warehouse root",
    )
    parser.add_argument(
        "--day-lang-table",
        default="lakehouse.silver.pageviews_hourly",
        help="Iceberg table partitioned by (days(event_hour), language)",
    )
    parser.add_argument(
        "--day-only-table",
        default="lakehouse.silver.pageviews_hourly_day_only",
        help="Iceberg table partitioned by (days(event_hour))",
    )
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument("--runs", type=int, default=3, help="Number of timed repetitions per query")
    parser.add_argument(
        "--abba-pairs",
        type=int,
        default=0,
        help="When >0, also run controlled AB/BA pairs across EN/VI/All and narrow/full windows with SHA-256 parity",
    )
    parser.add_argument(
        "--write-seconds-day-lang",
        type=float,
        default=None,
        help="Optional measured write duration (seconds) for day_lang layout",
    )
    parser.add_argument(
        "--write-seconds-day-only",
        type=float,
        default=None,
        help="Optional measured write duration (seconds) for day_only layout",
    )
    parser.add_argument(
        "--output-json",
        default="",
        help="Optional output JSON path for E02 benchmark evidence",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2
    if args.runs < 1:
        logger.error("--runs must be >= 1")
        return 2

    start_ts = f"{args.start_date.isoformat()} 00:00:00"
    end_ts = f"{(args.end_date + timedelta(days=1)).isoformat()} 00:00:00"

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-bench-storage-layout",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    try:
        day_lang = benchmark_layout(
            spark,
            "day_lang",
            args.day_lang_table,
            start_ts,
            end_ts,
            args.runs,
            write_seconds=args.write_seconds_day_lang,
        )
        day_only = benchmark_layout(
            spark,
            "day_only",
            args.day_only_table,
            start_ts,
            end_ts,
            args.runs,
            write_seconds=args.write_seconds_day_only,
        )
        abba_res = (
            run_abba_suite(
                spark,
                day_only_table=args.day_only_table,
                day_lang_table=args.day_lang_table,
                start_date=args.start_date,
                end_date=args.end_date,
                abba_pairs=args.abba_pairs,
            )
            if args.abba_pairs > 0
            else None
        )
    finally:
        spark.stop()

    q1_speedup = float(day_only["q1_vi_ms"]) / max(float(day_lang["q1_vi_ms"]), 0.01)

    print(f"\n### Storage Layout Read Benchmark ({args.start_date}..{args.end_date}, runs={args.runs}, catalog={args.catalog_type})\n")
    print("| Layout | Table | Files | Size (MiB) | Q1 `vi` Files / MiB | Pruned Saved | Q1 `vi`-Pruned (ms) | Q2 Full Scan (ms) |")
    print("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in (day_lang, day_only):
        print(
            f"| {r['label']} | `{r['table']}` | {r['file_count']} | {r['total_mib']:.2f} | "
            f"{r['vi_pruned_files']} / {r['vi_pruned_mib']:.2f} | {r['pruned_bytes_saved_pct']:.1f}% | "
            f"{r['q1_vi_ms']:.1f} | {r['q2_full_ms']:.1f} |"
        )
    print(f"\nQ1 (`language = 'vi'` partition pruning) speedup (`day_lang` vs `day_only`): **{q1_speedup:.2f}x**")

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "start_date": args.start_date.isoformat(),
            "end_date": args.end_date.isoformat(),
            "runs": args.runs,
            "catalog_type": args.catalog_type,
            "q1_vi_speedup": round(q1_speedup, 3),
            "layouts": [day_lang, day_only],
        }
        if abba_res is not None:
            payload["abba_suite"] = abba_res
        out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
