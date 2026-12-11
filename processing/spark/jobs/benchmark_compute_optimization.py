from __future__ import annotations

import argparse
import csv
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def parse_utc_date(value: str) -> date:
    """Parse YYYY-MM-DD into a date object."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date format '{value}'. Expected YYYY-MM-DD."
        ) from exc


def parse_partitions_csv(value: str) -> list[int]:
    """Parse comma-separated positive shuffle partition counts."""
    parts: list[int] = []
    for raw in value.split(","):
        text = raw.strip()
        if not text:
            continue
        num = int(text)
        if num < 1:
            raise argparse.ArgumentTypeError(f"Partition count must be >= 1, got {num}")
        if num not in parts:
            parts.append(num)
    if not parts:
        raise argparse.ArgumentTypeError("At least one partition count is required")
    return parts


def create_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    warehouse_uri: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg (Hadoop S3A/local or AWS Glue)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.cache-enabled", "false")
    )
    if catalog_type == "glue":
        warehouse_path = warehouse_uri or f"s3://{bucket}/{warehouse_prefix}"
        builder = (
            builder.config(
                "spark.sql.catalog.lakehouse.catalog-impl",
                "org.apache.iceberg.aws.glue.GlueCatalog",
            )
            .config(
                "spark.sql.catalog.lakehouse.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO",
            )
            .config("spark.sql.catalog.lakehouse.warehouse", warehouse_path)
            .config("spark.sql.catalog.lakehouse.client.region", region)
        )
    else:
        warehouse_path = warehouse_uri or f"s3a://{bucket}/{warehouse_prefix}"
        builder = builder.config("spark.sql.catalog.lakehouse.type", "hadoop").config(
            "spark.sql.catalog.lakehouse.warehouse", warehouse_path
        )
        if warehouse_path.startswith("s3a://"):
            builder = (
                builder.config(
                    "spark.hadoop.fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
                )
                .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
                .config("spark.hadoop.fs.s3a.endpoint.region", region)
                .config("spark.hadoop.fs.s3a.fast.upload", "true")
            )
    return builder.getOrCreate()


def build_benchmark_sql(table_name: str, start_ts: str, end_ts: str) -> str:
    """Build deterministic multi-shuffle analytics query (daily ranking + language share)."""
    return f"""
    WITH page_daily AS (
        SELECT
            DATE(event_hour) AS event_date,
            language,
            page_title,
            SUM(view_count) AS page_views
        FROM {table_name}
        WHERE event_hour >= TIMESTAMP '{start_ts}'
          AND event_hour < TIMESTAMP '{end_ts}'
        GROUP BY DATE(event_hour), language, page_title
    ),
    lang_daily AS (
        SELECT
            event_date,
            language,
            SUM(page_views) AS lang_total_views
        FROM page_daily
        GROUP BY event_date, language
    ),
    ranked AS (
        SELECT
            p.event_date,
            p.language,
            p.page_title,
            p.page_views,
            l.lang_total_views,
            ROUND(CAST(p.page_views AS DOUBLE) / GREATEST(CAST(l.lang_total_views AS DOUBLE), 1.0), 8) AS view_share,
            ROW_NUMBER() OVER (
                PARTITION BY p.event_date, p.language
                ORDER BY p.page_views DESC, p.page_title ASC
            ) AS daily_rank
        FROM page_daily p
        JOIN lang_daily l
          ON p.event_date = l.event_date
         AND p.language = l.language
    )
    SELECT
        CAST(event_date AS STRING) AS event_date,
        language,
        daily_rank,
        page_title,
        page_views,
        lang_total_views,
        view_share
    FROM ranked
    WHERE daily_rank <= 50
    ORDER BY event_date ASC, language ASC, daily_rank ASC, page_title ASC
    """


def canonical_rows_digest(rows: list[Any]) -> str:
    """Compute canonical SHA-256 hex digest over sorted analytical result rows."""
    h = hashlib.sha256()
    for row in rows:
        vals = [str(row[i]) for i in range(len(row))]
        h.update(("|".join(vals) + "\n").encode("utf-8"))
    return h.hexdigest()


def run_optimization_matrix(
    spark: SparkSession,
    *,
    table_name: str,
    start_ts: str,
    end_ts: str,
    partitions: list[int],
    runs: int,
) -> dict[str, Any]:
    """Benchmark AQE (O06) and shuffle partition count (O02) with physical plans (O01)."""
    sql = build_benchmark_sql(table_name, start_ts, end_ts)
    configs: list[tuple[bool, int]] = []
    for aqe in (False, True):
        for p in partitions:
            configs.append((aqe, int(p)))

    results: list[dict[str, Any]] = []
    baseline_digest: str | None = None
    baseline_rows: int | None = None
    all_checksums_match = True

    for aqe, p_count in configs:
        spark.conf.set("spark.sql.adaptive.enabled", "true" if aqe else "false")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true" if aqe else "false")
        spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true" if aqe else "false")
        spark.conf.set("spark.sql.shuffle.partitions", str(p_count))

        explain_rows = spark.sql(f"EXPLAIN FORMATTED {sql}").collect()
        explain_text = "\n".join(str(r[0]) for r in explain_rows)
        has_exchange = "Exchange" in explain_text
        has_adaptive_plan = "AdaptiveSparkPlan" in explain_text
        has_aqe_shuffle = "AQEShuffleRead" in explain_text

        # Warmup once before timed repetitions
        warmup_rows = spark.sql(sql).collect()
        digest = canonical_rows_digest(warmup_rows)
        row_count = len(warmup_rows)
        if baseline_digest is None:
            baseline_digest = digest
            baseline_rows = row_count
        elif digest != baseline_digest or row_count != baseline_rows:
            all_checksums_match = False

        samples_ms: list[float] = []
        for _ in range(runs):
            t0 = time.perf_counter()
            spark.sql(sql).collect()
            samples_ms.append(round((time.perf_counter() - t0) * 1000.0, 3))

        med_ms = round(statistics.median(samples_ms), 3)
        stdev_ms = round(statistics.pstdev(samples_ms), 3) if len(samples_ms) > 1 else 0.0
        results.append(
            {
                "config_id": f"aqe_{'on' if aqe else 'off'}_p{p_count}",
                "aqe_enabled": aqe,
                "shuffle_partitions": p_count,
                "runs": runs,
                "samples_ms": samples_ms,
                "median_ms": med_ms,
                "min_ms": min(samples_ms),
                "max_ms": max(samples_ms),
                "stdev_ms": stdev_ms,
                "row_count": row_count,
                "result_sha256": digest,
                "matches_baseline": digest == baseline_digest and row_count == baseline_rows,
                "plan_has_exchange": has_exchange,
                "plan_has_adaptive": has_adaptive_plan,
                "plan_has_aqe_shuffle": has_aqe_shuffle,
                "explain_snippet": explain_text[:3000],
            }
        )

    best = min(results, key=lambda r: r["median_ms"]) if results else None
    worst = max(results, key=lambda r: r["median_ms"]) if results else None
    max_speedup = (
        round(float(worst["median_ms"]) / max(float(best["median_ms"]), 0.001), 3)
        if best and worst
        else 1.0
    )

    return {
        "table": table_name,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "runs": runs,
        "partitions_tested": partitions,
        "all_checksums_match": all_checksums_match,
        "baseline_sha256": baseline_digest,
        "baseline_row_count": baseline_rows,
        "fastest_config": best["config_id"] if best else None,
        "slowest_config": worst["config_id"] if worst else None,
        "max_speedup": max_speedup,
        "configs": results,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Spark compute optimizations (O01 EXPLAIN, O02 shuffle partitions, O06 AQE)."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "glue"],
        default="hadoop",
        help="Iceberg catalog backend",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default="iceberg-warehouse",
        help="S3 prefix for Iceberg warehouse root",
    )
    parser.add_argument(
        "--warehouse-uri",
        default="",
        help="Optional explicit Iceberg warehouse URI override",
    )
    parser.add_argument(
        "--table",
        default="lakehouse.silver.pageviews_hourly",
        help="Silver Iceberg table name to benchmark",
    )
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument("--runs", type=int, default=3, help="Timed repetitions per configuration")
    parser.add_argument(
        "--partitions",
        type=parse_partitions_csv,
        default=[16, 64, 200],
        help="Comma-separated shuffle partition counts (default: 16,64,200)",
    )
    parser.add_argument("--out-json", default="", help="Optional output JSON path")
    parser.add_argument("--out-csv", default="", help="Optional output CSV path")
    return parser.parse_args(argv)


def write_outputs(payload: dict[str, Any], out_json: str, out_csv: str) -> None:
    if out_json:
        p_json = Path(out_json)
        p_json.parent.mkdir(parents=True, exist_ok=True)
        p_json.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    if out_csv:
        p_csv = Path(out_csv)
        p_csv.parent.mkdir(parents=True, exist_ok=True)
        fieldnames = [
            "config_id",
            "aqe_enabled",
            "shuffle_partitions",
            "runs",
            "median_ms",
            "min_ms",
            "max_ms",
            "stdev_ms",
            "row_count",
            "matches_baseline",
            "plan_has_exchange",
            "plan_has_adaptive",
            "result_sha256",
        ]
        with p_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for row in payload["configs"]:
                writer.writerow({k: row[k] for k in fieldnames})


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
        app_name="wiki-obs-bench-compute-optimization",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
        warehouse_uri=args.warehouse_uri or None,
    )
    try:
        payload = run_optimization_matrix(
            spark,
            table_name=args.table,
            start_ts=start_ts,
            end_ts=end_ts,
            partitions=args.partitions,
            runs=args.runs,
        )
    finally:
        spark.stop()

    write_outputs(payload, args.out_json, args.out_csv)

    print(f"\n### Compute Optimization Benchmark ({args.start_date}..{args.end_date}, runs={args.runs}, checksums_match={payload['all_checksums_match']})\n")
    print("| Config | AQE | Shuffle Partitions | Median (ms) | Stdev (ms) | Rows | SHA-256 Match |")
    print("| :--- | :--- | ---: | ---: | ---: | ---: | :--- |")
    for row in payload["configs"]:
        print(
            f"| `{row['config_id']}` | {row['aqe_enabled']} | {row['shuffle_partitions']} | "
            f"{row['median_ms']:.2f} | {row['stdev_ms']:.2f} | {row['row_count']} | {row['matches_baseline']} |"
        )
    return 0 if payload["all_checksums_match"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
