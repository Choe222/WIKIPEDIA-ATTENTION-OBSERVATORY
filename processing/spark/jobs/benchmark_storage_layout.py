from __future__ import annotations

import argparse
import logging
import statistics
import sys
import time
from datetime import date, datetime, timedelta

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


def create_spark_session(bucket: str, region: str, app_name: str) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg on S3A."""
    warehouse_path = f"s3a://{bucket}/iceberg-warehouse"
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse_path)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .getOrCreate()
    )


def time_query_median_ms(spark: SparkSession, sql: str, runs: int) -> float:
    """Warm up once, run SQL `runs` times, and return median latency in ms."""
    spark.sql(sql).collect()
    samples: list[float] = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(sql).collect()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(samples)


def benchmark_layout(
    spark: SparkSession,
    label: str,
    table_name: str,
    start_ts: str,
    end_ts: str,
    runs: int,
) -> dict[str, object]:
    """Measure file metadata stats and pruned/full-scan query latencies for one Iceberg table."""
    file_stats = spark.sql(
        f"""
        SELECT
            COUNT(*) AS file_count,
            COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes
        FROM {table_name}.files
        """
    ).collect()[0]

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

    q1_ms = time_query_median_ms(spark, q1_vi_pruned_sql, runs)
    q2_ms = time_query_median_ms(spark, q2_full_scan_sql, runs)

    return {
        "label": label,
        "table": table_name,
        "file_count": int(file_stats.file_count),
        "total_mib": float(file_stats.total_bytes) / (1024.0 * 1024.0),
        "q1_vi_ms": q1_ms,
        "q2_full_ms": q2_ms,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark Iceberg Silver storage layouts (day_lang vs day_only)."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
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
    )
    try:
        day_lang = benchmark_layout(
            spark, "day_lang", args.day_lang_table, start_ts, end_ts, args.runs
        )
        day_only = benchmark_layout(
            spark, "day_only", args.day_only_table, start_ts, end_ts, args.runs
        )
    finally:
        spark.stop()

    q1_speedup = float(day_only["q1_vi_ms"]) / max(float(day_lang["q1_vi_ms"]), 0.01)

    print(f"\n### Storage Layout Read Benchmark ({args.start_date}..{args.end_date}, runs={args.runs})\n")
    print("| Layout | Table | Files | Size (MiB) | Q1 `vi`-Pruned (ms) | Q2 Full Scan (ms) |")
    print("| :--- | :--- | ---: | ---: | ---: | ---: |")
    for r in (day_lang, day_only):
        print(
            f"| {r['label']} | `{r['table']}` | {r['file_count']} | {r['total_mib']:.2f} | "
            f"{r['q1_vi_ms']:.1f} | {r['q2_full_ms']:.1f} |"
        )
    print(f"\nQ1 (`language = 'vi'` partition pruning) speedup (`day_lang` vs `day_only`): **{q1_speedup:.2f}x**")
    return 0


if __name__ == "__main__":
    sys.exit(main())
