from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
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
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "glue"],
        default="hadoop",
        help="Iceberg catalog backend (hadoop for local/S3A, glue for EMR Serverless)",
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
        out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
