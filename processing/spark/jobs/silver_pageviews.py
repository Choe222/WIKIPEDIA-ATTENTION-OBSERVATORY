from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

try:
    from processing.common.normalization import (
        ALLOWED_DOMAINS,
        EXCLUDED_NAMESPACE_PREFIXES,
        EXCLUDED_NAMESPACE_REGEX,
        INVALID_PERCENT_ESCAPE_REGEX,
    )
except ImportError:  # Standalone single-file EMR Serverless submit fallback
    ALLOWED_DOMAINS = ("en", "en.m", "vi", "vi.m")
    EXCLUDED_NAMESPACE_PREFIXES = (
        "Special:",
        "File:",
        "User:",
        "User_talk:",
        "Talk:",
        "Wikipedia:",
        "Wikipedia_talk:",
        "Help:",
        "Portal:",
        "Template:",
        "Category:",
        "Module:",
        "MediaWiki:",
        "Draft:",
        "Đặc_biệt:",
        "Tập_tin:",
        "Thành_viên:",
        "Thảo_luận:",
        "Thảo_luận_Thành_viên:",
        "Thể_loại:",
        "Bản_mẫu:",
        "Trợ_giúp:",
        "Cổng_thông_tin:",
    )
    EXCLUDED_NAMESPACE_REGEX = (
        "^(?:" + "|".join(re.escape(p) for p in EXCLUDED_NAMESPACE_PREFIXES) + ")"
    )
    INVALID_PERCENT_ESCAPE_REGEX = r"%(?![0-9A-Fa-f]{2})"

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


def build_input_paths(
    bucket: str,
    start: datetime,
    end: datetime,
    scheme: str = "s3a",
    input_root: str | None = None,
) -> list[str]:
    """Build exact URIs for every UTC hour in [start, end] inclusive."""
    base = input_root.rstrip("/") if input_root else f"{scheme}://{bucket}/raw/pageviews"
    paths: list[str] = []
    current = start
    while current <= end:
        filename = f"pageviews-{current.strftime('%Y%m%d-%H')}0000.gz"
        paths.append(
            f"{base}/year={current.strftime('%Y')}/month={current.strftime('%m')}/"
            f"day={current.strftime('%d')}/hour={current.strftime('%H')}/{filename}"
        )
        current += timedelta(hours=1)
    return paths


def partition_existing_paths(
    spark: SparkSession, paths: list[str]
) -> tuple[list[str], list[str]]:
    """Split requested hourly paths into (existing, missing) without silently dropping gaps."""
    if not paths:
        return [], []
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.Path(paths[0]).getFileSystem(hconf)
    existing: list[str] = []
    missing: list[str] = []
    for p in paths:
        if fs.exists(jvm.org.apache.hadoop.fs.Path(p)):
            existing.append(p)
        else:
            missing.append(p)
    if missing:
        logger.warning(
            "Detected %d missing raw hour(s) out of %d requested",
            len(missing),
            len(paths),
        )
    return existing, missing


def filter_existing_paths(spark: SparkSession, paths: list[str]) -> list[str]:
    """Backward-compatible wrapper returning existing paths only."""
    existing, _ = partition_existing_paths(spark, paths)
    return existing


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
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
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


def safe_url_decode_expr(col_name: str = "page_title"):
    """Percent-decode page titles in pure JVM Catalyst without failing on malformed escapes."""
    col = F.col(col_name)
    return F.when(
        col.contains("%") & ~col.rlike(INVALID_PERCENT_ESCAPE_REGEX),
        F.expr(f"url_decode(replace(`{col_name}`, '+', '%2B'))"),
    ).otherwise(col)


def transform_raw_to_silver_with_metrics(
    spark: SparkSession, input_paths: list[str]
) -> tuple[DataFrame, dict[str, Any], DataFrame]:
    """Read raw gzipped pageviews in PERMISSIVE mode, account for corrupt rows, and normalize.

    Returns (silver_df, quality_metrics, cached_staged_df) so the caller can unpersist
    `cached_staged_df` after writing.
    """
    raw_schema = T.StructType(
        [
            T.StructField("domain_code", T.StringType(), nullable=True),
            T.StructField("page_title", T.StringType(), nullable=True),
            T.StructField("count_views", T.LongType(), nullable=True),
            T.StructField("total_response_size", T.LongType(), nullable=True),
            T.StructField("_corrupt_record", T.StringType(), nullable=True),
        ]
    )

    raw_df = (
        spark.read.option("sep", " ")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(raw_schema)
        .csv(input_paths)
    )

    hour_str = F.regexp_extract(
        F.input_file_name(), r"pageviews-(\d{8}-\d{2})0000\.gz", 1
    )

    # A row is malformed if Spark flagged `_corrupt_record`, or any mandatory field is null
    staged = (
        raw_df.withColumn("event_hour", F.to_timestamp(hour_str, "yyyyMMdd-HH"))
        .withColumn(
            "is_corrupt",
            F.col("_corrupt_record").isNotNull()
            | F.col("domain_code").isNull()
            | F.col("page_title").isNull()
            | F.col("count_views").isNull()
            | F.col("event_hour").isNull(),
        )
        .select("event_hour", "domain_code", "page_title", "count_views", "is_corrupt")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    agg_row = staged.agg(
        F.count("*").alias("total_raw_rows"),
        F.coalesce(F.sum(F.when(F.col("is_corrupt"), F.lit(1)).otherwise(F.lit(0))), F.lit(0)).alias(
            "corrupt_rows"
        ),
    ).collect()[0]

    total_raw_rows = int(agg_row.total_raw_rows)
    corrupt_rows = int(agg_row.corrupt_rows)
    corrupt_ratio = (corrupt_rows / total_raw_rows) if total_raw_rows > 0 else 0.0

    normalized = (
        staged.filter(~F.col("is_corrupt"))
        .filter(F.col("domain_code").isin(*ALLOWED_DOMAINS))
        .filter(F.col("count_views") > 0)
        .withColumn("language", F.split(F.col("domain_code"), r"\.").getItem(0))
        .withColumn(
            "platform",
            F.when(F.col("domain_code").endswith(".m"), F.lit("mobile")).otherwise(
                F.lit("desktop")
            ),
        )
        .withColumn("page_title", safe_url_decode_expr("page_title"))
        .filter(F.col("page_title").isNotNull() & (F.length(F.col("page_title")) > 0))
        .filter(F.col("page_title") != "-")
        .filter(~F.col("page_title").rlike(EXCLUDED_NAMESPACE_REGEX))
    )

    silver_df = (
        normalized.groupBy("event_hour", "language", "platform", "page_title")
        .agg(F.sum("count_views").alias("view_count"))
        .withColumn("ingested_at", F.current_timestamp())
    )

    quality = {
        "total_raw_rows": total_raw_rows,
        "corrupt_rows": corrupt_rows,
        "corrupt_ratio": corrupt_ratio,
    }
    return silver_df, quality, staged


def transform_raw_to_silver(spark: SparkSession, input_paths: list[str]) -> DataFrame:
    """Backward-compatible wrapper returning normalized Silver DataFrame."""
    silver_df, _, _ = transform_raw_to_silver_with_metrics(spark, input_paths)
    return silver_df


def write_silver_hours_atomically(
    silver_df: DataFrame, table_name: str, start: datetime, end: datetime
) -> None:
    """Atomically replace only [start, end] hours in the Silver table.

    Unlike `overwritePartitions()`, which replaces entire UTC day partitions and wipes
    the remaining 23 hours on a single-hour rerun, Iceberg's conditional `overwrite(cond)`
    replaces strictly the exact hourly slice (including removing disappeared keys).
    """
    hour_cond = (F.col("event_hour") >= F.lit(start)) & (
        F.col("event_hour") <= F.lit(end)
    )
    (
        silver_df.sortWithinPartitions("language", "page_title")
        .writeTo(table_name)
        .overwrite(hour_cond)
    )


def ensure_silver_table(
    spark: SparkSession, table_name: str, partition_layout: str
) -> None:
    """Create the Iceberg namespace and Silver table if they do not exist."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")

    if partition_layout == "day_lang":
        partition_clause = "PARTITIONED BY (days(event_hour), language)"
    elif partition_layout == "day_only":
        partition_clause = "PARTITIONED BY (days(event_hour))"
    else:
        raise ValueError(f"Unsupported partition layout: {partition_layout}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            event_hour   TIMESTAMP,
            language     STRING,
            platform     STRING,
            page_title   STRING,
            view_count   BIGINT,
            ingested_at  TIMESTAMP
        )
        USING iceberg
        {partition_clause}
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Transform raw Wikimedia pageviews into curated Apache Iceberg Silver table."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--start", required=True, type=parse_utc_hour, help="Start UTC hour (YYYY-MM-DDTHH)")
    parser.add_argument("--end", required=True, type=parse_utc_hour, help="End UTC hour inclusive (YYYY-MM-DDTHH)")
    parser.add_argument(
        "--table",
        default="lakehouse.silver.pageviews_hourly",
        help="Target Iceberg table name",
    )
    parser.add_argument(
        "--partition-layout",
        choices=["day_lang", "day_only"],
        default="day_lang",
        help="Iceberg partitioning strategy for storage layout experiments",
    )
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "glue"],
        default="hadoop",
        help="Iceberg catalog backend (hadoop for local/single-node, glue for distributed EMR)",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default="iceberg-warehouse",
        help="S3 prefix for the Iceberg warehouse root",
    )
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        help="Allow writing Silver when some requested raw hourly files are missing",
    )
    parser.add_argument(
        "--max-corrupt-ratio",
        type=float,
        default=0.001,
        help="Fail job if malformed raw row ratio exceeds this threshold (default: 0.001)",
    )
    parser.add_argument(
        "--manifest-out",
        default="",
        help="Optional local JSON path for Silver coverage & quality summary",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
        return 2
    if args.max_corrupt_ratio < 0.0 or args.max_corrupt_ratio > 1.0:
        logger.error("--max-corrupt-ratio must be in [0.0, 1.0]")
        return 2

    scheme = "s3" if args.catalog_type == "glue" else "s3a"
    candidate_paths = build_input_paths(args.bucket, args.start, args.end, scheme=scheme)

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-silver-pageviews",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    staged_df = None
    try:
        input_paths, missing_paths = partition_existing_paths(spark, candidate_paths)
        if not input_paths:
            logger.error("No existing raw files found in range %s..%s", args.start, args.end)
            return 1
        if missing_paths and not args.allow_partial:
            logger.error(
                "INCOMPLETE COVERAGE: %d/%d raw hour(s) missing (first missing: %s). "
                "Aborting without modifying %s (pass --allow-partial to override).",
                len(missing_paths),
                len(candidate_paths),
                missing_paths[0],
                args.table,
            )
            return 3

        logger.info("Processing %d/%d hourly raw file(s) into %s", len(input_paths), len(candidate_paths), args.table)
        ensure_silver_table(spark, args.table, args.partition_layout)
        silver_df, quality, staged_df = transform_raw_to_silver_with_metrics(spark, input_paths)

        logger.info(
            "RAW QUALITY total_raw_rows=%d corrupt_rows=%d corrupt_ratio=%.6f threshold=%.6f",
            quality["total_raw_rows"],
            quality["corrupt_rows"],
            quality["corrupt_ratio"],
            args.max_corrupt_ratio,
        )
        if quality["corrupt_ratio"] > args.max_corrupt_ratio:
            logger.error(
                "QUALITY GATE FAILED: corrupt_ratio=%.6f exceeds --max-corrupt-ratio=%.6f. "
                "Aborting without modifying %s.",
                quality["corrupt_ratio"],
                args.max_corrupt_ratio,
                args.table,
            )
            return 4

        write_silver_hours_atomically(silver_df, args.table, args.start, args.end)

        row_count = (
            spark.table(args.table)
            .filter(
                (F.col("event_hour") >= F.lit(args.start))
                & (F.col("event_hour") <= F.lit(args.end))
            )
            .count()
        )
        summary = {
            "table": args.table,
            "start_hour": args.start.strftime("%Y-%m-%dT%H:00:00Z"),
            "end_hour": args.end.strftime("%Y-%m-%dT%H:00:00Z"),
            "requested_hours": len(candidate_paths),
            "existing_hours": len(input_paths),
            "missing_hours": len(missing_paths),
            "coverage_status": "complete" if not missing_paths else "partial",
            "written_rows": row_count,
            **quality,
        }
        if args.manifest_out:
            out_path = Path(args.manifest_out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
        logger.info("DONE wrote %d normalized rows to %s (%s)", row_count, args.table, summary["coverage_status"])
    finally:
        if staged_df is not None:
            staged_df.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
