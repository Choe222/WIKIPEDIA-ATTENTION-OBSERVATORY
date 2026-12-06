from __future__ import annotations

import argparse
import logging
import re
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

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
    bucket: str, start: datetime, end: datetime, scheme: str = "s3a"
) -> list[str]:
    """Build exact S3 paths for every UTC hour in [start, end] inclusive."""
    paths: list[str] = []
    current = start
    while current <= end:
        filename = f"pageviews-{current.strftime('%Y%m%d-%H')}0000.gz"
        paths.append(
            f"{scheme}://{bucket}/raw/pageviews/"
            f"year={current.strftime('%Y')}/month={current.strftime('%m')}/"
            f"day={current.strftime('%d')}/hour={current.strftime('%H')}/{filename}"
        )
        current += timedelta(hours=1)
    return paths


def filter_existing_paths(spark: SparkSession, paths: list[str]) -> list[str]:
    """Filter out missing hourly S3 paths (e.g., upstream Wikimedia 404s) before read."""
    if not paths:
        return []
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.Path(paths[0]).getFileSystem(hconf)
    existing = [p for p in paths if fs.exists(jvm.org.apache.hadoop.fs.Path(p))]
    missing_count = len(paths) - len(existing)
    if missing_count > 0:
        logger.warning(
            "Skipping %d missing raw hour(s) out of %d requested",
            missing_count,
            len(paths),
        )
    return existing


def create_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg (Hadoop S3A or AWS Glue)."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.files.ignoreMissingFiles", "true")
    )
    if catalog_type == "glue":
        warehouse_path = f"s3://{bucket}/{warehouse_prefix}"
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
        warehouse_path = f"s3a://{bucket}/{warehouse_prefix}"
        builder = (
            builder.config("spark.sql.catalog.lakehouse.type", "hadoop")
            .config("spark.sql.catalog.lakehouse.warehouse", warehouse_path)
            .config(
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


def transform_raw_to_silver(spark: SparkSession, input_paths: list[str]) -> DataFrame:
    """Read raw gzipped pageviews and normalize into the Silver schema."""
    raw_schema = T.StructType(
        [
            T.StructField("domain_code", T.StringType(), nullable=False),
            T.StructField("page_title", T.StringType(), nullable=False),
            T.StructField("count_views", T.LongType(), nullable=False),
            T.StructField("total_response_size", T.LongType(), nullable=True),
        ]
    )

    df = (
        spark.read.option("sep", " ")
        .option("mode", "DROPMALFORMED")
        .schema(raw_schema)
        .csv(input_paths)
    )

    hour_str = F.regexp_extract(
        F.input_file_name(), r"pageviews-(\d{8}-\d{2})0000\.gz", 1
    )

    normalized = (
        df.filter(F.col("domain_code").isin("en", "en.m", "vi", "vi.m"))
        .filter(F.col("count_views").isNotNull() & (F.col("count_views") > 0))
        .withColumn("event_hour", F.to_timestamp(hour_str, "yyyyMMdd-HH"))
        .filter(F.col("event_hour").isNotNull())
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

    return (
        normalized.groupBy("event_hour", "language", "platform", "page_title")
        .agg(F.sum("count_views").alias("view_count"))
        .withColumn("ingested_at", F.current_timestamp())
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


def parse_args() -> argparse.Namespace:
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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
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
    try:
        input_paths = filter_existing_paths(spark, candidate_paths)
        if not input_paths:
            logger.error("No existing raw files found in range %s..%s", args.start, args.end)
            return 1
        logger.info("Processing %d hourly raw file(s) into %s", len(input_paths), args.table)
        ensure_silver_table(spark, args.table, args.partition_layout)
        silver_df = transform_raw_to_silver(spark, input_paths)

        (
            silver_df.sortWithinPartitions("language", "page_title")
            .writeTo(args.table)
            .overwritePartitions()
        )

        row_count = (
            spark.table(args.table)
            .filter(
                (F.col("event_hour") >= F.lit(args.start))
                & (F.col("event_hour") <= F.lit(args.end))
            )
            .count()
        )
        logger.info("DONE wrote %d normalized rows to %s", row_count, args.table)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
