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


def build_input_paths(bucket: str, start: datetime, end: datetime) -> list[str]:
    """Build exact S3A paths for every UTC hour in [start, end] inclusive."""
    paths: list[str] = []
    current = start
    while current <= end:
        filename = f"pageviews-{current.strftime('%Y%m%d-%H')}0000.gz"
        paths.append(
            f"s3a://{bucket}/raw/pageviews/"
            f"year={current.strftime('%Y')}/month={current.strftime('%m')}/"
            f"day={current.strftime('%d')}/hour={current.strftime('%H')}/{filename}"
        )
        current += timedelta(hours=1)
    return paths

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
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.end < args.start:
        logger.error("--end must be greater than or equal to --start")
        return 2

    input_paths = build_input_paths(args.bucket, args.start, args.end)
    logger.info("Processing %d hourly raw file(s) into %s", len(input_paths), args.table)

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-silver-pageviews",
    )
    try:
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
