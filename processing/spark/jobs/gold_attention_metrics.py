from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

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
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

def build_daily_aggregates(
    silver_df: DataFrame, start_date: date, end_date: date
) -> DataFrame:
    """Aggregate normalized hourly Silver pageviews into daily Gold metrics."""
    daily_base = (
        silver_df.withColumn("event_date", F.to_date("event_hour"))
        .filter(
            (F.col("event_date") >= F.lit(start_date))
            & (F.col("event_date") <= F.lit(end_date))
        )
        .groupBy("event_date", "language", "page_title")
        .agg(
            F.sum("view_count").alias("total_views"),
            F.sum(
                F.when(F.col("platform") == "desktop", F.col("view_count")).otherwise(0)
            ).alias("desktop_views"),
            F.sum(
                F.when(F.col("platform") == "mobile", F.col("view_count")).otherwise(0)
            ).alias("mobile_views"),
            F.countDistinct("event_hour").alias("active_hours"),
            F.max("view_count").alias("peak_hourly_views"),
        )
    )

    rank_window = Window.partitionBy("event_date", "language").orderBy(
        F.col("total_views").desc(), F.col("page_title").asc()
    )

    return daily_base.withColumn(
        "daily_rank", F.dense_rank().over(rank_window)
    ).withColumn("computed_at", F.current_timestamp())

def build_attention_bursts(
    silver_df: DataFrame,
    start_date: date,
    end_date: date,
    lookback_hours: int,
    min_views: int,
    z_threshold: float,
    ratio_threshold: float,
) -> DataFrame:
    """Detect hourly attention bursts and classify them into short_lived, sustained, or recurring."""
    hourly = (
        silver_df.groupBy("event_hour", "language", "page_title")
        .agg(F.sum("view_count").alias("hourly_views"))
        .withColumn("event_epoch", F.unix_timestamp("event_hour"))
    )

    lookback_seconds = lookback_hours * 3600
    baseline_window = (
        Window.partitionBy("language", "page_title")
        .orderBy("event_epoch")
        .rangeBetween(-lookback_seconds, -3600)
    )

    scored = (
        hourly.withColumn("baseline_mean", F.avg("hourly_views").over(baseline_window))
        .withColumn(
            "baseline_std", F.stddev_pop("hourly_views").over(baseline_window)
        )
        .withColumn("baseline_hours", F.count("hourly_views").over(baseline_window))
        .withColumn("event_date", F.to_date("event_hour"))
        .filter(
            (F.col("event_date") >= F.lit(start_date))
            & (F.col("event_date") <= F.lit(end_date))
        )
        .withColumn("baseline_mean", F.coalesce(F.col("baseline_mean"), F.lit(0.0)))
        .withColumn("baseline_std", F.coalesce(F.col("baseline_std"), F.lit(0.0)))
        .withColumn(
            "z_score",
            (F.col("hourly_views") - F.col("baseline_mean"))
            / F.greatest(F.col("baseline_std"), F.lit(10.0)),
        )
        .withColumn(
            "growth_ratio",
            (F.col("hourly_views") + F.lit(1.0))
            / (F.col("baseline_mean") + F.lit(1.0)),
        )
        .withColumn(
            "is_burst",
            (F.col("hourly_views") >= F.lit(min_views))
            & (F.col("z_score") >= F.lit(z_threshold))
            & (F.col("growth_ratio") >= F.lit(ratio_threshold)),
        )
    )

    bursts = scored.filter(F.col("is_burst"))

    page_time_window = Window.partitionBy("language", "page_title").orderBy(
        "event_epoch"
    )
    bursts_with_episodes = (
        bursts.withColumn(
            "prev_epoch", F.lag("event_epoch").over(page_time_window)
        )
        .withColumn(
            "is_new_episode",
            F.when(
                F.col("prev_epoch").isNull()
                | ((F.col("event_epoch") - F.col("prev_epoch")) > F.lit(7200)),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn(
            "episode_id", F.sum("is_new_episode").over(page_time_window)
        )
    )

    episode_window = Window.partitionBy("language", "page_title", "episode_id")
    page_window = Window.partitionBy("language", "page_title")

    return (
        bursts_with_episodes.withColumn(
            "burst_duration_hours",
            (
                (F.max("event_epoch").over(episode_window)
                 - F.min("event_epoch").over(episode_window))
                / F.lit(3600)
            ).cast("int")
            + F.lit(1),
        )
        .withColumn(
            "episode_count",
            F.max("episode_id").over(page_window).cast("int"),
        )
        .withColumn(
            "attention_type",
            F.when(F.col("episode_count") >= 2, F.lit("recurring"))
            .when(F.col("burst_duration_hours") >= 24, F.lit("sustained"))
            .otherwise(F.lit("short_lived")),
        )
        .select(
            "event_date",
            "event_hour",
            "language",
            "page_title",
            "hourly_views",
            "baseline_mean",
            "baseline_std",
            "z_score",
            "growth_ratio",
            "episode_id",
            "burst_duration_hours",
            "episode_count",
            "attention_type",
        )
        .withColumn("computed_at", F.current_timestamp())
    )


def ensure_gold_tables(spark: SparkSession) -> None:
    """Create Iceberg Gold namespace and tables if they do not exist."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.gold.pageviews_daily (
            event_date         DATE,
            language           STRING,
            page_title         STRING,
            total_views        BIGINT,
            desktop_views      BIGINT,
            mobile_views       BIGINT,
            active_hours       BIGINT,
            peak_hourly_views  BIGINT,
            daily_rank         INT,
            computed_at        TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (event_date, language)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lakehouse.gold.attention_bursts (
            event_date            DATE,
            event_hour            TIMESTAMP,
            language              STRING,
            page_title            STRING,
            hourly_views          BIGINT,
            baseline_mean         DOUBLE,
            baseline_std          DOUBLE,
            z_score               DOUBLE,
            growth_ratio          DOUBLE,
            episode_id            BIGINT,
            burst_duration_hours  INT,
            episode_count         INT,
            attention_type        STRING,
            computed_at           TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (event_date, language)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build Gold daily aggregates and attention burst classifications from Silver Iceberg."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly", help="Source Silver Iceberg table")
    parser.add_argument("--lookback-hours", type=int, default=168, help="Rolling baseline window in hours")
    parser.add_argument("--min-views", type=int, default=100, help="Minimum hourly views to qualify as a burst")
    parser.add_argument("--z-threshold", type=float, default=3.0, help="Minimum smoothed z-score for burst detection")
    parser.add_argument("--ratio-threshold", type=float, default=2.0, help="Minimum growth ratio for burst detection")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2

    read_start_ts = datetime.combine(
        args.start_date, datetime.min.time(), tzinfo=timezone.utc
    ) - timedelta(hours=args.lookback_hours)
    read_end_ts = datetime.combine(
        args.end_date + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc
    )

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-gold-attention",
    )
    try:
        ensure_gold_tables(spark)

        silver_df = spark.table(args.silver_table).filter(
            (F.col("event_hour") >= F.lit(read_start_ts))
            & (F.col("event_hour") < F.lit(read_end_ts))
        )

        daily_df = build_daily_aggregates(silver_df, args.start_date, args.end_date)
        (
            daily_df.sortWithinPartitions("daily_rank")
            .writeTo("lakehouse.gold.pageviews_daily")
            .overwritePartitions()
        )
        daily_count = (
            spark.table("lakehouse.gold.pageviews_daily")
            .filter(
                (F.col("event_date") >= F.lit(args.start_date))
                & (F.col("event_date") <= F.lit(args.end_date))
            )
            .count()
        )

        bursts_df = build_attention_bursts(
            silver_df=silver_df,
            start_date=args.start_date,
            end_date=args.end_date,
            lookback_hours=args.lookback_hours,
            min_views=args.min_views,
            z_threshold=args.z_threshold,
            ratio_threshold=args.ratio_threshold,
        )
        (
            bursts_df.sortWithinPartitions("z_score")
            .writeTo("lakehouse.gold.attention_bursts")
            .overwritePartitions()
        )
        burst_count = (
            spark.table("lakehouse.gold.attention_bursts")
            .filter(
                (F.col("event_date") >= F.lit(args.start_date))
                & (F.col("event_date") <= F.lit(args.end_date))
            )
            .count()
        )

        logger.info(
            "DONE wrote %d daily rows and %d burst rows for %s..%s",
            daily_count,
            burst_count,
            args.start_date,
            args.end_date,
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
