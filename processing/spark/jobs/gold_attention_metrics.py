from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any
import uuid

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

GOLD_TABLES: dict[str, str] = {
    "pageviews_daily": "lakehouse.gold.pageviews_daily",
    "hourly_traffic_summary": "lakehouse.gold.hourly_traffic_summary",
    "pageviews_hourly_top": "lakehouse.gold.pageviews_hourly_top",
    "attention_bursts": "lakehouse.gold.attention_bursts",
}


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


def build_hourly_pages(
    silver_df: DataFrame, start_date: date, end_date: date
) -> DataFrame:
    """Aggregate Silver rows to combined desktop+mobile totals per (hour, language, page)."""
    return (
        silver_df.withColumn("event_date", F.to_date("event_hour"))
        .filter(
            (F.col("event_date") >= F.lit(start_date))
            & (F.col("event_date") <= F.lit(end_date))
        )
        .groupBy("event_date", "event_hour", "language", "page_title")
        .agg(
            F.sum("view_count").alias("hourly_views"),
            F.sum(
                F.when(F.col("platform") == "desktop", F.col("view_count")).otherwise(0)
            ).alias("desktop_views"),
            F.sum(
                F.when(F.col("platform") == "mobile", F.col("view_count")).otherwise(0)
            ).alias("mobile_views"),
        )
    )


def build_daily_aggregates(
    silver_df: DataFrame,
    start_date: date,
    end_date: date,
    hourly_pages: DataFrame | None = None,
) -> DataFrame:
    """Aggregate normalized hourly Silver pageviews into daily Gold metrics.

    Computes `peak_hourly_views` over combined (desktop + mobile) hourly page totals
    rather than per-platform raw rows.
    """
    if hourly_pages is None:
        hourly_pages = build_hourly_pages(silver_df, start_date, end_date)

    daily_base = hourly_pages.groupBy("event_date", "language", "page_title").agg(
        F.sum("hourly_views").alias("total_views"),
        F.sum("desktop_views").alias("desktop_views"),
        F.sum("mobile_views").alias("mobile_views"),
        F.countDistinct("event_hour").alias("active_hours"),
        F.max("hourly_views").alias("peak_hourly_views"),
    )

    rank_window = Window.partitionBy("event_date", "language").orderBy(
        F.col("total_views").desc(), F.col("page_title").asc()
    )

    return daily_base.withColumn(
        "daily_rank", F.dense_rank().over(rank_window)
    ).withColumn("computed_at", F.current_timestamp())


def build_hourly_aggregates(
    silver_df: DataFrame,
    start_date: date,
    end_date: date,
    top_k: int = 50,
    hourly_pages: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Build hourly traffic summaries and top-K pages per (hour, language)."""
    if hourly_pages is None:
        hourly_pages = build_hourly_pages(silver_df, start_date, end_date)

    hourly_summary = (
        hourly_pages.groupBy("event_date", "event_hour", "language")
        .agg(
            F.sum("hourly_views").alias("total_views"),
            F.sum("desktop_views").alias("desktop_views"),
            F.sum("mobile_views").alias("mobile_views"),
            F.count("*").cast("bigint").alias("page_count"),
        )
        .withColumn("computed_at", F.current_timestamp())
    )

    hourly_rank_window = Window.partitionBy("event_hour", "language").orderBy(
        F.col("hourly_views").desc(), F.col("page_title").asc()
    )
    hourly_top = (
        hourly_pages.withColumn("hourly_rank", F.dense_rank().over(hourly_rank_window))
        .filter(F.col("hourly_rank") <= F.lit(top_k))
        .select(
            "event_date",
            "event_hour",
            "language",
            "page_title",
            "hourly_views",
            "desktop_views",
            "mobile_views",
            "hourly_rank",
        )
        .withColumn("computed_at", F.current_timestamp())
    )

    return hourly_summary, hourly_top


def build_attention_bursts(
    silver_df: DataFrame,
    start_date: date,
    end_date: date,
    lookback_hours: int,
    min_views: int,
    z_threshold: float,
    ratio_threshold: float,
    min_baseline_hours: int = 24,
    episode_horizon_hours: int = 168,
) -> DataFrame:
    """Detect hourly attention bursts and classify them causally over a fixed horizon.

    Metric contract:
    - Baseline mean/std are computed over observed (non-zero) hours in the trailing
      `[-lookback_hours, -1h]` window (`baseline_observed_hours`).
    - Episodes stitch consecutive bursts separated by <= 2 hours (<= 7200s) across
      midnight/month boundaries using `episode_horizon_hours` of prior context.
    - Classification is strictly causal (uses only data <= `event_hour`) so daily
      incremental runs and multi-day/monthly runs produce identical deterministic
      labels (`episode_id`, `burst_duration_hours`, `burst_active_hours`,
      `episode_count`, `attention_type`).
    - `burst_duration_hours` is the elapsed span from episode start to `event_hour`
      (inclusive), while `burst_active_hours` counts the actual bursting hours so far.
    """
    start_ts = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    end_ts_excl = datetime.combine(
        end_date + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc
    )
    start_epoch = int(start_ts.timestamp())
    end_epoch_excl = int(end_ts_excl.timestamp())
    episode_horizon_seconds = episode_horizon_hours * 3600
    context_start_epoch = start_epoch - episode_horizon_seconds

    hourly = (
        silver_df.groupBy("event_hour", "language", "page_title")
        .agg(F.sum("view_count").alias("hourly_views"))
        .withColumn("event_epoch", F.unix_timestamp("event_hour"))
    )

    # Candidate pruning must span [start - episode_horizon, end) so prior episodes
    # within the causal classification horizon are never pruned away.
    candidate_pages = (
        hourly.filter(
            (F.col("event_epoch") >= F.lit(context_start_epoch))
            & (F.col("event_epoch") < F.lit(end_epoch_excl))
            & (F.col("hourly_views") >= F.lit(min_views))
        )
        .select("language", "page_title")
        .distinct()
    )
    hourly = hourly.join(candidate_pages, on=["language", "page_title"], how="left_semi")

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
        .withColumn(
            "baseline_observed_hours",
            F.count("hourly_views").over(baseline_window).cast("int"),
        )
        .filter(
            (F.col("event_epoch") >= F.lit(context_start_epoch))
            & (F.col("event_epoch") < F.lit(end_epoch_excl))
        )
        .withColumn("event_date", F.to_date("event_hour"))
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
            (F.col("baseline_observed_hours") >= F.lit(min_baseline_hours))
            & (F.col("hourly_views") >= F.lit(min_views))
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
            "episode_seq", F.sum("is_new_episode").over(page_time_window)
        )
    )

    ep_causal_window = (
        Window.partitionBy("language", "page_title", "episode_seq")
        .orderBy("event_epoch")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    horizon_window = (
        Window.partitionBy("language", "page_title")
        .orderBy("event_epoch")
        .rangeBetween(-episode_horizon_seconds, 0)
    )

    classified = (
        bursts_with_episodes.withColumn(
            "episode_start_epoch", F.min("event_epoch").over(ep_causal_window)
        )
        .withColumn(
            "episode_id", (F.col("episode_start_epoch") / F.lit(3600)).cast("bigint")
        )
        .withColumn(
            "burst_duration_hours",
            (
                (F.col("event_epoch") - F.col("episode_start_epoch")) / F.lit(3600)
            ).cast("int")
            + F.lit(1),
        )
        .withColumn(
            "burst_active_hours", F.count("*").over(ep_causal_window).cast("int")
        )
        .withColumn(
            "episode_count",
            (
                F.max("episode_seq").over(horizon_window)
                - F.min("episode_seq").over(horizon_window)
                + F.lit(1)
            ).cast("int"),
        )
        .withColumn(
            "attention_type",
            F.when(F.col("episode_count") >= 2, F.lit("recurring"))
            .when(F.col("burst_duration_hours") >= 24, F.lit("sustained"))
            .otherwise(F.lit("short_lived")),
        )
        .filter(
            (F.col("event_date") >= F.lit(start_date))
            & (F.col("event_date") <= F.lit(end_date))
        )
        .select(
            "event_date",
            "event_hour",
            "language",
            "page_title",
            "hourly_views",
            "baseline_mean",
            "baseline_std",
            "baseline_observed_hours",
            "z_score",
            "growth_ratio",
            "episode_id",
            "burst_duration_hours",
            "burst_active_hours",
            "episode_count",
            "attention_type",
        )
        .withColumn("computed_at", F.current_timestamp())
    )
    return classified


def _ensure_column(spark: SparkSession, table_name: str, col_name: str, col_type: str) -> None:
    """Idempotently add a column to an existing Iceberg table during schema evolution."""
    existing = {f.name for f in spark.table(table_name).schema.fields}
    if col_name not in existing:
        logger.info("Evolving schema of %s: adding column %s %s", table_name, col_name, col_type)
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({col_name} {col_type})")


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
        CREATE TABLE IF NOT EXISTS lakehouse.gold.hourly_traffic_summary (
            event_date     DATE,
            event_hour     TIMESTAMP,
            language       STRING,
            total_views    BIGINT,
            desktop_views  BIGINT,
            mobile_views   BIGINT,
            page_count     BIGINT,
            computed_at    TIMESTAMP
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
        CREATE TABLE IF NOT EXISTS lakehouse.gold.pageviews_hourly_top (
            event_date     DATE,
            event_hour     TIMESTAMP,
            language       STRING,
            page_title     STRING,
            hourly_views   BIGINT,
            desktop_views  BIGINT,
            mobile_views   BIGINT,
            hourly_rank    INT,
            computed_at    TIMESTAMP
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
            event_date               DATE,
            event_hour               TIMESTAMP,
            language                 STRING,
            page_title               STRING,
            hourly_views             BIGINT,
            baseline_mean            DOUBLE,
            baseline_std             DOUBLE,
            baseline_observed_hours  INT,
            z_score                  DOUBLE,
            growth_ratio             DOUBLE,
            episode_id               BIGINT,
            burst_duration_hours     INT,
            burst_active_hours       INT,
            episode_count            INT,
            attention_type           STRING,
            computed_at              TIMESTAMP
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
    _ensure_column(spark, "lakehouse.gold.attention_bursts", "baseline_observed_hours", "INT")
    _ensure_column(spark, "lakehouse.gold.attention_bursts", "burst_active_hours", "INT")


def get_latest_snapshot_id(spark: SparkSession, table_name: str) -> int | None:
    """Return the latest committed Iceberg snapshot_id for a table."""
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return int(rows[0].snapshot_id) if rows else None


def validate_gold_invariants(spark: SparkSession, date_range_cond) -> dict[str, Any]:
    """Verify cross-table Gold consistency before publishing a run manifest."""
    daily_stats = (
        spark.table("lakehouse.gold.pageviews_daily")
        .filter(date_range_cond)
        .agg(
            F.count("*").alias("row_count"),
            F.coalesce(F.sum("total_views"), F.lit(0)).alias("total_views"),
            F.coalesce(F.sum("desktop_views"), F.lit(0)).alias("desktop_views"),
            F.coalesce(F.sum("mobile_views"), F.lit(0)).alias("mobile_views"),
            F.coalesce(
                F.sum(
                    F.when(
                        F.col("total_views")
                        != (F.col("desktop_views") + F.col("mobile_views")),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                ),
                F.lit(0),
            ).alias("platform_mismatch_rows"),
        )
        .collect()[0]
    )
    hourly_stats = (
        spark.table("lakehouse.gold.hourly_traffic_summary")
        .filter(date_range_cond)
        .agg(
            F.count("*").alias("row_count"),
            F.coalesce(F.sum("total_views"), F.lit(0)).alias("total_views"),
        )
        .collect()[0]
    )
    hourly_top_count = (
        spark.table("lakehouse.gold.pageviews_hourly_top").filter(date_range_cond).count()
    )
    burst_count = (
        spark.table("lakehouse.gold.attention_bursts").filter(date_range_cond).count()
    )

    if int(daily_stats.platform_mismatch_rows) > 0:
        raise RuntimeError(
            f"Gold invariant failed: {daily_stats.platform_mismatch_rows} daily rows have total_views != desktop + mobile"
        )
    if int(daily_stats.total_views) != int(hourly_stats.total_views):
        raise RuntimeError(
            f"Gold invariant failed: daily total_views ({daily_stats.total_views}) != "
            f"hourly_summary total_views ({hourly_stats.total_views})"
        )

    return {
        "pageviews_daily": {
            "row_count": int(daily_stats.row_count),
            "total_views": int(daily_stats.total_views),
        },
        "hourly_traffic_summary": {
            "row_count": int(hourly_stats.row_count),
            "total_views": int(hourly_stats.total_views),
        },
        "pageviews_hourly_top": {"row_count": int(hourly_top_count)},
        "attention_bursts": {"row_count": int(burst_count)},
    }


def write_text_hadoop_fs(spark: SparkSession, uri: str, content: str) -> None:
    """Write UTF-8 text atomically to S3/S3A or local FS via Spark's Hadoop FileSystem."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hconf)
    parent = path.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)
    out = fs.create(path, True)
    try:
        out.write(content.encode("utf-8"))
    finally:
        out.close()


def publish_gold_manifest(
    spark: SparkSession,
    run_id: str,
    catalog_type: str,
    warehouse_root: str,
    manifest_prefix: str,
    start_date: date,
    end_date: date,
    table_metrics: dict[str, Any],
    manifest_out: str = "",
) -> dict[str, Any]:
    """Commit an atomic 4-table Gold publication manifest and advance `latest.json`."""
    tables_payload: dict[str, Any] = {}
    for short_name, full_name in GOLD_TABLES.items():
        tables_payload[short_name] = {
            "table": full_name,
            "snapshot_id": get_latest_snapshot_id(spark, full_name),
            **table_metrics[short_name],
        }

    manifest = {
        "schema_version": 1,
        "run_id": run_id,
        "published_at": datetime.now(timezone.utc).isoformat(),
        "catalog_type": catalog_type,
        "warehouse_root": warehouse_root,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "status": "COMMITTED",
        "tables": tables_payload,
    }
    payload_str = json.dumps(manifest, indent=2, sort_keys=True)

    if manifest_prefix:
        root = warehouse_root.rstrip("/")
        prefix = manifest_prefix.strip("/")
        run_uri = f"{root}/{prefix}/{run_id}.json"
        latest_uri = f"{root}/{prefix}/latest.json"
        write_text_hadoop_fs(spark, run_uri, payload_str)
        write_text_hadoop_fs(spark, latest_uri, payload_str)
        logger.info("PUBLISHED Gold manifest: %s (and updated %s)", run_uri, latest_uri)

    if manifest_out:
        out_path = Path(manifest_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(payload_str, encoding="utf-8")
        logger.info("Wrote local Gold manifest: %s", out_path)

    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build Gold daily aggregates and attention burst classifications from Silver Iceberg."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
    parser.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly", help="Source Silver Iceberg table")
    parser.add_argument("--lookback-hours", type=int, default=168, help="Rolling baseline window in hours")
    parser.add_argument(
        "--episode-horizon-hours",
        type=int,
        default=168,
        help="Causal trailing horizon (hours) for episode stitching & recurring classification",
    )
    parser.add_argument("--min-views", type=int, default=100, help="Minimum hourly views to qualify as a burst")
    parser.add_argument("--z-threshold", type=float, default=3.0, help="Minimum smoothed z-score for burst detection")
    parser.add_argument("--ratio-threshold", type=float, default=2.0, help="Minimum growth ratio for burst detection")
    parser.add_argument(
        "--min-baseline-hours",
        type=int,
        default=24,
        help="Minimum historical observed hours in lookback window required before scoring a burst",
    )
    parser.add_argument(
        "--hourly-top-k",
        type=int,
        default=50,
        help="Top K pages per (UTC hour, language) persisted in gold.pageviews_hourly_top",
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
        "--run-id",
        default="",
        help="Optional publication run_id (default: gold-<UTC timestamp>-<uuid6>)",
    )
    parser.add_argument(
        "--manifest-prefix",
        default="manifests/gold",
        help="Sub-prefix under warehouse root for atomic 4-table publication manifests",
    )
    parser.add_argument(
        "--manifest-out",
        default="",
        help="Optional local JSON path for the committed publication manifest",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2
    if args.min_baseline_hours < 0 or args.episode_horizon_hours < 0:
        logger.error("--min-baseline-hours and --episode-horizon-hours must be >= 0")
        return 2
    if args.hourly_top_k < 1:
        logger.error("--hourly-top-k must be >= 1")
        return 2

    run_id = args.run_id or (
        f"gold-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    )

    read_start_ts = datetime.combine(
        args.start_date, datetime.min.time(), tzinfo=timezone.utc
    ) - timedelta(hours=args.lookback_hours + args.episode_horizon_hours)
    read_end_ts = datetime.combine(
        args.end_date + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc
    )

    scheme = "s3" if args.catalog_type == "glue" else "s3a"
    warehouse_root = f"{scheme}://{args.bucket}/{args.warehouse_prefix}"

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-gold-attention",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
        warehouse_uri=warehouse_root,
    )
    silver_df = None
    hourly_pages = None
    try:
        ensure_gold_tables(spark)

        silver_df = (
            spark.table(args.silver_table)
            .filter(
                (F.col("event_hour") >= F.lit(read_start_ts))
                & (F.col("event_hour") < F.lit(read_end_ts))
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        date_range_cond = (
            (F.col("event_date") >= F.lit(args.start_date))
            & (F.col("event_date") <= F.lit(args.end_date))
        )

        hourly_pages = build_hourly_pages(
            silver_df, args.start_date, args.end_date
        ).persist(StorageLevel.MEMORY_AND_DISK)

        daily_df = build_daily_aggregates(
            silver_df, args.start_date, args.end_date, hourly_pages=hourly_pages
        )
        (
            daily_df.sortWithinPartitions("daily_rank")
            .writeTo("lakehouse.gold.pageviews_daily")
            .overwrite(date_range_cond)
        )

        hourly_summary_df, hourly_top_df = build_hourly_aggregates(
            silver_df,
            args.start_date,
            args.end_date,
            top_k=args.hourly_top_k,
            hourly_pages=hourly_pages,
        )
        (
            hourly_summary_df.sortWithinPartitions("event_hour")
            .writeTo("lakehouse.gold.hourly_traffic_summary")
            .overwrite(date_range_cond)
        )
        (
            hourly_top_df.sortWithinPartitions("event_hour", "hourly_rank")
            .writeTo("lakehouse.gold.pageviews_hourly_top")
            .overwrite(date_range_cond)
        )

        bursts_df = build_attention_bursts(
            silver_df=silver_df,
            start_date=args.start_date,
            end_date=args.end_date,
            lookback_hours=args.lookback_hours,
            min_views=args.min_views,
            z_threshold=args.z_threshold,
            ratio_threshold=args.ratio_threshold,
            min_baseline_hours=args.min_baseline_hours,
            episode_horizon_hours=args.episode_horizon_hours,
        )
        (
            bursts_df.sortWithinPartitions("z_score")
            .writeTo("lakehouse.gold.attention_bursts")
            .overwrite(date_range_cond)
        )

        table_metrics = validate_gold_invariants(spark, date_range_cond)
        manifest = publish_gold_manifest(
            spark=spark,
            run_id=run_id,
            catalog_type=args.catalog_type,
            warehouse_root=warehouse_root,
            manifest_prefix=args.manifest_prefix,
            start_date=args.start_date,
            end_date=args.end_date,
            table_metrics=table_metrics,
            manifest_out=args.manifest_out,
        )

        logger.info(
            "DONE run_id=%s daily=%d hourly_summary=%d hourly_top=%d bursts=%d for %s..%s",
            manifest["run_id"],
            table_metrics["pageviews_daily"]["row_count"],
            table_metrics["hourly_traffic_summary"]["row_count"],
            table_metrics["pageviews_hourly_top"]["row_count"],
            table_metrics["attention_bursts"]["row_count"],
            args.start_date,
            args.end_date,
        )
    finally:
        if hourly_pages is not None:
            hourly_pages.unpersist()
        if silver_df is not None:
            silver_df.unpersist()
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
