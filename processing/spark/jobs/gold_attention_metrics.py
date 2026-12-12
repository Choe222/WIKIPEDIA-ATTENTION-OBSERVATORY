from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import re
import sys
from typing import Any
import uuid

try:
    from pyspark import StorageLevel
    from pyspark.sql import DataFrame, SparkSession, Window, functions as F
except ImportError:  # Allows unit-testing pure-Python contract helpers without PySpark
    StorageLevel = None  # type: ignore[assignment]
    DataFrame = Any  # type: ignore[misc,assignment]
    SparkSession = Any  # type: ignore[misc,assignment]
    Window = None  # type: ignore[assignment]
    F = None  # type: ignore[assignment]

try:
    from processing.common.manifest import (
        REQUIRED_GOLD_TABLES,
        ManifestValidationError,
        classify_hourly_coverage,
        compute_cutoff_hour,
        normalize_warehouse_root,
        parse_utc_hour_iso,
        validate_publication_manifest,
    )
except ImportError:  # Standalone single-file EMR Serverless submit fallback
    REQUIRED_GOLD_TABLES = (
        "pageviews_daily",
        "hourly_traffic_summary",
        "pageviews_hourly_top",
        "attention_bursts",
    )

    class ManifestValidationError(ValueError):
        """Raised when a Gold publication manifest violates the strict publication contract."""

    def normalize_warehouse_root(uri: str) -> str:
        cleaned = str(uri or "").strip().rstrip("/")
        if cleaned.startswith("s3a://"):
            cleaned = "s3://" + cleaned[len("s3a://") :]
        return cleaned

    def _parse_iso_date(value: Any, field_name: str) -> date:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if not isinstance(value, str) or not value.strip():
            raise ManifestValidationError(f"Manifest field '{field_name}' must be an ISO date string.")
        try:
            return datetime.strptime(value.strip(), "%Y-%m-%d").date()
        except ValueError as exc:
            raise ManifestValidationError(
                f"Manifest field '{field_name}' has invalid ISO date '{value}'."
            ) from exc

    def _parse_iso_utc_datetime(value: Any, field_name: str) -> datetime:
        if not isinstance(value, str) or not value.strip():
            raise ManifestValidationError(
                f"Manifest field '{field_name}' must be a non-empty ISO UTC timestamp string."
            )
        text = value.strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ManifestValidationError(
                f"Manifest field '{field_name}' has invalid timestamp '{value}'."
            ) from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def _is_strict_int(value: Any) -> bool:
        return isinstance(value, int) and not isinstance(value, bool)

    def validate_publication_manifest(
        manifest: Any,
        expected_catalog_type: str | None = None,
        expected_warehouse_root: str | None = None,
        req_start_date: date | str | None = None,
        req_end_date: date | str | None = None,
    ) -> dict[str, Any]:
        if not isinstance(manifest, dict):
            raise ManifestValidationError("Manifest must be a JSON object.")
        schema_version = manifest.get("schema_version")
        if not _is_strict_int(schema_version) or schema_version not in (1, 2):
            raise ManifestValidationError(
                f"Unsupported or missing manifest schema_version={schema_version!r}."
            )
        run_id = manifest.get("run_id")
        if not isinstance(run_id, str) or not run_id.strip():
            raise ManifestValidationError("Manifest field 'run_id' must be a non-empty string.")
        status = manifest.get("status")
        if status != "COMMITTED":
            raise ManifestValidationError(f"Refusing non-COMMITTED manifest: status={status!r}.")
        catalog_type = manifest.get("catalog_type")
        if not isinstance(catalog_type, str) or not catalog_type.strip():
            raise ManifestValidationError("Manifest field 'catalog_type' must be a non-empty string.")
        if expected_catalog_type is not None and catalog_type != expected_catalog_type:
            raise ManifestValidationError(
                f"Manifest catalog_type={catalog_type!r} does not match expected {expected_catalog_type!r}."
            )
        warehouse_root = manifest.get("warehouse_root")
        if not isinstance(warehouse_root, str) or not warehouse_root.strip():
            raise ManifestValidationError("Manifest field 'warehouse_root' must be a non-empty string.")
        if expected_warehouse_root is not None and (
            normalize_warehouse_root(warehouse_root)
            != normalize_warehouse_root(expected_warehouse_root)
        ):
            raise ManifestValidationError(
                f"Manifest warehouse_root={warehouse_root!r} does not match expected {expected_warehouse_root!r}."
            )
        m_start = _parse_iso_date(manifest.get("start_date"), "start_date")
        m_end = _parse_iso_date(manifest.get("end_date"), "end_date")
        if m_end < m_start:
            raise ManifestValidationError("Manifest end_date is earlier than start_date.")
        if req_start_date is not None and m_start > _parse_iso_date(req_start_date, "req_start_date"):
            raise ManifestValidationError("Manifest start_date does not cover requested start_date.")
        if req_end_date is not None and m_end < _parse_iso_date(req_end_date, "req_end_date"):
            raise ManifestValidationError("Manifest end_date does not cover requested end_date.")
        tables = manifest.get("tables")
        if not isinstance(tables, dict):
            raise ManifestValidationError("Manifest field 'tables' must be a JSON object.")
        for tbl_name in REQUIRED_GOLD_TABLES:
            entry = tables.get(tbl_name)
            if not isinstance(entry, dict):
                raise ManifestValidationError(f"Manifest missing required Gold table '{tbl_name}'.")
            snap_id = entry.get("snapshot_id")
            if not _is_strict_int(snap_id) or snap_id <= 0:
                raise ManifestValidationError(
                    f"Manifest table '{tbl_name}' has invalid snapshot_id={snap_id!r}."
                )
        if schema_version >= 2:
            cov = manifest.get("coverage_status")
            pub = manifest.get("publication_status")
            if cov not in ("complete", "partial"):
                raise ManifestValidationError(f"Invalid coverage_status={cov!r}.")
            if pub not in ("final", "provisional"):
                raise ManifestValidationError(f"Invalid publication_status={pub!r}.")
            if (cov == "complete" and pub != "final") or (cov == "partial" and pub != "provisional"):
                raise ManifestValidationError("Inconsistent coverage_status and publication_status.")
            _parse_iso_utc_datetime(manifest.get("cutoff_hour"), "cutoff_hour")
            exp_h = manifest.get("expected_hours")
            avail_h = manifest.get("available_hours")
            if not _is_strict_int(exp_h) or exp_h < 0:
                raise ManifestValidationError(f"Invalid expected_hours={exp_h!r}.")
            if not _is_strict_int(avail_h) or avail_h < 0 or avail_h > exp_h:
                raise ManifestValidationError(f"Invalid available_hours={avail_h!r}.")
        return manifest

    def parse_utc_hour_iso(value: str) -> datetime:
        text = value.strip()
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}", text):
            return datetime.strptime(text, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
        dt = _parse_iso_utc_datetime(text, "cutoff_hour")
        return dt.replace(minute=0, second=0, microsecond=0)

    def compute_cutoff_hour(
        end_date: date,
        now_utc: datetime | None = None,
        explicit_cutoff: datetime | str | None = None,
    ) -> datetime:
        if explicit_cutoff is not None and explicit_cutoff != "":
            if isinstance(explicit_cutoff, str):
                return parse_utc_hour_iso(explicit_cutoff)
            return explicit_cutoff.astimezone(timezone.utc).replace(
                minute=0, second=0, microsecond=0
            )
        now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
            minute=0, second=0, microsecond=0
        )
        end_day_last_hour = datetime.combine(
            end_date, datetime.min.time(), tzinfo=timezone.utc
        ) + timedelta(hours=23)
        if end_date < now.date():
            return end_day_last_hour
        return min(now - timedelta(hours=2), end_day_last_hour)

    def classify_hourly_coverage(
        start_date: date,
        end_date: date,
        cutoff_hour: datetime,
        silver_present_hours: set[datetime],
        silver_markers: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        markers = silver_markers or {}
        cutoff = cutoff_hour.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
        normalized_present = {
            dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
            for dt in silver_present_hours
        }
        start_hour = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
        end_hour = datetime.combine(end_date, datetime.min.time(), tzinfo=timezone.utc) + timedelta(
            hours=23
        )
        covered_hours: list[str] = []
        zero_view_hours: list[str] = []
        missing_hours: list[str] = []
        unpublished_hours: list[str] = []
        expected_hours = 0
        expected_through_cutoff_hours = 0
        current = start_hour
        while current <= end_hour:
            expected_hours += 1
            if current <= cutoff:
                expected_through_cutoff_hours += 1
            hour_iso = current.strftime("%Y-%m-%dT%H:00:00Z")
            hour_key = current.strftime("%Y-%m-%dT%H")
            marker = markers.get(hour_key) or markers.get(hour_iso)
            if current in normalized_present:
                covered_hours.append(hour_iso)
            elif isinstance(marker, dict) and marker.get("status") == "zero_view":
                zero_view_hours.append(hour_iso)
            elif current <= cutoff:
                missing_hours.append(hour_iso)
            else:
                unpublished_hours.append(hour_iso)
            current += timedelta(hours=1)
        available_hours = len(covered_hours) + len(zero_view_hours)
        coverage_status = (
            "complete" if (len(missing_hours) == 0 and len(unpublished_hours) == 0) else "partial"
        )
        publication_status = "final" if coverage_status == "complete" else "provisional"
        return {
            "cutoff_hour": cutoff.strftime("%Y-%m-%dT%H:00:00Z"),
            "expected_hours": expected_hours,
            "expected_through_cutoff_hours": expected_through_cutoff_hours,
            "available_hours": available_hours,
            "covered_hours": sorted(covered_hours),
            "zero_view_hours": sorted(zero_view_hours),
            "missing_hours": sorted(missing_hours),
            "unpublished_hours": sorted(unpublished_hours),
            "coverage_status": coverage_status,
            "publication_status": publication_status,
        }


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


def parse_fence_token(value: str | None) -> int | str | None:
    """Parse optional fence token as int when numeric, otherwise non-empty string."""
    if value is None or value == "":
        return None
    stripped = str(value).strip()
    if not stripped:
        return None
    if re.fullmatch(r"\d+", stripped):
        return int(stripped)
    return stripped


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
    """Detect hourly attention bursts and classify them causally over a fixed horizon."""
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
    return int(rows[0].snapshot_id) if rows and rows[0].snapshot_id is not None else None


def capture_and_verify_written_snapshot(
    spark: SparkSession,
    table_name: str,
    run_id: str,
    before_snap: int | None,
    fence_token: Any = None,
) -> int:
    """Verify the newly committed snapshot belongs to this run/fence and had expected parent_id."""
    rows = spark.sql(
        f"SELECT snapshot_id, parent_id, summary FROM {table_name}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    if not rows or rows[0].snapshot_id is None:
        raise RuntimeError(f"No Iceberg snapshot committed for {table_name} (run_id={run_id}).")

    row = rows[0]
    written_snap = int(row.snapshot_id)
    parent_id = int(row.parent_id) if row.parent_id is not None else None

    if before_snap is None:
        if parent_id is not None:
            raise RuntimeError(
                f"Fencing violation on {table_name}: expected parent_id=None for first commit, "
                f"got parent_id={parent_id} (written_snap={written_snap}, run_id={run_id})."
            )
    elif parent_id != int(before_snap):
        raise RuntimeError(
            f"Fencing violation on {table_name}: expected parent_id={before_snap}, "
            f"got parent_id={parent_id} (written_snap={written_snap}, run_id={run_id})."
        )

    summary = getattr(row, "summary", None)
    if isinstance(summary, dict):
        snap_run_id = summary.get("run_id")
        if snap_run_id is not None and str(snap_run_id) != run_id:
            raise RuntimeError(
                f"Fencing violation on {table_name}: snapshot {written_snap} has "
                f"run_id={snap_run_id!r}, expected {run_id!r}."
            )
        if fence_token is not None and str(fence_token) != "":
            snap_fence = summary.get("fence_token")
            if snap_fence is not None and str(snap_fence) != str(fence_token):
                raise RuntimeError(
                    f"Fencing violation on {table_name}: snapshot {written_snap} has "
                    f"fence_token={snap_fence!r}, expected {str(fence_token)!r}."
                )

    return written_snap


def write_gold_table_with_fencing(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
    date_range_cond,
    sort_cols: tuple[str, ...],
    run_id: str,
    fence_token: Any = None,
) -> int:
    """Write a Gold Iceberg partition overwrite tagged with run_id/fence_token and verify snapshot."""
    before_snap = get_latest_snapshot_id(spark, table_name)
    writer = (
        df.sortWithinPartitions(*sort_cols)
        .writeTo(table_name)
        .option("snapshot-property.run_id", run_id)
    )
    if fence_token is not None and str(fence_token) != "":
        writer = writer.option("snapshot-property.fence_token", str(fence_token))
    writer.overwrite(date_range_cond)
    return capture_and_verify_written_snapshot(
        spark=spark,
        table_name=table_name,
        run_id=run_id,
        before_snap=before_snap,
        fence_token=fence_token,
    )


def verify_snapshots_unchanged(
    spark: SparkSession, expected_snapshots: dict[str, int]
) -> None:
    """Re-verify all 4 Gold tables still point to their fenced written snapshots before manifest commit."""
    for short_name, full_name in GOLD_TABLES.items():
        expected = expected_snapshots.get(short_name)
        if expected is None or int(expected) <= 0:
            raise RuntimeError(
                f"Missing written snapshot_id for {full_name} before manifest commit."
            )
        current = get_latest_snapshot_id(spark, full_name)
        if current != int(expected):
            raise RuntimeError(
                f"Interleaved writer detected on {full_name} before manifest commit: "
                f"expected snapshot_id={expected}, found {current}."
            )


def _read_gold_table(
    spark: SparkSession, table_short: str, snapshot_ids: dict[str, int] | None = None
) -> DataFrame:
    full_name = GOLD_TABLES[table_short]
    if snapshot_ids and snapshot_ids.get(table_short) is not None:
        return spark.read.option("snapshot-id", str(snapshot_ids[table_short])).table(
            full_name
        )
    return spark.table(full_name)


def validate_gold_invariants(
    spark: SparkSession,
    date_range_cond,
    snapshot_ids: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Verify cross-table Gold consistency pinned to captured snapshot IDs."""
    daily_stats = (
        _read_gold_table(spark, "pageviews_daily", snapshot_ids)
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
        _read_gold_table(spark, "hourly_traffic_summary", snapshot_ids)
        .filter(date_range_cond)
        .agg(
            F.count("*").alias("row_count"),
            F.coalesce(F.sum("total_views"), F.lit(0)).alias("total_views"),
        )
        .collect()[0]
    )
    hourly_top_count = (
        _read_gold_table(spark, "pageviews_hourly_top", snapshot_ids)
        .filter(date_range_cond)
        .count()
    )
    burst_count = (
        _read_gold_table(spark, "attention_bursts", snapshot_ids)
        .filter(date_range_cond)
        .count()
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


def read_text_hadoop_fs(spark: SparkSession | None, uri: str) -> str | None:
    """Read UTF-8 text from local filesystem or Spark Hadoop FileSystem; return None if absent."""
    if spark is None or uri.startswith("file://") or "://" not in uri:
        local_path = Path(uri[7:] if uri.startswith("file://") else uri)
        if not local_path.exists():
            return None
        return local_path.read_text(encoding="utf-8")

    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hconf)
    if not fs.exists(path):
        return None
    stream = fs.open(path)
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
    try:
        lines: list[str] = []
        while True:
            line = reader.readLine()
            if line is None:
                break
            lines.append(line)
        return "\n".join(lines)
    finally:
        reader.close()


def read_silver_coverage_markers(
    spark: SparkSession | None,
    coverage_dir_uri: str,
    start_date: date,
    end_date: date,
) -> dict[str, dict[str, Any]]:
    """Load any Silver hourly coverage markers under `coverage_dir_uri` for [start_date, end_date]."""
    markers: dict[str, dict[str, Any]] = {}
    base = coverage_dir_uri.rstrip("/")
    current = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    end_hour = datetime.combine(end_date, datetime.min.time(), tzinfo=timezone.utc) + timedelta(
        hours=23
    )
    while current <= end_hour:
        hour_key = current.strftime("%Y-%m-%dT%H")
        marker_uri = f"{base}/{hour_key}.json"
        raw = read_text_hadoop_fs(spark, marker_uri)
        if raw is not None:
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, dict):
                    markers[hour_key] = parsed
            except json.JSONDecodeError:
                logger.warning("Ignoring malformed Silver coverage marker: %s", marker_uri)
        current += timedelta(hours=1)
    return markers


def collect_silver_coverage(
    spark: SparkSession,
    silver_df: DataFrame,
    start_date: date,
    end_date: date,
    coverage_dir_uri: str,
    cutoff_hour: datetime,
) -> dict[str, Any]:
    """Compute 4-way hourly coverage across [start_date, end_date] from Silver rows + markers."""
    start_ts = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    end_ts_excl = datetime.combine(
        end_date + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc
    )
    hour_rows = (
        silver_df.filter(
            (F.col("event_hour") >= F.lit(start_ts))
            & (F.col("event_hour") < F.lit(end_ts_excl))
        )
        .select("event_hour")
        .distinct()
        .collect()
    )
    present_hours: set[datetime] = set()
    for row in hour_rows:
        eh = row.event_hour
        if isinstance(eh, datetime):
            if eh.tzinfo is None:
                eh = eh.replace(tzinfo=timezone.utc)
            present_hours.add(
                eh.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
            )

    markers = read_silver_coverage_markers(
        spark=spark,
        coverage_dir_uri=coverage_dir_uri,
        start_date=start_date,
        end_date=end_date,
    )
    return classify_hourly_coverage(
        start_date=start_date,
        end_date=end_date,
        cutoff_hour=cutoff_hour,
        silver_present_hours=present_hours,
        silver_markers=markers,
    )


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
    snapshot_ids: dict[str, int] | None = None,
    fence_token: int | str | None = None,
    coverage: dict[str, Any] | None = None,
    update_latest: bool = True,
) -> dict[str, Any]:
    """Commit an atomic 4-table Gold publication manifest v2 and optionally advance `latest.json`."""
    resolved_snapshots: dict[str, int] = {}
    if snapshot_ids is not None:
        verify_snapshots_unchanged(spark, snapshot_ids)
        resolved_snapshots = {k: int(v) for k, v in snapshot_ids.items()}
    else:
        for short_name, full_name in GOLD_TABLES.items():
            snap_id = get_latest_snapshot_id(spark, full_name)
            if snap_id is None or snap_id <= 0:
                raise RuntimeError(
                    f"Missing valid Iceberg snapshot_id for {full_name} during manifest commit."
                )
            resolved_snapshots[short_name] = snap_id

    tables_payload: dict[str, Any] = {}
    for short_name, full_name in GOLD_TABLES.items():
        tables_payload[short_name] = {
            "table": full_name,
            "snapshot_id": resolved_snapshots[short_name],
            **table_metrics[short_name],
        }

    cov = coverage or classify_hourly_coverage(
        start_date=start_date,
        end_date=end_date,
        cutoff_hour=compute_cutoff_hour(end_date),
        silver_present_hours=set(),
        silver_markers={},
    )

    manifest: dict[str, Any] = {
        "schema_version": 2,
        "run_id": run_id,
        "published_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "catalog_type": catalog_type,
        "warehouse_root": warehouse_root,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "cutoff_hour": cov["cutoff_hour"],
        "expected_hours": cov["expected_hours"],
        "expected_through_cutoff_hours": cov["expected_through_cutoff_hours"],
        "available_hours": cov["available_hours"],
        "missing_hours": cov["missing_hours"],
        "zero_view_hours": cov["zero_view_hours"],
        "unpublished_hours": cov["unpublished_hours"],
        "coverage_status": cov["coverage_status"],
        "publication_status": cov["publication_status"],
        "status": "COMMITTED",
        "tables": tables_payload,
    }
    if fence_token is not None and str(fence_token) != "":
        manifest["fence_token"] = fence_token

    validate_publication_manifest(
        manifest,
        expected_catalog_type=catalog_type,
        expected_warehouse_root=warehouse_root,
        req_start_date=start_date,
        req_end_date=end_date,
    )

    payload_str = json.dumps(manifest, indent=2, sort_keys=True)

    if manifest_prefix:
        root = warehouse_root.rstrip("/")
        prefix = manifest_prefix.strip("/")
        run_uri = f"{root}/{prefix}/{run_id}.json"
        write_text_hadoop_fs(spark, run_uri, payload_str)
        if update_latest:
            latest_uri = f"{root}/{prefix}/latest.json"
            write_text_hadoop_fs(spark, latest_uri, payload_str)
            logger.info("PUBLISHED Gold manifest: %s (and updated %s)", run_uri, latest_uri)
        else:
            logger.info("PUBLISHED immutable Gold manifest: %s (--no-update-latest)", run_uri)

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
        "--fence-token",
        default="",
        help="Optional monotonic coordinator fence token recorded in snapshot properties and manifest",
    )
    parser.add_argument(
        "--cutoff-hour",
        default="",
        help="Optional UTC cutoff hour (YYYY-MM-DDTHH or ISO UTC timestamp) for coverage classification",
    )
    parser.add_argument(
        "--silver-coverage-dir",
        default="",
        help="Optional directory/URI containing Silver hourly_coverage/*.json markers",
    )
    parser.add_argument(
        "--no-update-latest",
        action="store_true",
        help="Write immutable {manifest_prefix}/{run_id}.json without overwriting latest.json",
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
    parser.add_argument(
        "--storage-level",
        default="MEMORY_AND_DISK",
        choices=["MEMORY_AND_DISK", "DISK_ONLY"],
        help="Spark persistence storage level for intermediate silver/hourly DataFrames",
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

    explicit_cutoff: datetime | None = None
    if args.cutoff_hour:
        try:
            explicit_cutoff = parse_utc_hour_iso(args.cutoff_hour)
        except ManifestValidationError as exc:
            logger.error("Invalid --cutoff-hour: %s", exc)
            return 2

    fence_token = parse_fence_token(args.fence_token)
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
    coverage_dir_uri = (
        args.silver_coverage_dir
        or f"{warehouse_root.rstrip('/')}/manifests/silver/hourly_coverage"
    )
    cutoff_hour = compute_cutoff_hour(
        end_date=args.end_date,
        explicit_cutoff=explicit_cutoff,
    )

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

        storage_level = (
            StorageLevel.DISK_ONLY
            if args.storage_level == "DISK_ONLY"
            else StorageLevel.MEMORY_AND_DISK
        )

        silver_df = (
            spark.table(args.silver_table)
            .filter(
                (F.col("event_hour") >= F.lit(read_start_ts))
                & (F.col("event_hour") < F.lit(read_end_ts))
            )
            .persist(storage_level)
        )

        coverage = collect_silver_coverage(
            spark=spark,
            silver_df=silver_df,
            start_date=args.start_date,
            end_date=args.end_date,
            coverage_dir_uri=coverage_dir_uri,
            cutoff_hour=cutoff_hour,
        )

        date_range_cond = (
            (F.col("event_date") >= F.lit(args.start_date))
            & (F.col("event_date") <= F.lit(args.end_date))
        )

        hourly_pages = build_hourly_pages(
            silver_df, args.start_date, args.end_date
        ).persist(storage_level)

        written_snapshots: dict[str, int] = {}

        daily_df = build_daily_aggregates(
            silver_df, args.start_date, args.end_date, hourly_pages=hourly_pages
        )
        written_snapshots["pageviews_daily"] = write_gold_table_with_fencing(
            spark=spark,
            df=daily_df,
            table_name=GOLD_TABLES["pageviews_daily"],
            date_range_cond=date_range_cond,
            sort_cols=("daily_rank",),
            run_id=run_id,
            fence_token=fence_token,
        )

        hourly_summary_df, hourly_top_df = build_hourly_aggregates(
            silver_df,
            args.start_date,
            args.end_date,
            top_k=args.hourly_top_k,
            hourly_pages=hourly_pages,
        )
        written_snapshots["hourly_traffic_summary"] = write_gold_table_with_fencing(
            spark=spark,
            df=hourly_summary_df,
            table_name=GOLD_TABLES["hourly_traffic_summary"],
            date_range_cond=date_range_cond,
            sort_cols=("event_hour",),
            run_id=run_id,
            fence_token=fence_token,
        )
        written_snapshots["pageviews_hourly_top"] = write_gold_table_with_fencing(
            spark=spark,
            df=hourly_top_df,
            table_name=GOLD_TABLES["pageviews_hourly_top"],
            date_range_cond=date_range_cond,
            sort_cols=("event_hour", "hourly_rank"),
            run_id=run_id,
            fence_token=fence_token,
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
        written_snapshots["attention_bursts"] = write_gold_table_with_fencing(
            spark=spark,
            df=bursts_df,
            table_name=GOLD_TABLES["attention_bursts"],
            date_range_cond=date_range_cond,
            sort_cols=("z_score",),
            run_id=run_id,
            fence_token=fence_token,
        )

        table_metrics = validate_gold_invariants(
            spark,
            date_range_cond,
            snapshot_ids=written_snapshots,
        )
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
            snapshot_ids=written_snapshots,
            fence_token=fence_token,
            coverage=coverage,
            update_latest=not args.no_update_latest,
        )

        logger.info(
            "DONE run_id=%s coverage=%s (%d/%dh) publication=%s daily=%d hourly_summary=%d hourly_top=%d bursts=%d for %s..%s",
            manifest["run_id"],
            manifest["coverage_status"],
            manifest["available_hours"],
            manifest["expected_hours"],
            manifest["publication_status"],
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
