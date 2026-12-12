from __future__ import annotations

import argparse
import logging
import sys
from typing import Any

from pyspark.sql import SparkSession, functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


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
            )
    return builder.getOrCreate()


def list_numeric_checkpoint_files(spark: SparkSession, uri: str) -> list[int]:
    """List numeric batch IDs stored in a Spark checkpoint offsets or commits directory."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    ids: list[int] = []
    for status in fs.listStatus(path):
        name = status.getPath().getName()
        if name.isdigit():
            ids.append(int(name))
    return sorted(ids)


def evaluate_recovery_assertions(
    stats: dict[str, Any],
    offset_ids: list[int],
    commit_ids: list[int],
    expected_keys: int | None = None,
    expected_total_views: int | None = None,
    expected_distinct_hours: int | None = None,
    require_offsets_match_commits: bool = True,
    events_reconciliation: dict[str, Any] | None = None,
) -> list[str]:
    """Return a list of verification failure reasons (empty list == PASS)."""
    failures: list[str] = []
    total_rows = int(stats["total_rows"])
    distinct_keys = int(stats["distinct_keys"])
    duplicate_keys = total_rows - distinct_keys
    total_views = int(stats["total_views"])
    distinct_hours = int(stats["distinct_hours"])

    if total_rows == 0:
        failures.append("target table is empty (total_rows == 0)")
    if duplicate_keys > 0:
        failures.append(f"found {duplicate_keys} duplicate business keys in target table")
    if expected_keys is not None and distinct_keys != expected_keys:
        failures.append(f"distinct_keys mismatch: expected={expected_keys} actual={distinct_keys}")
    if expected_total_views is not None and total_views != expected_total_views:
        failures.append(
            f"total_views mismatch (dropped or double-counted events): "
            f"expected={expected_total_views} actual={total_views}"
        )
    if expected_distinct_hours is not None and distinct_hours != expected_distinct_hours:
        failures.append(
            f"distinct_hours mismatch: expected={expected_distinct_hours} actual={distinct_hours}"
        )
    if require_offsets_match_commits:
        if not offset_ids or not commit_ids:
            failures.append(
                f"missing checkpoint files: offsets={offset_ids} commits={commit_ids}"
            )
        elif offset_ids != commit_ids:
            failures.append(
                f"checkpoint offsets != commits (uncommitted micro-batches): "
                f"offsets={offset_ids} commits={commit_ids}"
            )
    if events_reconciliation is not None:
        mismatched_keys = int(events_reconciliation.get("mismatched_keys", 0))
        events_total_views = int(events_reconciliation.get("events_total_views", 0))
        events_distinct_keys = int(events_reconciliation.get("events_distinct_keys", 0))
        if mismatched_keys > 0:
            failures.append(
                f"events_table reconciliation mismatch: {mismatched_keys} key(s) differ "
                "between authoritative events_table sums and target table"
            )
        if events_total_views != total_views:
            failures.append(
                f"events_table total_views mismatch: events={events_total_views} target={total_views}"
            )
        if events_distinct_keys != distinct_keys:
            failures.append(
                f"events_table distinct_keys mismatch: events={events_distinct_keys} target={distinct_keys}"
            )
    return failures


def compute_events_reconciliation(
    spark: SparkSession,
    target_table: str,
    events_table: str,
    key_cols: list[str],
    completions_table: str | None = None,
) -> dict[str, Any]:
    """Reconcile authoritative source_version sums in `events_table` against `target_table`."""
    from pyspark.sql import Window

    events_df = spark.table(events_table)
    if completions_table:
        try:
            from jobs.stream_pageviews import (
                EMPTY_CANONICAL_CHECKSUM,
                compute_spark_canonical_checksum,
            )
        except ModuleNotFoundError:
            from processing.spark.jobs.stream_pageviews import (
                EMPTY_CANONICAL_CHECKSUM,
                compute_spark_canonical_checksum,
            )

        comp_rank = Window.partitionBy("event_hour", "source_version").orderBy(
            F.col("source_revision").desc(), F.col("emitted_at").desc()
        )
        comp_df = (
            spark.table(completions_table)
            .withColumn("_rn", F.row_number().over(comp_rank))
            .filter(F.col("_rn") == 1)
            .select(
                "event_hour",
                "source_version",
                "source_revision",
                "expected_record_count",
                "expected_total_views",
                "canonical_checksum",
            )
        )
        obs_df = compute_spark_canonical_checksum(events_df, group_cols=("event_hour", "source_version"))
        auth_rank = Window.partitionBy("event_hour").orderBy(
            F.col("source_revision").desc(), F.col("source_version").desc()
        )
        authoritative_versions = (
            comp_df.join(obs_df, on=["event_hour", "source_version"], how="left")
            .filter(
                (F.coalesce(F.col("observed_record_count"), F.lit(0).cast("bigint")) == F.col("expected_record_count"))
                & (F.coalesce(F.col("observed_total_views"), F.lit(0).cast("bigint")) == F.col("expected_total_views"))
                & (
                    F.coalesce(F.col("observed_checksum"), F.lit(EMPTY_CANONICAL_CHECKSUM))
                    == F.lower(F.col("canonical_checksum"))
                )
            )
            .withColumn("rn", F.row_number().over(auth_rank))
            .filter(F.col("rn") == 1)
            .select("event_hour", "source_version")
        )
    else:
        version_rank_win = Window.partitionBy("event_hour").orderBy(
            F.col("max_emitted_at").desc(), F.col("source_version").desc()
        )
        authoritative_versions = (
            events_df.groupBy("event_hour", "source_version")
            .agg(F.max("source_emitted_at").alias("max_emitted_at"))
            .withColumn("rn", F.row_number().over(version_rank_win))
            .filter(F.col("rn") == 1)
            .select("event_hour", "source_version")
        )

    expected_df = (
        events_df.join(authoritative_versions, on=["event_hour", "source_version"], how="inner")
        .groupBy(*key_cols)
        .agg(F.sum("view_count").alias("events_view_count"))
    )
    events_agg = expected_df.agg(
        F.count("*").alias("events_distinct_keys"),
        F.coalesce(F.sum("events_view_count"), F.lit(0)).alias("events_total_views"),
    ).collect()[0]

    target_df = spark.table(target_table).select(
        *key_cols, F.col("view_count").alias("target_view_count")
    )
    mismatched_keys = (
        expected_df.join(target_df, on=key_cols, how="full_outer")
        .filter(
            F.coalesce(F.col("events_view_count"), F.lit(-1))
            != F.coalesce(F.col("target_view_count"), F.lit(-1))
        )
        .count()
    )

    return {
        "events_table": events_table,
        "events_distinct_keys": int(events_agg.events_distinct_keys),
        "events_total_views": int(events_agg.events_total_views),
        "mismatched_keys": int(mismatched_keys),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify Iceberg streaming table integrity and S3 checkpoint recovery state."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument(
        "--table",
        default="lakehouse.streaming.pageviews_hourly",
        help="Target Iceberg streaming table",
    )
    parser.add_argument(
        "--checkpoint-name",
        required=True,
        help="Subdirectory under s3a://<bucket>/checkpoints/stream_pageviews/",
    )
    parser.add_argument(
        "--recovery-seconds",
        type=float,
        default=0.0,
        help="Measured wall-clock recovery time in seconds after consumer kill",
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
        "--expected-keys",
        type=int,
        default=None,
        help="Expected distinct business keys from independent source ground truth",
    )
    parser.add_argument(
        "--expected-total-views",
        type=int,
        default=None,
        help="Expected sum(view_count) from independent source ground truth",
    )
    parser.add_argument(
        "--expected-distinct-hours",
        type=int,
        default=None,
        help="Expected distinct UTC event_hour count",
    )
    parser.add_argument(
        "--skip-checkpoint-parity",
        action="store_true",
        help="Do not fail if checkpoint offsets != commits",
    )
    parser.add_argument(
        "--events-table",
        default="",
        help="Optional durable streaming events table to reconcile authoritative source_version sums against --table",
    )
    parser.add_argument(
        "--completions-table",
        default="",
        help="Optional source completion manifest table for revision-ordered authoritative reconciliation",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-verify-streaming-recovery",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    events_reconciliation: dict[str, Any] | None = None
    try:
        df = spark.table(args.table)
        key_cols = ["event_hour", "language", "page_title"]
        if "platform" in df.columns:
            key_cols = ["event_hour", "language", "platform", "page_title"]

        row = df.agg(
            F.count("*").alias("total_rows"),
            F.countDistinct(*key_cols).alias("distinct_keys"),
            F.coalesce(F.sum("view_count"), F.lit(0)).alias("total_views"),
            F.countDistinct("event_hour").alias("distinct_hours"),
            F.min("batch_id").alias("min_batch_id"),
            F.max("batch_id").alias("max_batch_id"),
            F.countDistinct("batch_id").alias("distinct_batches"),
        ).collect()[0]

        if args.events_table:
            events_reconciliation = compute_events_reconciliation(
                spark=spark,
                target_table=args.table,
                events_table=args.events_table,
                key_cols=key_cols,
                completions_table=args.completions_table or None,
            )

        ckpt_scheme = "s3" if args.catalog_type == "glue" else "s3a"
        ckpt_root = f"{ckpt_scheme}://{args.bucket}/checkpoints/stream_pageviews/{args.checkpoint_name}"
        offset_ids = list_numeric_checkpoint_files(spark, f"{ckpt_root}/offsets")
        commit_ids = list_numeric_checkpoint_files(spark, f"{ckpt_root}/commits")
    finally:
        spark.stop()

    stats = {
        "total_rows": int(row.total_rows),
        "distinct_keys": int(row.distinct_keys),
        "total_views": int(row.total_views),
        "distinct_hours": int(row.distinct_hours),
    }
    duplicate_keys = stats["total_rows"] - stats["distinct_keys"]
    key_label = ", ".join(key_cols)

    print(f"\n### Streaming Failure Recovery Verification (`{args.checkpoint_name}`)\n")
    print("| Metric | Value |")
    print("| :--- | :--- |")
    print(f"| Target Table | `{args.table}` |")
    print(f"| Total Rows | {stats['total_rows']} |")
    print(f"| Distinct Keys `({key_label})` | {stats['distinct_keys']} |")
    print(f"| Duplicate Keys | {duplicate_keys} |")
    print(f"| Total Views | {stats['total_views']} |")
    print(f"| Distinct UTC Hours | {stats['distinct_hours']} |")
    print(f"| Batch ID Range | {row.min_batch_id}..{row.max_batch_id} ({int(row.distinct_batches)} distinct) |")
    print(f"| Checkpoint Offsets (`{args.checkpoint_name}`) | {offset_ids} |")
    print(f"| Checkpoint Commits (`{args.checkpoint_name}`) | {commit_ids} |")
    if events_reconciliation is not None:
        print(f"| Events Table | `{events_reconciliation['events_table']}` |")
        print(f"| Events Distinct Keys | {events_reconciliation['events_distinct_keys']} |")
        print(f"| Events Total Views | {events_reconciliation['events_total_views']} |")
        print(f"| Events Mismatched Keys | {events_reconciliation['mismatched_keys']} |")
    print(f"| Measured Recovery Seconds | {args.recovery_seconds:.2f}s |")

    failures = evaluate_recovery_assertions(
        stats=stats,
        offset_ids=offset_ids,
        commit_ids=commit_ids,
        expected_keys=args.expected_keys,
        expected_total_views=args.expected_total_views,
        expected_distinct_hours=args.expected_distinct_hours,
        require_offsets_match_commits=not args.skip_checkpoint_parity,
        events_reconciliation=events_reconciliation,
    )
    if failures:
        for reason in failures:
            logger.error("Verification FAILED: %s", reason)
        return 1
    logger.info("Verification PASSED (all ground-truth & checkpoint invariants satisfied)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
