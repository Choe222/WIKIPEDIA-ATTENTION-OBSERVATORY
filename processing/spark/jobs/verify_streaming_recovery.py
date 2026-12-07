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
    return failures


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
    print(f"| Measured Recovery Seconds | {args.recovery_seconds:.2f}s |")

    failures = evaluate_recovery_assertions(
        stats=stats,
        offset_ids=offset_ids,
        commit_ids=commit_ids,
        expected_keys=args.expected_keys,
        expected_total_views=args.expected_total_views,
        expected_distinct_hours=args.expected_distinct_hours,
        require_offsets_match_commits=not args.skip_checkpoint_parity,
    )
    if failures:
        for reason in failures:
            logger.error("Verification FAILED: %s", reason)
        return 1
    logger.info("Verification PASSED (all ground-truth & checkpoint invariants satisfied)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
