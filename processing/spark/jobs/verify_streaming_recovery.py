from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession, functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def create_spark_session(bucket: str, region: str, app_name: str) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg and S3A."""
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
        .getOrCreate()
    )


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


def parse_args() -> argparse.Namespace:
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
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-verify-streaming-recovery",
    )
    try:
        df = spark.table(args.table)
        stats = df.agg(
            F.count("*").alias("total_rows"),
            F.countDistinct("event_hour", "language", "page_title").alias("distinct_keys"),
            F.coalesce(F.sum("view_count"), F.lit(0)).alias("total_views"),
            F.countDistinct("event_hour").alias("distinct_hours"),
            F.min("batch_id").alias("min_batch_id"),
            F.max("batch_id").alias("max_batch_id"),
            F.countDistinct("batch_id").alias("distinct_batches"),
        ).collect()[0]

        ckpt_root = f"s3a://{args.bucket}/checkpoints/stream_pageviews/{args.checkpoint_name}"
        offset_ids = list_numeric_checkpoint_files(spark, f"{ckpt_root}/offsets")
        commit_ids = list_numeric_checkpoint_files(spark, f"{ckpt_root}/commits")
    finally:
        spark.stop()

    total_rows = int(stats.total_rows)
    distinct_keys = int(stats.distinct_keys)
    duplicate_keys = total_rows - distinct_keys

    print(f"\n### Streaming Failure Recovery Verification (`{args.checkpoint_name}`)\n")
    print("| Metric | Value |")
    print("| :--- | :--- |")
    print(f"| Target Table | `{args.table}` |")
    print(f"| Total Rows | {total_rows} |")
    print(f"| Distinct Keys `(event_hour, language, page_title)` | {distinct_keys} |")
    print(f"| Duplicate Keys | {duplicate_keys} |")
    print(f"| Total Views | {int(stats.total_views)} |")
    print(f"| Distinct UTC Hours | {int(stats.distinct_hours)} |")
    print(f"| Batch ID Range | {stats.min_batch_id}..{stats.max_batch_id} ({int(stats.distinct_batches)} distinct) |")
    print(f"| Checkpoint Offsets (`{args.checkpoint_name}`) | {offset_ids} |")
    print(f"| Checkpoint Commits (`{args.checkpoint_name}`) | {commit_ids} |")
    print(f"| Measured Recovery Seconds | {args.recovery_seconds:.2f}s |")

    if total_rows == 0 or duplicate_keys > 0:
        logger.error(
            "Verification FAILED: total_rows=%d duplicate_keys=%d",
            total_rows,
            duplicate_keys,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
