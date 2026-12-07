from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
import sys
from typing import Any

from pyspark.sql import SparkSession

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

DEFAULT_TABLES = (
    "lakehouse.silver.pageviews_hourly",
    "lakehouse.gold.pageviews_daily",
    "lakehouse.gold.hourly_traffic_summary",
    "lakehouse.gold.pageviews_hourly_top",
    "lakehouse.gold.attention_bursts",
)
MIN_ORPHAN_GRACE_HOURS = 72
MIN_RETAIN_SNAPSHOTS = 5


def create_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    warehouse_uri: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Iceberg catalog maintenance procedures."""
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


def read_pinned_manifest_snapshots(
    spark: SparkSession, warehouse_root: str, manifest_prefix: str = "manifests/gold"
) -> set[int]:
    """Read snapshot_ids referenced by `manifests/gold/latest.json` so maintenance never expires them."""
    uri = f"{warehouse_root.rstrip('/')}/{manifest_prefix.strip('/')}/latest.json"
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hconf)
    if not fs.exists(path):
        return set()
    stream = fs.open(path)
    try:
        raw = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    finally:
        stream.close()
    manifest = json.loads(raw)
    pinned: set[int] = set()
    for meta in manifest.get("tables", {}).values():
        snap = meta.get("snapshot_id")
        if snap is not None:
            pinned.add(int(snap))
    return pinned


def collect_table_file_stats(spark: SparkSession, table_name: str) -> dict[str, Any]:
    """Measure Iceberg data file count, total bytes, average file MB, and snapshot count."""
    files_row = spark.sql(
        f"""
        SELECT
            count(*) AS file_count,
            coalesce(sum(file_size_in_bytes), 0) AS total_bytes,
            coalesce(avg(file_size_in_bytes), 0) AS avg_bytes
        FROM {table_name}.files
        """
    ).collect()[0]
    snap_count = spark.sql(f"SELECT count(*) AS cnt FROM {table_name}.snapshots").collect()[0].cnt
    return {
        "file_count": int(files_row.file_count),
        "total_mb": round(float(files_row.total_bytes) / (1024 * 1024), 2),
        "avg_file_mb": round(float(files_row.avg_bytes) / (1024 * 1024), 2),
        "snapshot_count": int(snap_count),
    }


def maintain_table(
    spark: SparkSession,
    table_name: str,
    action: str,
    target_file_size_mb: int,
    older_than_hours: int,
    retain_last_snapshots: int,
    pinned_snapshots: set[int],
    dry_run: bool = False,
) -> dict[str, Any]:
    """Run metrics-aware Iceberg compaction, snapshot expiration, and orphan cleanup."""
    before = collect_table_file_stats(spark, table_name)
    logger.info("MAINTENANCE BEFORE %s: %s", table_name, before)

    if dry_run:
        return {"table": table_name, "dry_run": True, "before": before, "after": before}

    if action in ("compact", "all"):
        target_bytes = target_file_size_mb * 1024 * 1024
        spark.sql(
            f"""
            CALL lakehouse.system.rewrite_data_files(
                table => '{table_name}',
                options => map('target-file-size-bytes', '{target_bytes}')
            )
            """
        ).collect()

    if action in ("expire", "all"):
        # Compute safe expiration cutoff that never touches any snapshot referenced in latest.json
        cutoff_dt = datetime.now(timezone.utc) - timedelta(hours=older_than_hours)
        if pinned_snapshots:
            pinned_csv = ",".join(str(s) for s in sorted(pinned_snapshots))
            min_pinned = spark.sql(
                f"SELECT min(committed_at) AS min_ts FROM {table_name}.snapshots WHERE snapshot_id IN ({pinned_csv})"
            ).collect()[0].min_ts
            if min_pinned is not None:
                min_pinned_utc = (
                    min_pinned.replace(tzinfo=timezone.utc)
                    if min_pinned.tzinfo is None
                    else min_pinned.astimezone(timezone.utc)
                )
                safe_before_pinned = min_pinned_utc - timedelta(minutes=1)
                if safe_before_pinned < cutoff_dt:
                    logger.info(
                        "Clamping expire_snapshots cutoff for %s to %s to protect pinned publication snapshot",
                        table_name,
                        safe_before_pinned.isoformat(),
                    )
                    cutoff_dt = safe_before_pinned

        cutoff_str = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(
            f"""
            CALL lakehouse.system.expire_snapshots(
                table => '{table_name}',
                older_than => TIMESTAMP '{cutoff_str}',
                retain_last => {retain_last_snapshots}
            )
            """
        ).collect()

    if action in ("orphans", "all"):
        orphan_cutoff = (
            datetime.now(timezone.utc) - timedelta(hours=older_than_hours)
        ).strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(
            f"""
            CALL lakehouse.system.remove_orphan_files(
                table => '{table_name}',
                older_than => TIMESTAMP '{orphan_cutoff}'
            )
            """
        ).collect()

    after = collect_table_file_stats(spark, table_name)
    logger.info("MAINTENANCE AFTER  %s: %s", table_name, after)
    return {"table": table_name, "dry_run": False, "before": before, "after": after}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Safe metrics-driven Apache Iceberg table maintenance (compact, expire, orphans)."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument(
        "--catalog-type",
        choices=["hadoop", "glue"],
        default="hadoop",
        help="Iceberg catalog backend",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default="iceberg-warehouse",
        help="S3 prefix for the Iceberg warehouse root",
    )
    parser.add_argument(
        "--tables",
        default=",".join(DEFAULT_TABLES),
        help="Comma-separated Iceberg table names to maintain",
    )
    parser.add_argument(
        "--action",
        choices=["compact", "expire", "orphans", "all"],
        default="all",
        help="Maintenance procedure(s) to execute",
    )
    parser.add_argument(
        "--target-file-size-mb",
        type=int,
        default=128,
        help="Target Parquet file size in MB during compaction",
    )
    parser.add_argument(
        "--older-than-hours",
        type=int,
        default=168,
        help="Grace period in hours before expiring snapshots or deleting orphan files (min 72h for orphans)",
    )
    parser.add_argument(
        "--retain-last-snapshots",
        type=int,
        default=10,
        help="Minimum number of recent snapshots to keep per table (min 5)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report table file stats without mutating tables")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.retain_last_snapshots < MIN_RETAIN_SNAPSHOTS:
        logger.error("--retain-last-snapshots must be >= %d", MIN_RETAIN_SNAPSHOTS)
        return 2
    if args.action in ("orphans", "all") and args.older_than_hours < MIN_ORPHAN_GRACE_HOURS:
        logger.error(
            "Refusing orphan cleanup with --older-than-hours=%d (< %dh safety grace period)",
            args.older_than_hours,
            MIN_ORPHAN_GRACE_HOURS,
        )
        return 2

    scheme = "s3" if args.catalog_type == "glue" else "s3a"
    warehouse_root = f"{scheme}://{args.bucket}/{args.warehouse_prefix}"
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-iceberg-maintenance",
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
        warehouse_uri=warehouse_root,
    )
    try:
        pinned = read_pinned_manifest_snapshots(spark, warehouse_root)
        logger.info("Protecting %d pinned publication snapshot(s): %s", len(pinned), sorted(pinned))
        results = []
        for tbl in tables:
            if not spark.catalog.tableExists(tbl):
                logger.warning("Skipping non-existent table: %s", tbl)
                continue
            results.append(
                maintain_table(
                    spark=spark,
                    table_name=tbl,
                    action=args.action,
                    target_file_size_mb=args.target_file_size_mb,
                    older_than_hours=args.older_than_hours,
                    retain_last_snapshots=args.retain_last_snapshots,
                    pinned_snapshots=pinned,
                    dry_run=args.dry_run,
                )
            )
        print(json.dumps({"results": results}, indent=2))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
