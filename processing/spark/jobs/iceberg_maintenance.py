from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import sys
from typing import Any, Callable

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


def _parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _make_fs_helpers(
    spark: SparkSession | None, warehouse_root: str
) -> tuple[Callable[[str], str | None], Callable[[str], list[str]]]:
    is_uri = "://" in warehouse_root and spark is not None

    if not is_uri:
        def _local_read(uri: str) -> str | None:
            p = Path(uri)
            if not p.is_file():
                return None
            return p.read_text(encoding="utf-8")

        def _local_list(dir_uri: str) -> list[str]:
            d = Path(dir_uri)
            if not d.is_dir():
                return []
            return sorted(str(p) for p in d.iterdir() if p.is_file() and p.suffix == ".json")

        return _local_read, _local_list

    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()

    def _hadoop_read(uri: str) -> str | None:
        path = jvm.org.apache.hadoop.fs.Path(uri)
        fs = path.getFileSystem(hconf)
        if not fs.exists(path):
            return None
        stream = fs.open(path)
        try:
            return str(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
        finally:
            stream.close()

    def _hadoop_list(dir_uri: str) -> list[str]:
        path = jvm.org.apache.hadoop.fs.Path(dir_uri)
        fs = path.getFileSystem(hconf)
        if not fs.exists(path):
            return []
        entries: list[str] = []
        for status in fs.listStatus(path):
            if status.isFile():
                p_str = str(status.getPath().toString())
                if p_str.endswith(".json"):
                    entries.append(p_str)
        return sorted(entries)

    return _hadoop_read, _hadoop_list


def _extract_manifest_snapshots(manifest: dict[str, Any]) -> set[int]:
    snaps: set[int] = set()
    for meta in manifest.get("tables", {}).values():
        if isinstance(meta, dict):
            snap = meta.get("snapshot_id")
            if snap is not None:
                snaps.add(int(snap))
    return snaps


def read_pinned_manifest_snapshots(
    spark: SparkSession, warehouse_root: str, manifest_prefix: str = "manifests/gold"
) -> set[int]:
    """Read snapshot_ids referenced by `manifests/gold/latest.json` so maintenance never expires them."""
    reader, _ = _make_fs_helpers(spark, warehouse_root)
    uri = f"{warehouse_root.rstrip('/')}/{manifest_prefix.strip('/')}/latest.json"
    raw = reader(uri)
    if raw is None:
        return set()
    return _extract_manifest_snapshots(json.loads(raw))


def collect_protected_snapshots(
    spark: SparkSession | None,
    warehouse_root: str,
    manifest_prefix: str = "manifests/gold",
    pin_horizon_hours: int = 168,
    retain_committed_manifests: int = 10,
    now_utc: datetime | None = None,
    fs_reader: Callable[[str], str | None] | None = None,
    fs_lister: Callable[[str], list[str]] | None = None,
) -> dict[str, Any]:
    """Collect protected snapshot IDs and active writer/loader leases across all pin sources:

    1. `{warehouse_root}/{manifest_prefix}/latest.json`
    2. All committed manifests under `{warehouse_root}/{manifest_prefix}/*.json` within
       `pin_horizon_hours` OR among the latest `retain_committed_manifests`
    3. Active serving pin registry `{warehouse_root}/manifests/serving/active_pins.json`
    4. Active leases under `{warehouse_root}/locks/*.json`
    """
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    default_reader, default_lister = _make_fs_helpers(spark, warehouse_root)
    reader = fs_reader or default_reader
    lister = fs_lister or default_lister

    base = warehouse_root.rstrip("/")
    prefix = manifest_prefix.strip("/")
    protected_snapshots: set[int] = set()
    protected_manifest_count = 0
    serving_pin_count = 0

    # 1. latest.json
    latest_raw = reader(f"{base}/{prefix}/latest.json")
    if latest_raw is not None:
        try:
            latest_manifest = json.loads(latest_raw)
            protected_snapshots.update(_extract_manifest_snapshots(latest_manifest))
            protected_manifest_count += 1
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse latest.json manifest: %s", exc)

    # 2. All committed manifests in horizon or latest N
    horizon_cutoff = now - timedelta(hours=pin_horizon_hours)
    committed_manifests: list[tuple[datetime, str, dict[str, Any]]] = []
    for uri in lister(f"{base}/{prefix}"):
        if uri.rstrip("/").endswith("/latest.json") or uri == "latest.json":
            continue
        raw = reader(uri)
        if raw is None:
            continue
        try:
            manifest = json.loads(raw)
        except json.JSONDecodeError as exc:
            logger.warning("Skipping unreadable manifest %s: %s", uri, exc)
            continue
        status = manifest.get("status")
        if status is not None and status != "COMMITTED":
            continue
        pub_dt = _parse_iso_utc(manifest.get("published_at")) or datetime.min.replace(
            tzinfo=timezone.utc
        )
        committed_manifests.append((pub_dt, uri, manifest))

    committed_manifests.sort(key=lambda item: (item[0], item[1]), reverse=True)
    for idx, (pub_dt, _uri, manifest) in enumerate(committed_manifests):
        if idx < retain_committed_manifests or pub_dt >= horizon_cutoff:
            protected_snapshots.update(_extract_manifest_snapshots(manifest))
            protected_manifest_count += 1

    # 3. Active serving pin registry
    pins_raw = reader(f"{base}/manifests/serving/active_pins.json")
    if pins_raw is not None:
        try:
            pins_doc = json.loads(pins_raw)
            for gen in pins_doc.get("retained_generations", []):
                if not isinstance(gen, dict):
                    continue
                serving_pin_count += 1
                for snap in gen.get("snapshot_ids", {}).values():
                    if snap is not None:
                        protected_snapshots.add(int(snap))
        except json.JSONDecodeError as exc:
            logger.warning("Failed to parse active_pins.json: %s", exc)

    # 4. Active writer/loader leases under locks/*.json
    active_leases: list[dict[str, Any]] = []
    for lock_uri in lister(f"{base}/locks"):
        lock_raw = reader(lock_uri)
        if lock_raw is None:
            continue
        try:
            lease = json.loads(lock_raw)
        except json.JSONDecodeError as exc:
            logger.warning("Malformed lock file %s (%s); conservatively treating as active lease", lock_uri, exc)
            active_leases.append({"uri": lock_uri, "status": "HELD", "reason": "malformed"})
            continue
        if lease.get("status") == "HELD":
            exp_raw = lease.get("expires_at")
            exp_dt = _parse_iso_utc(exp_raw)
            if exp_raw is None or (exp_dt is not None and exp_dt > now):
                active_leases.append(lease)

    return {
        "snapshot_ids": protected_snapshots,
        "active_leases": active_leases,
        "has_active_lease": len(active_leases) > 0,
        "protected_manifest_count": protected_manifest_count,
        "serving_pin_count": serving_pin_count,
    }


def compute_expire_cutoff(
    now_utc: datetime,
    older_than_hours: int,
    min_pinned_committed_at: datetime | None,
    active_reader_max_age_hours: int = MIN_ORPHAN_GRACE_HOURS,
) -> datetime:
    """Compute a safe `expire_snapshots` cutoff strictly before any protected snapshot."""
    now = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
    effective_hours = max(older_than_hours, MIN_ORPHAN_GRACE_HOURS, active_reader_max_age_hours)
    cutoff_dt = now - timedelta(hours=effective_hours)
    if min_pinned_committed_at is not None:
        min_pinned_utc = (
            min_pinned_committed_at.replace(tzinfo=timezone.utc)
            if min_pinned_committed_at.tzinfo is None
            else min_pinned_committed_at.astimezone(timezone.utc)
        )
        safe_before_pinned = min_pinned_utc - timedelta(minutes=1)
        if safe_before_pinned < cutoff_dt:
            cutoff_dt = safe_before_pinned
    return cutoff_dt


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
    has_active_lease: bool = False,
    active_reader_max_age_hours: int = MIN_ORPHAN_GRACE_HOURS,
) -> dict[str, Any]:
    """Run metrics-aware Iceberg compaction, snapshot expiration, and orphan cleanup."""
    before = collect_table_file_stats(spark, table_name)
    logger.info("MAINTENANCE BEFORE %s: %s", table_name, before)

    if dry_run:
        return {
            "table": table_name,
            "dry_run": True,
            "has_active_lease": has_active_lease,
            "before": before,
            "after": before,
        }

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
        now_utc = datetime.now(timezone.utc)
        min_pinned = None
        if pinned_snapshots:
            pinned_csv = ",".join(str(s) for s in sorted(pinned_snapshots))
            min_pinned = spark.sql(
                f"SELECT min(committed_at) AS min_ts FROM {table_name}.snapshots WHERE snapshot_id IN ({pinned_csv})"
            ).collect()[0].min_ts
        cutoff_dt = compute_expire_cutoff(
            now_utc=now_utc,
            older_than_hours=older_than_hours,
            min_pinned_committed_at=min_pinned,
            active_reader_max_age_hours=active_reader_max_age_hours,
        )
        if min_pinned is not None:
            logger.info(
                "Using expire_snapshots cutoff for %s: %s (protecting %d snapshot(s))",
                table_name,
                cutoff_dt.isoformat(),
                len(pinned_snapshots),
            )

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

    skipped_orphans_reason: str | None = None
    if action in ("orphans", "all"):
        if has_active_lease:
            skipped_orphans_reason = "active_lease"
            logger.warning(
                "Skipping remove_orphan_files on %s because an active writer/loader lease is held",
                table_name,
            )
        else:
            effective_orphan_hours = max(
                older_than_hours, MIN_ORPHAN_GRACE_HOURS, active_reader_max_age_hours
            )
            orphan_cutoff = (
                datetime.now(timezone.utc) - timedelta(hours=effective_orphan_hours)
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
    result: dict[str, Any] = {
        "table": table_name,
        "dry_run": False,
        "before": before,
        "after": after,
    }
    if skipped_orphans_reason:
        result["skipped_orphans_reason"] = skipped_orphans_reason
    return result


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
        help="Grace period in hours before expiring snapshots or deleting orphan files (min 72h)",
    )
    parser.add_argument(
        "--retain-last-snapshots",
        type=int,
        default=10,
        help="Minimum number of recent snapshots to keep per table (min 5)",
    )
    parser.add_argument(
        "--pin-horizon-hours",
        type=int,
        default=168,
        help="Protect all committed Gold manifests published within this trailing window (hours)",
    )
    parser.add_argument(
        "--retain-committed-manifests",
        type=int,
        default=10,
        help="Minimum number of latest committed Gold manifests whose snapshots remain protected",
    )
    parser.add_argument(
        "--active-reader-max-age-hours",
        type=int,
        default=72,
        help="Minimum grace window (hours) protecting delayed dashboard/batch readers",
    )
    parser.add_argument("--dry-run", action="store_true", help="Report table file stats without mutating tables")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.retain_last_snapshots < MIN_RETAIN_SNAPSHOTS:
        logger.error("--retain-last-snapshots must be >= %d", MIN_RETAIN_SNAPSHOTS)
        return 2
    if args.action in ("expire", "orphans", "all"):
        if args.older_than_hours < MIN_ORPHAN_GRACE_HOURS:
            logger.error(
                "Refusing maintenance action=%s with --older-than-hours=%d (< %dh safety grace period)",
                args.action,
                args.older_than_hours,
                MIN_ORPHAN_GRACE_HOURS,
            )
            return 2
        if args.older_than_hours < args.active_reader_max_age_hours:
            logger.error(
                "Refusing maintenance action=%s with --older-than-hours=%d (< --active-reader-max-age-hours=%d)",
                args.action,
                args.older_than_hours,
                args.active_reader_max_age_hours,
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
        protected = collect_protected_snapshots(
            spark=spark,
            warehouse_root=warehouse_root,
            pin_horizon_hours=args.pin_horizon_hours,
            retain_committed_manifests=args.retain_committed_manifests,
        )
        pinned = protected["snapshot_ids"]
        logger.info(
            "Protecting %d snapshot(s) across %d manifest(s), %d serving pin(s), active_leases=%d",
            len(pinned),
            protected["protected_manifest_count"],
            protected["serving_pin_count"],
            len(protected["active_leases"]),
        )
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
                    has_active_lease=protected["has_active_lease"],
                    active_reader_max_age_hours=args.active_reader_max_age_hours,
                )
            )
        print(json.dumps({"results": results, "has_active_lease": protected["has_active_lease"]}, indent=2))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
