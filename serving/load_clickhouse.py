from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import sys
from typing import Any, Iterator
import uuid

import boto3
from botocore.exceptions import ClientError
import clickhouse_connect
import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

DEFAULT_BATCH_ROWS = 200_000

TABLE_SYNC_SPECS: tuple[tuple[str, str, str | None], ...] = (
    ("pageviews_daily", "gold_pageviews_daily", "total_views"),
    ("hourly_traffic_summary", "gold_hourly_traffic_summary", "total_views"),
    ("pageviews_hourly_top", "gold_pageviews_hourly_top", "hourly_views"),
    ("attention_bursts", "gold_attention_bursts", "hourly_views"),
)


def parse_utc_date(value: str) -> date:
    """Parse YYYY-MM-DD into a date object."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date format '{value}'. Expected YYYY-MM-DD."
        ) from exc


def get_iceberg_s3_properties(region: str) -> dict[str, str]:
    """Fetch fresh AWS credentials from boto3 session for PyIceberg FileIO."""
    session = boto3.Session(region_name=region)
    creds = session.get_credentials()
    if creds is None:
        raise RuntimeError("No AWS credentials found in environment, ~/.aws, or IMDSv2.")
    frozen = creds.get_frozen_credentials()
    props = {
        "s3.region": region,
        "s3.access-key-id": frozen.access_key,
        "s3.secret-access-key": frozen.secret_key,
    }
    if frozen.token:
        props["s3.session-token"] = frozen.token
    return props


def load_publication_manifest(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
    manifest_uri: str = "",
    manifest_prefix: str = "manifests/gold",
) -> dict[str, Any] | None:
    """Load a committed Gold publication manifest from local path or S3."""
    if manifest_uri:
        if manifest_uri.startswith(("s3://", "s3a://")):
            stripped = re.sub(r"^s3a?://", "", manifest_uri)
            m_bucket, _, m_key = stripped.partition("/")
            obj = s3_client.get_object(Bucket=m_bucket, Key=m_key)
            return json.loads(obj["Body"].read().decode("utf-8"))
        return json.loads(Path(manifest_uri).read_text(encoding="utf-8"))

    key = f"{warehouse_prefix.strip('/')}/{manifest_prefix.strip('/')}/latest.json"
    try:
        obj = s3_client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    manifest = json.loads(obj["Body"].read().decode("utf-8"))
    logger.info(
        "Loaded Gold publication manifest s3://%s/%s (run_id=%s status=%s)",
        bucket,
        key,
        manifest.get("run_id"),
        manifest.get("status"),
    )
    return manifest


def load_iceberg_static_table(
    s3_client,
    bucket: str,
    region: str,
    namespace: str,
    table: str,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    glue_client=None,
) -> StaticTable:
    """Resolve Iceberg metadata from HadoopCatalog or AWS Glue using fresh credentials."""
    if catalog_type == "glue":
        glue = glue_client or boto3.client("glue", region_name=region)
        resp = glue.get_table(DatabaseName=namespace, Name=table)
        metadata_uri = resp["Table"]["Parameters"]["metadata_location"]
    else:
        hint_key = f"{warehouse_prefix}/{namespace}/{table}/metadata/version-hint.text"
        hint_obj = s3_client.get_object(Bucket=bucket, Key=hint_key)
        version = hint_obj["Body"].read().decode("utf-8").strip()
        metadata_uri = (
            f"s3://{bucket}/{warehouse_prefix}/{namespace}/{table}/metadata/v{version}.metadata.json"
        )
    logger.info("Resolved Iceberg metadata (%s): %s", catalog_type, metadata_uri)
    return StaticTable.from_metadata(
        metadata_uri, properties=get_iceberg_s3_properties(region)
    )


def iter_dates(start_date: date, end_date: date) -> Iterator[date]:
    """Yield every UTC date in [start_date, end_date] inclusive."""
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def ensure_clickhouse_schema(ch_client, database: str = "wiki_obs") -> None:
    """Create daily-partitioned MergeTree serving tables & publication log if absent."""
    ch_client.command(f"CREATE DATABASE IF NOT EXISTS {database}")
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.gold_pageviews_daily (
            event_date         Date,
            language           LowCardinality(String),
            page_title         String,
            total_views        UInt64,
            desktop_views      UInt64,
            mobile_views       UInt64,
            active_hours       UInt16,
            peak_hourly_views  UInt64,
            daily_rank         UInt32,
            computed_at        DateTime64(3, 'UTC')
        )
        ENGINE = MergeTree()
        PARTITION BY event_date
        ORDER BY (language, event_date, daily_rank, page_title)
        """
    )
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.gold_attention_bursts (
            event_date               Date,
            event_hour               DateTime('UTC'),
            language                 LowCardinality(String),
            page_title               String,
            hourly_views             UInt64,
            baseline_mean            Float64,
            baseline_std             Float64,
            baseline_observed_hours  UInt16 DEFAULT 0,
            z_score                  Float64,
            growth_ratio             Float64,
            episode_id               UInt64,
            burst_duration_hours     UInt16,
            burst_active_hours       UInt16 DEFAULT 0,
            episode_count            UInt16,
            attention_type           LowCardinality(String),
            computed_at              DateTime64(3, 'UTC')
        )
        ENGINE = MergeTree()
        PARTITION BY event_date
        ORDER BY (language, attention_type, event_date, event_hour, page_title)
        """
    )
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.daily_traffic_summary (
            event_date     Date,
            language       LowCardinality(String),
            total_views    UInt64,
            desktop_views  UInt64,
            mobile_views   UInt64,
            page_count     UInt64
        )
        ENGINE = MergeTree()
        PARTITION BY event_date
        ORDER BY (event_date, language)
        """
    )
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.gold_hourly_traffic_summary (
            event_date     Date,
            event_hour     DateTime('UTC'),
            language       LowCardinality(String),
            total_views    UInt64,
            desktop_views  UInt64,
            mobile_views   UInt64,
            page_count     UInt64,
            computed_at    DateTime64(3, 'UTC')
        )
        ENGINE = MergeTree()
        PARTITION BY event_date
        ORDER BY (event_date, language, event_hour)
        """
    )
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.gold_pageviews_hourly_top (
            event_date     Date,
            event_hour     DateTime('UTC'),
            language       LowCardinality(String),
            page_title     String,
            hourly_views   UInt64,
            desktop_views  UInt64,
            mobile_views   UInt64,
            hourly_rank    UInt32,
            computed_at    DateTime64(3, 'UTC')
        )
        ENGINE = MergeTree()
        PARTITION BY event_date
        ORDER BY (language, event_date, event_hour, hourly_rank, page_title)
        """
    )
    ch_client.command(
        f"""
        CREATE TABLE IF NOT EXISTS {database}.publication_log (
            run_id          String,
            published_at    DateTime64(3, 'UTC'),
            start_date      Date,
            end_date        Date,
            status          LowCardinality(String),
            snapshots_json  String
        )
        ENGINE = MergeTree()
        ORDER BY (published_at, run_id)
        """
    )


def _normalize_burst_arrow_batch(batch_table: pa.Table) -> pa.Table:
    """Fill default columns when loading older Iceberg attention_bursts snapshots."""
    num_rows = batch_table.num_rows
    if "baseline_observed_hours" not in batch_table.column_names:
        batch_table = batch_table.append_column(
            "baseline_observed_hours", pa.array([0] * num_rows, type=pa.uint16())
        )
    if "burst_active_hours" not in batch_table.column_names:
        batch_table = batch_table.append_column(
            "burst_active_hours", pa.array([0] * num_rows, type=pa.uint16())
        )
    return batch_table


def _iter_arrow_chunks(
    table: StaticTable,
    day_str: str,
    snapshot_id: int | None,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> Iterator[pa.Table]:
    """Stream bounded-RAM Arrow tables for one day from PyIceberg."""
    scan = table.scan(
        row_filter=EqualTo("event_date", day_str),
        snapshot_id=snapshot_id,
    )
    reader = scan.to_arrow_batch_reader()
    buffered: list[pa.RecordBatch] = []
    buffered_rows = 0
    for rec_batch in reader:
        if rec_batch.num_rows == 0:
            continue
        buffered.append(rec_batch)
        buffered_rows += rec_batch.num_rows
        if buffered_rows >= batch_rows:
            yield pa.Table.from_batches(buffered)
            buffered = []
            buffered_rows = 0
    if buffered:
        yield pa.Table.from_batches(buffered)


def publish_day_batches_atomically(
    ch_client,
    database: str,
    ch_table_short: str,
    day: date,
    batches: Iterator[pa.Table],
    views_column: str | None = None,
    run_token: str | None = None,
) -> tuple[int, int]:
    """Load one UTC day into an isolated staging table, validate, and atomically swap partition.

    Handles empty days cleanly by dropping the target day partition instead of leaving stale rows.
    For `gold_pageviews_daily`, atomically rebuilds & swaps `daily_traffic_summary` for that day.
    """
    day_str = day.isoformat()
    token = run_token or uuid.uuid4().hex[:8]
    target_fqn = f"{database}.{ch_table_short}"
    stg_fqn = f"{database}._stg_{ch_table_short}_{token}"
    summary_fqn = f"{database}.daily_traffic_summary"
    summary_stg_fqn = f"{database}._stg_daily_traffic_summary_{token}"

    expected_rows = 0
    expected_views = 0

    ch_client.command(f"DROP TABLE IF EXISTS {stg_fqn}")
    ch_client.command(f"CREATE TABLE {stg_fqn} AS {target_fqn}")
    try:
        for batch_tbl in batches:
            if batch_tbl.num_rows == 0:
                continue
            if ch_table_short == "gold_attention_bursts":
                batch_tbl = _normalize_burst_arrow_batch(batch_tbl)
            expected_rows += batch_tbl.num_rows
            if views_column and views_column in batch_tbl.column_names:
                expected_views += int(
                    sum(v.as_py() or 0 for v in batch_tbl[views_column])
                )
            ch_client.insert_arrow(stg_fqn, batch_tbl)

        if expected_rows == 0:
            logger.info("Empty result for %s on %s -> dropping target partition cleanly", target_fqn, day_str)
            ch_client.command(f"ALTER TABLE {target_fqn} DROP PARTITION '{day_str}'")
            if ch_table_short == "gold_pageviews_daily":
                ch_client.command(f"ALTER TABLE {summary_fqn} DROP PARTITION '{day_str}'")
            return 0, 0

        if views_column:
            stg_row = ch_client.query(
                f"SELECT count(), coalesce(sum({views_column}), 0) FROM {stg_fqn}"
            ).first_row
            stg_rows, stg_views = int(stg_row[0]), int(stg_row[1])
            if stg_rows != expected_rows or stg_views != expected_views:
                raise RuntimeError(
                    f"Staging validation FAILED for {target_fqn} {day_str}: "
                    f"expected=({expected_rows}, {expected_views}) got=({stg_rows}, {stg_views})"
                )
        else:
            stg_rows = int(ch_client.query(f"SELECT count() FROM {stg_fqn}").first_row[0])
            if stg_rows != expected_rows:
                raise RuntimeError(
                    f"Staging row count mismatch for {target_fqn} {day_str}: "
                    f"expected={expected_rows} got={stg_rows}"
                )

        if ch_table_short == "gold_pageviews_daily":
            ch_client.command(f"DROP TABLE IF EXISTS {summary_stg_fqn}")
            ch_client.command(f"CREATE TABLE {summary_stg_fqn} AS {summary_fqn}")
            try:
                ch_client.command(
                    f"""
                    INSERT INTO {summary_stg_fqn}
                    SELECT
                        event_date,
                        language,
                        sum(total_views) AS total_views,
                        sum(desktop_views) AS desktop_views,
                        sum(mobile_views) AS mobile_views,
                        count() AS page_count
                    FROM {stg_fqn}
                    GROUP BY event_date, language
                    """
                )
                sum_views = int(
                    ch_client.query(
                        f"SELECT coalesce(sum(total_views), 0) FROM {summary_stg_fqn}"
                    ).first_row[0]
                )
                if sum_views != expected_views:
                    raise RuntimeError(
                        f"Summary reconciliation FAILED on {day_str}: "
                        f"daily={expected_views} summary={sum_views}"
                    )
                ch_client.command(
                    f"ALTER TABLE {target_fqn} REPLACE PARTITION '{day_str}' FROM {stg_fqn}"
                )
                ch_client.command(
                    f"ALTER TABLE {summary_fqn} REPLACE PARTITION '{day_str}' FROM {summary_stg_fqn}"
                )
            finally:
                ch_client.command(f"DROP TABLE IF EXISTS {summary_stg_fqn}")
        else:
            ch_client.command(
                f"ALTER TABLE {target_fqn} REPLACE PARTITION '{day_str}' FROM {stg_fqn}"
            )

        logger.info(
            "Published %d rows (views=%d) into %s partition %s atomically",
            expected_rows,
            expected_views,
            target_fqn,
            day_str,
        )
        return expected_rows, expected_views
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {stg_fqn}")


def sync_table(
    s3_client,
    ch_client,
    bucket: str,
    region: str,
    iceberg_table_name: str,
    ch_table_short: str,
    start_date: date,
    end_date: date,
    database: str = "wiki_obs",
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    snapshot_id: int | None = None,
    views_column: str | None = None,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> int:
    """Stream one Iceberg Gold table day-by-day into ClickHouse with atomic partition swaps."""
    total_rows = 0
    for day in iter_dates(start_date, end_date):
        # Reload StaticTable per day so STS/IMDS credentials are always refreshed on long backfills
        table = load_iceberg_static_table(
            s3_client,
            bucket,
            region,
            "gold",
            iceberg_table_name,
            catalog_type=catalog_type,
            warehouse_prefix=warehouse_prefix,
        )
        day_str = day.isoformat()
        chunks = _iter_arrow_chunks(
            table=table,
            day_str=day_str,
            snapshot_id=snapshot_id,
            batch_rows=batch_rows,
        )
        rows, _ = publish_day_batches_atomically(
            ch_client=ch_client,
            database=database,
            ch_table_short=ch_table_short,
            day=day,
            batches=chunks,
            views_column=views_column,
        )
        total_rows += rows
    return total_rows


def record_publication(
    ch_client,
    database: str,
    run_id: str,
    start_date: date,
    end_date: date,
    snapshots: dict[str, Any],
    status: str = "COMMITTED",
) -> None:
    """Append a committed publication record to ClickHouse `publication_log`."""
    ch_client.insert(
        f"{database}.publication_log",
        [
            [
                run_id,
                datetime.now(timezone.utc),
                start_date,
                end_date,
                status,
                json.dumps(snapshots, sort_keys=True),
            ]
        ],
        column_names=[
            "run_id",
            "published_at",
            "start_date",
            "end_date",
            "status",
            "snapshots_json",
        ],
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load Iceberg Gold tables from S3 into ClickHouse serving layer atomically."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--ch-host", default=os.getenv("CH_HOST", "clickhouse"), help="ClickHouse hostname")
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")), help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default=os.getenv("CH_USER", "wiki_obs"), help="ClickHouse username")
    parser.add_argument("--ch-password", default=os.getenv("CH_PASSWORD", ""), help="ClickHouse password")
    parser.add_argument("--database", default=os.getenv("CH_DB", "wiki_obs"), help="ClickHouse target database")
    parser.add_argument("--start-date", required=True, type=parse_utc_date, help="Start UTC date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, type=parse_utc_date, help="End UTC date inclusive (YYYY-MM-DD)")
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
        "--manifest-uri",
        default="",
        help="Explicit S3 or local path to a committed Gold publication manifest JSON",
    )
    parser.add_argument(
        "--require-manifest",
        action="store_true",
        help="Fail instead of reading unpinned latest catalog metadata if no Gold manifest exists",
    )
    parser.add_argument(
        "--ignore-manifest",
        action="store_true",
        help="Skip manifest lookup and load latest catalog snapshots directly",
    )
    parser.add_argument(
        "--batch-rows",
        type=int,
        default=DEFAULT_BATCH_ROWS,
        help="Maximum rows per Arrow batch streamed into ClickHouse staging (RAM bound)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2
    if args.batch_rows < 1:
        logger.error("--batch-rows must be >= 1")
        return 2

    s3_client = boto3.client("s3", region_name=args.region)
    ch_client = clickhouse_connect.get_client(
        host=args.ch_host,
        port=args.ch_port,
        username=args.ch_user,
        password=args.ch_password,
        database=args.database,
    )
    ensure_clickhouse_schema(ch_client, database=args.database)

    manifest = None
    if not args.ignore_manifest:
        manifest = load_publication_manifest(
            s3_client=s3_client,
            bucket=args.bucket,
            warehouse_prefix=args.warehouse_prefix,
            manifest_uri=args.manifest_uri,
        )
        if manifest is None and args.require_manifest:
            logger.error("No committed Gold publication manifest found (--require-manifest set).")
            return 1
        if manifest is not None and manifest.get("status") != "COMMITTED":
            logger.error("Refusing to load non-COMMITTED Gold manifest: status=%s", manifest.get("status"))
            return 1

    run_id = (
        manifest["run_id"]
        if manifest is not None
        else f"load-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )
    pinned_snapshots: dict[str, int | None] = {}
    counts: dict[str, int] = {}

    for iceberg_name, ch_short, views_col in TABLE_SYNC_SPECS:
        snap_id = None
        if manifest is not None:
            snap_id = manifest.get("tables", {}).get(iceberg_name, {}).get("snapshot_id")
        pinned_snapshots[iceberg_name] = snap_id
        counts[iceberg_name] = sync_table(
            s3_client=s3_client,
            ch_client=ch_client,
            bucket=args.bucket,
            region=args.region,
            iceberg_table_name=iceberg_name,
            ch_table_short=ch_short,
            start_date=args.start_date,
            end_date=args.end_date,
            database=args.database,
            catalog_type=args.catalog_type,
            warehouse_prefix=args.warehouse_prefix,
            snapshot_id=snap_id,
            views_column=views_col,
            batch_rows=args.batch_rows,
        )

    record_publication(
        ch_client=ch_client,
        database=args.database,
        run_id=run_id,
        start_date=args.start_date,
        end_date=args.end_date,
        snapshots=pinned_snapshots,
        status="COMMITTED",
    )

    logger.info(
        "SYNC COMPLETE run_id=%s daily_rows=%d hourly_summary_rows=%d hourly_top_rows=%d burst_rows=%d",
        run_id,
        counts["pageviews_daily"],
        counts["hourly_traffic_summary"],
        counts["pageviews_hourly_top"],
        counts["attention_bursts"],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
