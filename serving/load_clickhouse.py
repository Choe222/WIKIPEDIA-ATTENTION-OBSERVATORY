import argparse
import logging
import sys
from datetime import date, datetime, timedelta
from typing import Iterator

import boto3
import clickhouse_connect
from pyiceberg.expressions import EqualTo
from pyiceberg.table import StaticTable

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


def get_iceberg_s3_properties(region: str) -> dict[str, str]:
    """Extract active AWS credentials from boto3 session for PyIceberg FileIO."""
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
    """Resolve the latest Iceberg metadata file from HadoopCatalog or AWS Glue Catalog."""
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
    logger.info("Resolved latest Iceberg metadata (%s): %s", catalog_type, metadata_uri)
    return StaticTable.from_metadata(
        metadata_uri, properties=get_iceberg_s3_properties(region)
    )


def iter_dates(start_date: date, end_date: date) -> Iterator[date]:
    """Yield every UTC date in [start_date, end_date] inclusive."""
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def ensure_clickhouse_tables(ch_client) -> None:
    """Create hourly serving tables if running against an existing ClickHouse volume."""
    ch_client.command(
        """
        CREATE TABLE IF NOT EXISTS wiki_obs.gold_hourly_traffic_summary (
            event_date     Date,
            event_hour     DateTime('UTC'),
            language       LowCardinality(String),
            total_views    UInt64,
            desktop_views  UInt64,
            mobile_views   UInt64,
            page_count     UInt64,
            computed_at    DateTime64(3, 'UTC')
        )
        ENGINE = ReplacingMergeTree(computed_at)
        PARTITION BY toYYYYMM(event_date)
        ORDER BY (event_date, language, event_hour)
        """
    )
    ch_client.command(
        """
        CREATE TABLE IF NOT EXISTS wiki_obs.gold_pageviews_hourly_top (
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
        ENGINE = ReplacingMergeTree(computed_at)
        PARTITION BY toYYYYMM(event_date)
        ORDER BY (language, event_date, event_hour, hourly_rank, page_title)
        """
    )


def sync_table(
    s3_client,
    ch_client,
    bucket: str,
    region: str,
    iceberg_table_name: str,
    ch_table_name: str,
    start_date: date,
    end_date: date,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
) -> int:
    """Read an Iceberg Gold table day-by-day as Arrow and bulk-insert into ClickHouse."""
    table = load_iceberg_static_table(
        s3_client,
        bucket,
        region,
        "gold",
        iceberg_table_name,
        catalog_type=catalog_type,
        warehouse_prefix=warehouse_prefix,
    )
    total_rows = 0

    for day in iter_dates(start_date, end_date):
        day_str = day.isoformat()
        arrow_tbl = table.scan(row_filter=EqualTo("event_date", day_str)).to_arrow()
        row_count = arrow_tbl.num_rows

        if row_count == 0:
            logger.warning("No rows found in gold.%s for %s", iceberg_table_name, day_str)
            continue

        ch_client.command(
            f"DELETE FROM {ch_table_name} WHERE event_date = '{day_str}'"
        )
        if ch_table_name == "wiki_obs.gold_pageviews_daily":
            ch_client.command(
                f"DELETE FROM wiki_obs.daily_traffic_summary WHERE event_date = '{day_str}'"
            )

        ch_client.insert_arrow(ch_table_name, arrow_tbl)
        total_rows += row_count
        logger.info("Loaded %d rows into %s for %s", row_count, ch_table_name, day_str)

    return total_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load Iceberg Gold tables from S3 into ClickHouse serving layer."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--ch-host", default="clickhouse", help="ClickHouse hostname")
    parser.add_argument("--ch-port", type=int, default=8123, help="ClickHouse HTTP port")
    parser.add_argument("--ch-user", default="wiki_obs", help="ClickHouse username")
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
        help="S3 prefix for HadoopCatalog warehouse root",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.end_date < args.start_date:
        logger.error("--end-date must be greater than or equal to --start-date")
        return 2

    s3_client = boto3.client("s3", region_name=args.region)
    ch_client = clickhouse_connect.get_client(
        host=args.ch_host, port=args.ch_port, username=args.ch_user, database="wiki_obs"
    )
    ensure_clickhouse_tables(ch_client)

    daily_rows = sync_table(
        s3_client,
        ch_client,
        args.bucket,
        args.region,
        "pageviews_daily",
        "wiki_obs.gold_pageviews_daily",
        args.start_date,
        args.end_date,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    hourly_summary_rows = sync_table(
        s3_client,
        ch_client,
        args.bucket,
        args.region,
        "hourly_traffic_summary",
        "wiki_obs.gold_hourly_traffic_summary",
        args.start_date,
        args.end_date,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    hourly_top_rows = sync_table(
        s3_client,
        ch_client,
        args.bucket,
        args.region,
        "pageviews_hourly_top",
        "wiki_obs.gold_pageviews_hourly_top",
        args.start_date,
        args.end_date,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    burst_rows = sync_table(
        s3_client,
        ch_client,
        args.bucket,
        args.region,
        "attention_bursts",
        "wiki_obs.gold_attention_bursts",
        args.start_date,
        args.end_date,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    logger.info(
        "SYNC COMPLETE daily_rows=%d hourly_summary_rows=%d hourly_top_rows=%d burst_rows=%d",
        daily_rows,
        hourly_summary_rows,
        hourly_top_rows,
        burst_rows,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
