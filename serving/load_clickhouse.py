import argparse
import logging
import sys
from datetime import date, datetime

import boto3
import clickhouse_connect
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual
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
    s3_client, bucket: str, region: str, namespace: str, table: str
) -> StaticTable:
    """Resolve the latest HadoopCatalog metadata file via version-hint.text."""
    hint_key = f"iceberg-warehouse/{namespace}/{table}/metadata/version-hint.text"
    hint_obj = s3_client.get_object(Bucket=bucket, Key=hint_key)
    version = hint_obj["Body"].read().decode("utf-8").strip()
    metadata_uri = (
        f"s3://{bucket}/iceberg-warehouse/{namespace}/{table}/metadata/v{version}.metadata.json"
    )
    logger.info("Resolved latest Iceberg metadata: %s", metadata_uri)
    return StaticTable.from_metadata(
        metadata_uri, properties=get_iceberg_s3_properties(region)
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
) -> int:
    """Read an Iceberg Gold table slice as Arrow and bulk-insert into ClickHouse."""
    table = load_iceberg_static_table(
        s3_client, bucket, region, "gold", iceberg_table_name
    )
    row_filter = And(
        GreaterThanOrEqual("event_date", start_date.isoformat()),
        LessThanOrEqual("event_date", end_date.isoformat()),
    )
    arrow_tbl = table.scan(row_filter=row_filter).to_arrow()
    row_count = arrow_tbl.num_rows

    if row_count == 0:
        logger.warning("No rows found in gold.%s for %s..%s", iceberg_table_name, start_date, end_date)
        return 0

    ch_client.command(
        f"DELETE FROM {ch_table_name} WHERE event_date >= '{start_date}' AND event_date <= '{end_date}'"
    )
    if ch_table_name == "wiki_obs.gold_pageviews_daily":
        ch_client.command(
            f"DELETE FROM wiki_obs.daily_traffic_summary WHERE event_date >= '{start_date}' AND event_date <= '{end_date}'"
        )

    ch_client.insert_arrow(ch_table_name, arrow_tbl)
    logger.info("Loaded %d rows into %s", row_count, ch_table_name)
    return row_count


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

    daily_rows = sync_table(
        s3_client,
        ch_client,
        args.bucket,
        args.region,
        "pageviews_daily",
        "wiki_obs.gold_pageviews_daily",
        args.start_date,
        args.end_date,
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
    )
    logger.info("SYNC COMPLETE daily_rows=%d burst_rows=%d", daily_rows, burst_rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
