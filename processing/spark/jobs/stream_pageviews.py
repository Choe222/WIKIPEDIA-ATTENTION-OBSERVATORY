from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import random
import re
import sys
import time
from typing import Any, Callable, TypeVar
import uuid

try:
    from pyspark import StorageLevel
except ImportError:
    StorageLevel = None  # type: ignore[assignment]
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

try:
    from processing.common.normalization import (
        EMPTY_CANONICAL_CHECKSUM,
        build_versioned_line_id,
        compute_source_version,
    )
except ImportError:  # Standalone single-file EMR Serverless submit fallback
    EMPTY_CANONICAL_CHECKSUM = "0" * 64

    def compute_source_version(payload_digest_or_etag: str) -> str:
        raw = str(payload_digest_or_etag).strip().strip('"').strip("'")
        if not raw:
            raise ValueError("payload_digest_or_etag must be a non-empty string")
        if raw.lower().startswith("sha256:"):
            digest = raw.split(":", 1)[1].strip().lower()
            if not digest:
                raise ValueError("sha256: source version must include a non-empty digest")
            return f"sha256:{digest[:12]}"
        if re.fullmatch(r"[0-9a-fA-F]{64}", raw):
            return f"sha256:{raw[:12].lower()}"
        return raw.replace("|", "-")

    def build_versioned_line_id(event_hour_iso: str, source_version: str, line_no: int) -> str:
        if not event_hour_iso or not source_version or line_no < 0:
            raise ValueError("Invalid arguments for build_versioned_line_id")
        return f"{event_hour_iso}|{source_version}|{line_no}"


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

_T = TypeVar("_T")

STREAM_CHECKPOINT_VERSION = 2
CHECKPOINT_VERSION_FILENAME = "_wiki_obs_checkpoint_version.json"
DEFAULT_EVENTS_TABLE = "lakehouse.streaming.pageview_events"
DEFAULT_COMPLETIONS_TABLE = "lakehouse.streaming.source_completions"
DEFAULT_SOURCE_STATUS_TABLE = "lakehouse.streaming.source_status"
DEFAULT_RECONCILE_JOURNAL_TABLE = "lakehouse.streaming.reconcile_journal"
DEFAULT_STREAM_HOURLY_SUMMARY_TABLE = "lakehouse.streaming.hourly_traffic_summary"
DEFAULT_STREAM_HOURLY_TOP_TABLE = "lakehouse.streaming.pageviews_hourly_top"

STREAM_TBLPROPERTIES: dict[str, str] = {
    "format-version": "2",
    "write.format.default": "parquet",
    "write.parquet.compression-codec": "zstd",
    "write.delete.mode": "copy-on-write",
    "write.update.mode": "copy-on-write",
    "write.merge.mode": "copy-on-write",
}

_TIMESTAMP_TYPES = {"timestamp", "timestamp_ntz"}
_DATE_TYPES = {"date"}
_STRING_TYPES = {"string"}
_INTEGRAL_TYPES = {"bigint", "long", "int", "integer", "smallint", "short", "tinyint", "byte"}
_BOOLEAN_TYPES = {"boolean", "bool"}

_CONCURRENCY_ERROR_MARKERS: tuple[str, ...] = (
    "CommitFailedException",
    "ValidationException",
    "concurrent",
    "Cannot commit",
    "branch main has changed",
    "Found conflicting files",
    "Failed to commit",
)


class IncompatibleStreamingSchemaError(RuntimeError):
    """Raised when an existing streaming Iceberg table has incompatible types or missing keys."""


class IncompatibleCheckpointError(RuntimeError):
    """Raised when a streaming checkpoint directory belongs to an incompatible/legacy version."""


class MetricsListener(StreamingQueryListener):
    """Log micro-batch throughput, watermark, state store, and late-event drop metrics."""

    def onQueryStarted(self, event):
        logger.info("STREAM STARTED id=%s run_id=%s", event.id, event.runId)

    def onQueryProgress(self, event):
        p = event.progress
        watermark = p.eventTime.get("watermark", "n/a") if p.eventTime else "n/a"
        dropped_late = sum(
            int(op.numRowsDroppedByWatermark or 0) for op in (p.stateOperators or [])
        )
        state_rows = sum(int(op.numRowsTotal or 0) for op in (p.stateOperators or []))
        logger.info(
            "STREAM METRICS batch=%s input_rows=%s input_rps=%.1f processed_rps=%.1f "
            "duration_ms=%s watermark=%s state_rows=%d dropped_late=%d",
            p.batchId,
            p.numInputRows,
            p.inputRowsPerSecond or 0.0,
            p.processedRowsPerSecond or 0.0,
            p.batchDuration,
            watermark,
            state_rows,
            dropped_late,
        )

    def onQueryTerminated(self, event):
        logger.info("STREAM TERMINATED id=%s exception=%s", event.id, event.exception)


def create_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    shuffle_partitions: int = 8,
    catalog_type: str = "hadoop",
    warehouse_prefix: str = "iceberg-warehouse",
    warehouse_uri: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Iceberg (Hadoop S3A or AWS Glue) and streaming."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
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
                .config("spark.hadoop.fs.s3a.fast.upload", "true")
            )
    return builder.getOrCreate()


def _is_iceberg_concurrency_conflict(exc: BaseException) -> bool:
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        text = f"{type(cur).__name__}: {cur}".lower()
        if any(marker.lower() in text for marker in _CONCURRENCY_ERROR_MARKERS):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


def run_with_iceberg_retry(
    fn: Callable[[], _T],
    max_retries: int = 3,
    base_delay: float = 0.5,
) -> _T:
    """Execute an Iceberg operation with bounded jittered backoff on commit conflicts."""
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as exc:
            if attempt >= max_retries or not _is_iceberg_concurrency_conflict(exc):
                raise
            delay = base_delay * (2**attempt) + random.uniform(0.0, 0.25)
            logger.warning(
                "Iceberg commit conflict on attempt %d/%d (%s); retrying in %.2fs",
                attempt + 1,
                max_retries + 1,
                type(exc).__name__,
                delay,
            )
            time.sleep(delay)
            attempt += 1


def _field_type_name(data_type: Any) -> str:
    if hasattr(data_type, "simpleString"):
        return str(data_type.simpleString()).lower()
    if hasattr(data_type, "typeName"):
        return str(data_type.typeName()).lower()
    return str(data_type).lower()


def validate_streaming_table_schema(
    table_name: str,
    schema: Any,
    required_types: dict[str, set[str]],
    optional_types: dict[str, set[str]] | None = None,
) -> dict[str, str]:
    """Validate an existing Iceberg streaming table schema before any mutation.

    Returns a mapping `{col_name: normalized_type_name}` or raises
    `IncompatibleStreamingSchemaError` if mandatory keys are missing or types conflict.
    """
    fields = {f.name: _field_type_name(f.dataType) for f in schema.fields}
    for col_name, allowed in required_types.items():
        if col_name not in fields:
            raise IncompatibleStreamingSchemaError(
                f"Table {table_name} is missing mandatory column '{col_name}'"
            )
        if fields[col_name] not in allowed:
            raise IncompatibleStreamingSchemaError(
                f"Table {table_name} has incompatible type '{fields[col_name]}' for column "
                f"'{col_name}' (expected one of {sorted(allowed)})"
            )
    for col_name, allowed in (optional_types or {}).items():
        if col_name in fields and fields[col_name] not in allowed:
            raise IncompatibleStreamingSchemaError(
                f"Table {table_name} has incompatible type '{fields[col_name]}' for column "
                f"'{col_name}' (expected one of {sorted(allowed)})"
            )
    return fields


def _tblproperties_sql(props: dict[str, str]) -> str:
    return ",\n            ".join(f"'{k}' = '{v}'" for k, v in props.items())


def ensure_streaming_events_table(
    spark: SparkSession, events_table_name: str = DEFAULT_EVENTS_TABLE
) -> None:
    """Ensure the durable Iceberg streaming event log table exists and has compatible schema."""
    parts = events_table_name.split(".")
    namespace = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    required_cols = {
        "event_hour": _TIMESTAMP_TYPES,
        "source_version": _STRING_TYPES,
        "source_emitted_at": _TIMESTAMP_TYPES,
        "line_id": _STRING_TYPES,
        "language": _STRING_TYPES,
        "platform": _STRING_TYPES,
        "page_title": _STRING_TYPES,
        "view_count": _INTEGRAL_TYPES,
    }
    optional_cols = {
        "source_key": _STRING_TYPES,
        "source_revision": _INTEGRAL_TYPES,
        "coverage_scope": _STRING_TYPES,
        "batch_id": _INTEGRAL_TYPES,
        "updated_at": _TIMESTAMP_TYPES,
    }
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)

    if spark.catalog.tableExists(events_table_name):
        schema = spark.table(events_table_name).schema
        fields = validate_streaming_table_schema(
            events_table_name, schema, required_cols, optional_cols
        )
        if "source_key" not in fields:
            spark.sql(f"ALTER TABLE {events_table_name} ADD COLUMNS (source_key STRING)")
        if "source_revision" not in fields:
            spark.sql(f"ALTER TABLE {events_table_name} ADD COLUMNS (source_revision BIGINT)")
        if "coverage_scope" not in fields:
            spark.sql(f"ALTER TABLE {events_table_name} ADD COLUMNS (coverage_scope STRING)")
        if "batch_id" not in fields:
            spark.sql(f"ALTER TABLE {events_table_name} ADD COLUMNS (batch_id BIGINT)")
        if "updated_at" not in fields:
            spark.sql(f"ALTER TABLE {events_table_name} ADD COLUMNS (updated_at TIMESTAMP)")
        spark.sql(f"ALTER TABLE {events_table_name} SET TBLPROPERTIES ({props_sql})")
        return

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {events_table_name} (
            event_hour        TIMESTAMP,
            source_key        STRING,
            source_version    STRING,
            source_revision   BIGINT,
            source_emitted_at TIMESTAMP,
            line_id           STRING,
            language          STRING,
            platform          STRING,
            page_title        STRING,
            view_count        BIGINT,
            coverage_scope    STRING,
            batch_id          BIGINT,
            updated_at        TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_hour), language)
        TBLPROPERTIES (
            {props_sql}
        )
        """
    )
    spark.sql(f"ALTER TABLE {events_table_name} SET TBLPROPERTIES ({props_sql})")


def ensure_streaming_completions_table(
    spark: SparkSession, completions_table_name: str = DEFAULT_COMPLETIONS_TABLE
) -> None:
    """Ensure the Iceberg source completion manifest table exists and has compatible schema."""
    parts = completions_table_name.split(".")
    namespace = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    required_cols = {
        "event_hour": _TIMESTAMP_TYPES,
        "source_key": _STRING_TYPES,
        "source_version": _STRING_TYPES,
        "source_revision": _INTEGRAL_TYPES,
        "expected_record_count": _INTEGRAL_TYPES,
        "expected_total_views": _INTEGRAL_TYPES,
        "canonical_checksum": _STRING_TYPES,
        "coverage_scope": _STRING_TYPES,
    }
    optional_cols = {
        "max_events": _INTEGRAL_TYPES,
        "emitted_at": _TIMESTAMP_TYPES,
        "batch_id": _INTEGRAL_TYPES,
        "updated_at": _TIMESTAMP_TYPES,
    }
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)

    if spark.catalog.tableExists(completions_table_name):
        schema = spark.table(completions_table_name).schema
        validate_streaming_table_schema(
            completions_table_name, schema, required_cols, optional_cols
        )
        spark.sql(f"ALTER TABLE {completions_table_name} SET TBLPROPERTIES ({props_sql})")
        return

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {completions_table_name} (
            event_hour            TIMESTAMP,
            source_key            STRING,
            source_version        STRING,
            source_revision       BIGINT,
            expected_record_count BIGINT,
            expected_total_views  BIGINT,
            canonical_checksum    STRING,
            coverage_scope        STRING,
            max_events            BIGINT,
            emitted_at            TIMESTAMP,
            batch_id              BIGINT,
            updated_at            TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_hour))
        TBLPROPERTIES (
            {props_sql}
        )
        """
    )
    spark.sql(f"ALTER TABLE {completions_table_name} SET TBLPROPERTIES ({props_sql})")


def ensure_streaming_source_status_table(
    spark: SparkSession, source_status_table_name: str = DEFAULT_SOURCE_STATUS_TABLE
) -> None:
    """Ensure the Iceberg per-hour source completion status table exists."""
    parts = source_status_table_name.split(".")
    namespace = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    required_cols = {
        "event_hour": _TIMESTAMP_TYPES,
        "source_version": _STRING_TYPES,
        "source_key": _STRING_TYPES,
        "source_revision": _INTEGRAL_TYPES,
        "status": _STRING_TYPES,
        "coverage_scope": _STRING_TYPES,
        "is_authoritative": _BOOLEAN_TYPES,
        "expected_record_count": _INTEGRAL_TYPES,
        "observed_record_count": _INTEGRAL_TYPES,
        "expected_total_views": _INTEGRAL_TYPES,
        "observed_total_views": _INTEGRAL_TYPES,
        "expected_checksum": _STRING_TYPES,
        "observed_checksum": _STRING_TYPES,
    }
    optional_cols = {
        "updated_at": _TIMESTAMP_TYPES,
    }
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)

    if spark.catalog.tableExists(source_status_table_name):
        schema = spark.table(source_status_table_name).schema
        validate_streaming_table_schema(
            source_status_table_name, schema, required_cols, optional_cols
        )
        spark.sql(f"ALTER TABLE {source_status_table_name} SET TBLPROPERTIES ({props_sql})")
        return

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {source_status_table_name} (
            event_hour            TIMESTAMP,
            source_version        STRING,
            source_key            STRING,
            source_revision       BIGINT,
            status                STRING,
            coverage_scope        STRING,
            is_authoritative      BOOLEAN,
            expected_record_count BIGINT,
            observed_record_count BIGINT,
            expected_total_views  BIGINT,
            observed_total_views  BIGINT,
            expected_checksum     STRING,
            observed_checksum     STRING,
            updated_at            TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_hour))
        TBLPROPERTIES (
            {props_sql}
        )
        """
    )
    spark.sql(f"ALTER TABLE {source_status_table_name} SET TBLPROPERTIES ({props_sql})")


def ensure_reconcile_journal_table(
    spark: SparkSession, journal_table_name: str = DEFAULT_RECONCILE_JOURNAL_TABLE
) -> None:
    """Ensure the durable Iceberg reconciliation journal table exists."""
    parts = journal_table_name.split(".")
    namespace = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    required_cols = {
        "event_hour": _TIMESTAMP_TYPES,
        "stage": _STRING_TYPES,
        "batch_id": _INTEGRAL_TYPES,
    }
    optional_cols = {
        "updated_at": _TIMESTAMP_TYPES,
    }
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)

    if spark.catalog.tableExists(journal_table_name):
        schema = spark.table(journal_table_name).schema
        validate_streaming_table_schema(
            journal_table_name, schema, required_cols, optional_cols
        )
        spark.sql(f"ALTER TABLE {journal_table_name} SET TBLPROPERTIES ({props_sql})")
        return

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {journal_table_name} (
            event_hour TIMESTAMP,
            stage      STRING,
            batch_id   BIGINT,
            updated_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_hour))
        TBLPROPERTIES (
            {props_sql}
        )
        """
    )
    spark.sql(f"ALTER TABLE {journal_table_name} SET TBLPROPERTIES ({props_sql})")


def ensure_stream_serving_tables(
    spark: SparkSession,
    hourly_summary_table: str = DEFAULT_STREAM_HOURLY_SUMMARY_TABLE,
    hourly_top_table: str = DEFAULT_STREAM_HOURLY_TOP_TABLE,
) -> None:
    """Create or validate Iceberg stream serving tables matching Gold hourly schema."""
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)
    for tbl in (hourly_summary_table, hourly_top_table):
        parts = tbl.split(".")
        ns = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")

    if spark.catalog.tableExists(hourly_summary_table):
        validate_streaming_table_schema(
            hourly_summary_table,
            spark.table(hourly_summary_table).schema,
            {
                "event_date": _DATE_TYPES,
                "event_hour": _TIMESTAMP_TYPES,
                "language": _STRING_TYPES,
                "total_views": _INTEGRAL_TYPES,
                "desktop_views": _INTEGRAL_TYPES,
                "mobile_views": _INTEGRAL_TYPES,
                "page_count": _INTEGRAL_TYPES,
            },
            {"computed_at": _TIMESTAMP_TYPES},
        )
        spark.sql(f"ALTER TABLE {hourly_summary_table} SET TBLPROPERTIES ({props_sql})")
    else:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {hourly_summary_table} (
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
                {props_sql}
            )
            """
        )
        spark.sql(f"ALTER TABLE {hourly_summary_table} SET TBLPROPERTIES ({props_sql})")

    if spark.catalog.tableExists(hourly_top_table):
        validate_streaming_table_schema(
            hourly_top_table,
            spark.table(hourly_top_table).schema,
            {
                "event_date": _DATE_TYPES,
                "event_hour": _TIMESTAMP_TYPES,
                "language": _STRING_TYPES,
                "page_title": _STRING_TYPES,
                "hourly_views": _INTEGRAL_TYPES,
                "desktop_views": _INTEGRAL_TYPES,
                "mobile_views": _INTEGRAL_TYPES,
                "hourly_rank": _INTEGRAL_TYPES,
            },
            {"computed_at": _TIMESTAMP_TYPES},
        )
        spark.sql(f"ALTER TABLE {hourly_top_table} SET TBLPROPERTIES ({props_sql})")
    else:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {hourly_top_table} (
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
                {props_sql}
            )
            """
        )
        spark.sql(f"ALTER TABLE {hourly_top_table} SET TBLPROPERTIES ({props_sql})")


def ensure_streaming_table(
    spark: SparkSession,
    table_name: str,
    events_table_name: str | None = None,
    completions_table_name: str | None = None,
    source_status_table_name: str | None = None,
    reconcile_journal_table_name: str | None = None,
    hourly_summary_table: str | None = None,
    hourly_top_table: str | None = None,
) -> None:
    """Validate/migrate the target streaming Iceberg table (and optional companion tables)."""
    parts = table_name.split(".")
    namespace = ".".join(parts[:-1]) if len(parts) >= 2 else "lakehouse.streaming"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    required_cols = {
        "event_hour": _TIMESTAMP_TYPES,
        "language": _STRING_TYPES,
        "page_title": _STRING_TYPES,
        "view_count": _INTEGRAL_TYPES,
    }
    optional_cols = {
        "platform": _STRING_TYPES,
        "batch_id": _INTEGRAL_TYPES,
        "updated_at": _TIMESTAMP_TYPES,
    }
    props_sql = _tblproperties_sql(STREAM_TBLPROPERTIES)

    if spark.catalog.tableExists(table_name):
        schema = spark.table(table_name).schema
        fields = validate_streaming_table_schema(
            table_name, schema, required_cols, optional_cols
        )
        if "platform" not in fields:
            logger.info("Evolving %s: adding missing 'platform' column and backfilling 'unknown'", table_name)
            spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS (platform STRING)")
            spark.sql(f"UPDATE {table_name} SET platform = 'unknown' WHERE platform IS NULL")
        if "batch_id" not in fields:
            spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS (batch_id BIGINT)")
        if "updated_at" not in fields:
            spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS (updated_at TIMESTAMP)")
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({props_sql})")
    else:
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                event_hour   TIMESTAMP,
                language     STRING,
                platform     STRING,
                page_title   STRING,
                view_count   BIGINT,
                batch_id     BIGINT,
                updated_at   TIMESTAMP
            )
            USING iceberg
            PARTITIONED BY (days(event_hour), language)
            TBLPROPERTIES (
                {props_sql}
            )
            """
        )
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({props_sql})")

    if events_table_name:
        ensure_streaming_events_table(spark, events_table_name)
    if completions_table_name:
        ensure_streaming_completions_table(spark, completions_table_name)
    if source_status_table_name:
        ensure_streaming_source_status_table(spark, source_status_table_name)
    if reconcile_journal_table_name:
        ensure_reconcile_journal_table(spark, reconcile_journal_table_name)
    if hourly_summary_table and hourly_top_table:
        ensure_stream_serving_tables(spark, hourly_summary_table, hourly_top_table)


def check_checkpoint_version_state(
    has_legacy_state: bool,
    metadata_raw: str | None,
    expected_version: int = STREAM_CHECKPOINT_VERSION,
) -> dict[str, Any]:
    """Validate checkpoint metadata state without side effects (unit-testable helper)."""
    if metadata_raw is not None:
        try:
            meta = json.loads(metadata_raw)
        except json.JSONDecodeError as exc:
            raise IncompatibleCheckpointError(
                f"Corrupt checkpoint version metadata ({exc}); pass a new --checkpoint-name."
            ) from exc
        found_version = meta.get("checkpoint_version")
        if found_version != expected_version:
            raise IncompatibleCheckpointError(
                f"Checkpoint version mismatch: found={found_version!r}, expected={expected_version}. "
                "Pass a new --checkpoint-name to avoid reusing an incompatible state store."
            )
        return {"action": "reuse", "checkpoint_version": expected_version}

    if has_legacy_state:
        raise IncompatibleCheckpointError(
            f"Legacy unversioned checkpoint detected (missing {CHECKPOINT_VERSION_FILENAME}, "
            f"expected checkpoint_version={expected_version}). Pass a new --checkpoint-name "
            "to start cleanly without reusing incompatible v1 state."
        )
    return {"action": "init", "checkpoint_version": expected_version}


def validate_or_init_checkpoint_version(
    spark: SparkSession | None,
    checkpoint_path: str,
    expected_version: int = STREAM_CHECKPOINT_VERSION,
) -> dict[str, Any]:
    """Fail fast on legacy/mismatched checkpoints; initialize version metadata for new checkpoints."""
    base = checkpoint_path.rstrip("/")
    meta_uri = f"{base}/{CHECKPOINT_VERSION_FILENAME}"
    state_markers = ("offsets", "commits", "state", "metadata")

    if "://" not in base or spark is None:
        root = Path(base)
        meta_path = root / CHECKPOINT_VERSION_FILENAME
        metadata_raw = meta_path.read_text(encoding="utf-8") if meta_path.exists() else None
        has_legacy_state = any((root / m).exists() for m in state_markers)
        decision = check_checkpoint_version_state(
            has_legacy_state=has_legacy_state,
            metadata_raw=metadata_raw,
            expected_version=expected_version,
        )
        if decision["action"] == "init":
            root.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(
                {
                    "schema_version": 1,
                    "checkpoint_version": expected_version,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                },
                indent=2,
                sort_keys=True,
            )
            tmp = meta_path.with_name(f".{meta_path.name}.{uuid.uuid4().hex}.tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(meta_path)
        return decision

    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    meta_hadoop_path = jvm.org.apache.hadoop.fs.Path(meta_uri)
    fs = meta_hadoop_path.getFileSystem(hconf)

    metadata_raw: str | None = None
    if fs.exists(meta_hadoop_path):
        stream = fs.open(meta_hadoop_path)
        try:
            metadata_raw = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
        finally:
            stream.close()

    has_legacy_state = any(
        fs.exists(jvm.org.apache.hadoop.fs.Path(f"{base}/{m}")) for m in state_markers
    )
    decision = check_checkpoint_version_state(
        has_legacy_state=has_legacy_state,
        metadata_raw=metadata_raw,
        expected_version=expected_version,
    )
    if decision["action"] == "init":
        parent = meta_hadoop_path.getParent()
        if parent is not None and not fs.exists(parent):
            fs.mkdirs(parent)
        payload = json.dumps(
            {
                "schema_version": 1,
                "checkpoint_version": expected_version,
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
            sort_keys=True,
        )
        out = fs.create(meta_hadoop_path, True)
        try:
            out.write(payload.encode("utf-8"))
        finally:
            out.close()
    return decision


def _normalize_batch_events(
    batch_df: DataFrame, batch_id: int, batch_ts: datetime | None = None
) -> DataFrame:
    cols = set(batch_df.columns)
    ts_val = batch_ts or datetime.now(timezone.utc)
    ts_lit = F.lit(ts_val).cast("timestamp")

    df = batch_df
    if "record_type" in cols:
        df = df.filter(
            F.coalesce(F.lower(F.trim(F.col("record_type"))), F.lit("data")) == F.lit("data")
        )

    source_ver_expr = (
        F.coalesce(
            F.when(F.length(F.trim(F.col("source_version"))) > 0, F.trim(F.col("source_version"))),
            F.lit("legacy-unknown"),
        )
        if "source_version" in cols
        else F.lit("legacy-unknown")
    )
    source_key_expr = (
        F.coalesce(F.trim(F.col("source_key")), F.lit(""))
        if "source_key" in cols
        else F.lit("")
    )
    source_rev_expr = (
        F.coalesce(F.col("source_revision").cast("bigint"), F.lit(1).cast("bigint"))
        if "source_revision" in cols
        else F.lit(1).cast("bigint")
    )
    coverage_scope_expr = (
        F.coalesce(
            F.when(F.length(F.trim(F.col("coverage_scope"))) > 0, F.lower(F.trim(F.col("coverage_scope")))),
            F.lit("full"),
        )
        if "coverage_scope" in cols
        else F.lit("full")
    )
    source_emitted_candidates = []
    if "source_emitted_at" in cols:
        source_emitted_candidates.append(F.to_timestamp(F.col("source_emitted_at")))
    if "emitted_at" in cols:
        source_emitted_candidates.append(F.to_timestamp(F.col("emitted_at")))
    source_emitted_candidates.append(ts_lit)

    line_id_candidates = []
    if "line_id" in cols:
        line_id_candidates.append(
            F.when(F.length(F.trim(F.col("line_id"))) > 0, F.trim(F.col("line_id")))
        )
    if "dedup_key" in cols:
        line_id_candidates.append(
            F.when(F.length(F.trim(F.col("dedup_key"))) > 0, F.trim(F.col("dedup_key")))
        )
    line_id_candidates.append(
        F.concat_ws(
            "|",
            F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
            source_ver_expr,
            F.col("language"),
            F.col("platform"),
            F.col("page_title"),
        )
    )

    return (
        df.withColumn("source_key", source_key_expr)
        .withColumn("source_version", source_ver_expr)
        .withColumn("source_revision", source_rev_expr)
        .withColumn("source_emitted_at", F.coalesce(*source_emitted_candidates))
        .withColumn("line_id", F.coalesce(*line_id_candidates))
        .withColumn("coverage_scope", coverage_scope_expr)
        .withColumn("batch_id", F.lit(int(batch_id)).cast("bigint"))
        .withColumn("updated_at", ts_lit)
        .filter(
            F.col("event_hour").isNotNull()
            & F.col("source_version").isNotNull()
            & F.col("line_id").isNotNull()
            & F.col("language").isNotNull()
            & F.col("platform").isNotNull()
            & F.col("page_title").isNotNull()
            & (F.col("view_count") > 0)
        )
        .select(
            "event_hour",
            "source_key",
            "source_version",
            "source_revision",
            "source_emitted_at",
            "line_id",
            "language",
            "platform",
            "page_title",
            "view_count",
            "coverage_scope",
            "batch_id",
            "updated_at",
        )
        .dropDuplicates(["event_hour", "source_version", "line_id"])
    )


def _normalize_batch_completions(
    batch_df: DataFrame, batch_id: int, batch_ts: datetime | None = None
) -> DataFrame | None:
    cols = set(batch_df.columns)
    if "record_type" not in cols or "expected_record_count" not in cols:
        return None
    ts_val = batch_ts or datetime.now(timezone.utc)
    ts_lit = F.lit(ts_val).cast("timestamp")

    source_key_expr = (
        F.coalesce(F.trim(F.col("source_key")), F.lit(""))
        if "source_key" in cols
        else F.lit("")
    )
    source_rev_expr = (
        F.coalesce(F.col("source_revision").cast("bigint"), F.lit(1).cast("bigint"))
        if "source_revision" in cols
        else F.lit(1).cast("bigint")
    )
    coverage_scope_expr = (
        F.coalesce(
            F.when(F.length(F.trim(F.col("coverage_scope"))) > 0, F.lower(F.trim(F.col("coverage_scope")))),
            F.lit("full"),
        )
        if "coverage_scope" in cols
        else F.lit("full")
    )
    max_events_expr = (
        F.coalesce(F.col("max_events").cast("bigint"), F.lit(0).cast("bigint"))
        if "max_events" in cols
        else F.lit(0).cast("bigint")
    )
    emitted_at_expr = (
        F.coalesce(F.to_timestamp(F.col("emitted_at")), ts_lit)
        if "emitted_at" in cols
        else ts_lit
    )

    comp_win = Window.partitionBy("event_hour", "source_version", "source_revision").orderBy(
        F.col("emitted_at").desc()
    )
    return (
        batch_df.filter(
            F.lower(F.trim(F.col("record_type"))) == F.lit("completion")
        )
        .withColumn("source_key", source_key_expr)
        .withColumn("source_version", F.trim(F.col("source_version")))
        .withColumn("source_revision", source_rev_expr)
        .withColumn("expected_record_count", F.col("expected_record_count").cast("bigint"))
        .withColumn("expected_total_views", F.col("expected_total_views").cast("bigint"))
        .withColumn("canonical_checksum", F.lower(F.trim(F.col("canonical_checksum"))))
        .withColumn("coverage_scope", coverage_scope_expr)
        .withColumn("max_events", max_events_expr)
        .withColumn("emitted_at", emitted_at_expr)
        .withColumn("batch_id", F.lit(int(batch_id)).cast("bigint"))
        .withColumn("updated_at", ts_lit)
        .filter(
            F.col("event_hour").isNotNull()
            & F.col("source_version").isNotNull()
            & F.col("expected_record_count").isNotNull()
            & F.col("expected_total_views").isNotNull()
            & F.col("canonical_checksum").isNotNull()
        )
        .withColumn("_rn", F.row_number().over(comp_win))
        .filter(F.col("_rn") == 1)
        .select(
            "event_hour",
            "source_key",
            "source_version",
            "source_revision",
            "expected_record_count",
            "expected_total_views",
            "canonical_checksum",
            "coverage_scope",
            "max_events",
            "emitted_at",
            "batch_id",
            "updated_at",
        )
    )


def compute_spark_canonical_checksum(
    events_df: DataFrame,
    group_cols: tuple[str, ...] = ("event_hour", "source_version"),
) -> DataFrame:
    """Compute distributed record count, view sum, and order-independent XOR SHA-256 checksum."""
    hashed = events_df.withColumn(
        "_row_sha256",
        F.sha2(
            F.concat_ws(
                "|",
                F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
                F.col("source_version"),
                F.col("line_id"),
                F.col("language"),
                F.col("platform"),
                F.col("page_title"),
                F.col("view_count").cast("string"),
            ),
            256,
        ),
    )
    slice_exprs = [
        F.expr(
            f"lpad(lower(hex(coalesce(bit_xor(cast(conv(substr(_row_sha256, {pos}, 8), 16, 10) as bigint)), 0L))), 8, '0')"
        )
        for pos in (1, 9, 17, 25, 33, 41, 49, 57)
    ]
    return hashed.groupBy(*group_cols).agg(
        F.count("*").cast("bigint").alias("observed_record_count"),
        F.coalesce(F.sum("view_count"), F.lit(0)).cast("bigint").alias("observed_total_views"),
        F.concat(*slice_exprs).alias("observed_checksum"),
    )


def _truncate_utc_hours(hours_raw: list[Any]) -> list[datetime]:
    return sorted(
        {
            (
                h.replace(tzinfo=timezone.utc)
                if h.tzinfo is None
                else h.astimezone(timezone.utc)
            ).replace(minute=0, second=0, microsecond=0)
            for h in hours_raw
            if h is not None
        }
    )


def _format_hour_literals_sql(hours: list[datetime]) -> str:
    return ", ".join(f"TIMESTAMP '{h.strftime('%Y-%m-%d %H:%M:%S')}'" for h in hours)


def _upsert_reconcile_journal(
    spark: SparkSession,
    journal_table_name: str,
    hours: list[datetime],
    stage: str,
    batch_id: int,
    batch_ts: datetime,
    max_retries: int = 3,
) -> None:
    if not hours:
        return
    schema = T.StructType(
        [
            T.StructField("event_hour", T.TimestampType(), False),
            T.StructField("stage", T.StringType(), False),
            T.StructField("batch_id", T.LongType(), False),
            T.StructField("updated_at", T.TimestampType(), False),
        ]
    )
    rows = [(h, stage, int(batch_id), batch_ts) for h in hours]
    journal_df = spark.createDataFrame(rows, schema=schema)
    view = f"_stream_journal_stage_{uuid.uuid4().hex}"
    journal_df.createOrReplaceTempView(view)
    try:
        sql = f"""
        MERGE INTO {journal_table_name} AS target
        USING {view} AS source
        ON target.event_hour = source.event_hour
        WHEN MATCHED THEN UPDATE SET
            target.stage = source.stage,
            target.batch_id = source.batch_id,
            target.updated_at = source.updated_at
        WHEN NOT MATCHED THEN INSERT (
            event_hour, stage, batch_id, updated_at
        ) VALUES (
            source.event_hour, source.stage, source.batch_id, source.updated_at
        )
        """
        run_with_iceberg_retry(lambda: spark.sql(sql), max_retries=max_retries)
    finally:
        spark.catalog.dropTempView(view)


def _latest_iceberg_snapshot_id(spark: SparkSession, table_name: str) -> int | None:
    try:
        rows = spark.sql(
            f"SELECT snapshot_id FROM {table_name}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
        if rows:
            return int(rows[0].snapshot_id)
    except Exception:
        return None
    return None


def _write_json_text_atomic(spark: SparkSession, uri: str, content: str) -> None:
    if "://" not in uri or uri.startswith("file://"):
        local_path = Path(uri[len("file://"):] if uri.startswith("file://") else uri)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = local_path.with_name(f".{local_path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(content, encoding="utf-8")
        tmp.replace(local_path)
        return

    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    target_path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = target_path.getFileSystem(hconf)
    parent = target_path.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)
    tmp_uri = f"{uri}.{uuid.uuid4().hex}.tmp"
    tmp_path = jvm.org.apache.hadoop.fs.Path(tmp_uri)
    out = fs.create(tmp_path, True)
    try:
        out.write(content.encode("utf-8"))
    finally:
        out.close()
    if fs.exists(target_path):
        fs.delete(target_path, False)
    if not fs.rename(tmp_path, target_path):
        raise RuntimeError(f"Failed atomic rename from {tmp_uri} to {uri}")


def update_stream_serving_outputs(
    spark: SparkSession,
    *,
    auth_nonempty_hours: list[datetime],
    auth_empty_hours: list[datetime],
    table_name: str,
    hourly_summary_table: str,
    hourly_top_table: str,
    source_status_table_name: str | None = DEFAULT_SOURCE_STATUS_TABLE,
    stream_manifest_dir: str | None = None,
    session_id: str = "default",
    top_n: int = 100,
    batch_id: int = 0,
    batch_ts: datetime | None = None,
    max_retries: int = 3,
) -> str | None:
    """Compute in-stream serving aggregates for touched authoritative hours and commit Stream Manifest v1."""
    ts_val = batch_ts or datetime.now(timezone.utc)
    ts_lit = F.lit(ts_val).cast("timestamp")

    nonempty = _truncate_utc_hours(auth_nonempty_hours)
    empty = _truncate_utc_hours(auth_empty_hours)

    if nonempty:
        for tbl_to_refresh in (table_name,):
            if hasattr(spark, "catalog") and hasattr(spark.catalog, "refreshTable"):
                try:
                    spark.catalog.refreshTable(tbl_to_refresh)
                except Exception:
                    pass
        nonempty_sql = _format_hour_literals_sql(nonempty)
        per_page = (
            spark.table(table_name)
            .filter(F.col("event_hour").isin(*[F.lit(h) for h in nonempty]))
            .groupBy("event_hour", "language", "page_title")
            .agg(
                F.sum("view_count").alias("hourly_views"),
                F.sum(
                    F.when(F.col("platform") == F.lit("desktop"), F.col("view_count")).otherwise(F.lit(0))
                ).alias("desktop_views"),
                F.sum(
                    F.when(F.col("platform") == F.lit("mobile"), F.col("view_count")).otherwise(F.lit(0))
                ).alias("mobile_views"),
            )
            .withColumn("event_date", F.to_date("event_hour"))
        )

        summary_df = (
            per_page.groupBy("event_date", "event_hour", "language")
            .agg(
                F.sum("hourly_views").cast("bigint").alias("total_views"),
                F.sum("desktop_views").cast("bigint").alias("desktop_views"),
                F.sum("mobile_views").cast("bigint").alias("mobile_views"),
                F.count("*").cast("bigint").alias("page_count"),
            )
            .withColumn("computed_at", ts_lit)
        )
        rank_win = Window.partitionBy("event_hour", "language").orderBy(
            F.col("hourly_views").desc(), F.col("page_title").asc()
        )
        top_df = (
            per_page.withColumn("hourly_rank", F.row_number().over(rank_win).cast("int"))
            .filter(F.col("hourly_rank") <= F.lit(int(top_n)))
            .withColumn("computed_at", ts_lit)
            .select(
                "event_date",
                "event_hour",
                "language",
                "page_title",
                "hourly_views",
                "desktop_views",
                "mobile_views",
                "hourly_rank",
                "computed_at",
            )
        )

        sum_view = f"_stream_srv_sum_{uuid.uuid4().hex}"
        summary_df.createOrReplaceTempView(sum_view)
        try:
            sum_merge_sql = f"""
            MERGE INTO {hourly_summary_table} AS target
            USING {sum_view} AS source
            ON target.event_hour = source.event_hour
               AND target.language = source.language
            WHEN MATCHED THEN UPDATE SET
                target.event_date = source.event_date,
                target.total_views = source.total_views,
                target.desktop_views = source.desktop_views,
                target.mobile_views = source.mobile_views,
                target.page_count = source.page_count,
                target.computed_at = source.computed_at
            WHEN NOT MATCHED THEN INSERT (
                event_date, event_hour, language, total_views, desktop_views,
                mobile_views, page_count, computed_at
            ) VALUES (
                source.event_date, source.event_hour, source.language, source.total_views,
                source.desktop_views, source.mobile_views, source.page_count, source.computed_at
            )
            WHEN NOT MATCHED BY SOURCE
                AND target.event_hour IN ({nonempty_sql})
                THEN DELETE
            """
            run_with_iceberg_retry(lambda: spark.sql(sum_merge_sql), max_retries=max_retries)
        finally:
            spark.catalog.dropTempView(sum_view)

        top_view = f"_stream_srv_top_{uuid.uuid4().hex}"
        top_df.createOrReplaceTempView(top_view)
        try:
            top_merge_sql = f"""
            MERGE INTO {hourly_top_table} AS target
            USING {top_view} AS source
            ON target.event_hour = source.event_hour
               AND target.language = source.language
               AND target.page_title = source.page_title
            WHEN MATCHED THEN UPDATE SET
                target.event_date = source.event_date,
                target.hourly_views = source.hourly_views,
                target.desktop_views = source.desktop_views,
                target.mobile_views = source.mobile_views,
                target.hourly_rank = source.hourly_rank,
                target.computed_at = source.computed_at
            WHEN NOT MATCHED THEN INSERT (
                event_date, event_hour, language, page_title, hourly_views,
                desktop_views, mobile_views, hourly_rank, computed_at
            ) VALUES (
                source.event_date, source.event_hour, source.language, source.page_title,
                source.hourly_views, source.desktop_views, source.mobile_views,
                source.hourly_rank, source.computed_at
            )
            WHEN NOT MATCHED BY SOURCE
                AND target.event_hour IN ({nonempty_sql})
                THEN DELETE
            """
            run_with_iceberg_retry(lambda: spark.sql(top_merge_sql), max_retries=max_retries)
        finally:
            spark.catalog.dropTempView(top_view)

    if empty:
        empty_sql = _format_hour_literals_sql(empty)
        run_with_iceberg_retry(
            lambda: spark.sql(f"DELETE FROM {hourly_summary_table} WHERE event_hour IN ({empty_sql})"),
            max_retries=max_retries,
        )
        run_with_iceberg_retry(
            lambda: spark.sql(f"DELETE FROM {hourly_top_table} WHERE event_hour IN ({empty_sql})"),
            max_retries=max_retries,
        )

    if not stream_manifest_dir:
        return None

    summary_snap = _latest_iceberg_snapshot_id(spark, hourly_summary_table)
    top_snap = _latest_iceberg_snapshot_id(spark, hourly_top_table)
    if summary_snap is None or top_snap is None:
        logger.info("Deferring stream manifest commit until serving tables have initial snapshots")
        return None
    target_snap = _latest_iceberg_snapshot_id(spark, table_name)

    status_rows = []
    if source_status_table_name and spark.catalog.tableExists(source_status_table_name):
        status_rows = spark.table(source_status_table_name).collect()

    source_versions: dict[str, dict[str, Any]] = {}
    hour_states: dict[str, dict[str, Any]] = {}
    any_subset = False
    complete_hours_dt: list[datetime] = []
    zero_view_hours = 0

    for r in status_rows:
        dt = r.event_hour.replace(tzinfo=timezone.utc) if r.event_hour.tzinfo is None else r.event_hour.astimezone(timezone.utc)
        hr_iso = dt.strftime("%Y-%m-%dT%H:00:00Z")
        entry = {
            "source_version": r.source_version,
            "source_revision": int(r.source_revision),
            "status": r.status,
            "coverage_scope": r.coverage_scope,
            "is_authoritative": bool(r.is_authoritative),
            "expected_record_count": int(r.expected_record_count),
            "observed_record_count": int(r.observed_record_count),
        }
        prev = hour_states.get(hr_iso)
        if prev is None or entry["is_authoritative"] or (
            not prev["is_authoritative"] and entry["source_revision"] >= prev["source_revision"]
        ):
            hour_states[hr_iso] = entry

    for hr_iso, entry in sorted(hour_states.items()):
        source_versions[hr_iso] = entry
        if entry["coverage_scope"] == "subset":
            any_subset = True
        if entry["status"] == "COMPLETE":
            dt = datetime.strptime(hr_iso, "%Y-%m-%dT%H:00:00Z").replace(tzinfo=timezone.utc)
            complete_hours_dt.append(dt)
            if entry["expected_record_count"] == 0:
                zero_view_hours += 1

    complete_count = len(complete_hours_dt)
    in_progress_count = sum(1 for e in hour_states.values() if e["status"] != "COMPLETE")
    expected_hours = len(hour_states)
    if complete_hours_dt:
        start_hr = min(complete_hours_dt).strftime("%Y-%m-%dT%H:00:00Z")
        end_hr = max(complete_hours_dt).strftime("%Y-%m-%dT%H:00:00Z")
        cutoff_hr = end_hr
    else:
        start_hr = ""
        end_hr = ""
        cutoff_hr = ts_val.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0).strftime(
            "%Y-%m-%dT%H:00:00Z"
        )

    catalog_impl = spark.conf.get("spark.sql.catalog.lakehouse.catalog-impl", "")
    catalog_type = "glue" if "glue" in catalog_impl.lower() else "hadoop"
    warehouse_root = spark.conf.get("spark.sql.catalog.lakehouse.warehouse", "")

    run_id = f"stream-{session_id}-b{int(batch_id)}-{ts_val.astimezone(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    tables_meta: dict[str, Any] = {
        "hourly_traffic_summary": {"table": hourly_summary_table, "snapshot_id": summary_snap},
        "pageviews_hourly_top": {"table": hourly_top_table, "snapshot_id": top_snap},
    }
    if target_snap is not None:
        tables_meta["pageviews_hourly"] = {"table": table_name, "snapshot_id": target_snap}

    manifest = {
        "schema_version": 1,
        "source_mode": "stream",
        "status": "COMMITTED",
        "publication_status": "provisional",
        "run_id": run_id,
        "session_id": session_id,
        "published_at": ts_val.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "catalog_type": catalog_type,
        "warehouse_root": warehouse_root,
        "tables": tables_meta,
        "event_time_range": {"start_hour": start_hr, "end_hour": end_hr},
        "cutoff_hour": cutoff_hr,
        "coverage": {
            "expected_hours": expected_hours,
            "complete_hours": complete_count,
            "in_progress_hours": in_progress_count,
            "missing_hours": 0,
            "zero_view_hours": zero_view_hours,
            "coverage_scope": "subset" if any_subset else "full",
        },
        "source_versions": source_versions,
    }
    try:
        from processing.common.manifest import validate_stream_manifest

        validate_stream_manifest(manifest)
    except ImportError:
        pass

    base = stream_manifest_dir.rstrip("/")
    body = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    run_uri = f"{base}/{run_id}.json"
    latest_uri = f"{base}/latest.json"
    _write_json_text_atomic(spark, run_uri, body)
    _write_json_text_atomic(spark, latest_uri, body)
    return latest_uri


def reconcile_committed_hours(
    spark: SparkSession,
    touched_hours: list[datetime],
    table_name: str,
    events_table_name: str = DEFAULT_EVENTS_TABLE,
    completions_table_name: str | None = DEFAULT_COMPLETIONS_TABLE,
    source_status_table_name: str | None = DEFAULT_SOURCE_STATUS_TABLE,
    reconcile_journal_table_name: str | None = DEFAULT_RECONCILE_JOURNAL_TABLE,
    require_completion: bool = True,
    batch_id: int = 0,
    batch_ts: datetime | None = None,
    max_retries: int = 3,
    hourly_summary_table: str | None = None,
    hourly_top_table: str | None = None,
    stream_manifest_dir: str | None = None,
    session_id: str = "default",
    top_n: int = 100,
) -> dict[str, Any]:
    """Reconcile touched hours from durable Iceberg events + completions into the target table."""
    hours = _truncate_utc_hours(touched_hours)
    if not hours:
        return {"reconciled_hours": 0, "complete_hours": 0, "empty_hours": 0}

    ts_val = batch_ts or datetime.now(timezone.utc)
    ts_lit = F.lit(ts_val).cast("timestamp")
    for tbl_to_refresh in (events_table_name, completions_table_name):
        if tbl_to_refresh and hasattr(spark, "catalog") and hasattr(spark.catalog, "refreshTable"):
            try:
                spark.catalog.refreshTable(tbl_to_refresh)
            except Exception:
                pass
    hour_literals = [F.lit(h) for h in hours]
    events_for_hours = spark.table(events_table_name).filter(F.col("event_hour").isin(*hour_literals))

    if not require_completion or not completions_table_name:
        version_rank_win = Window.partitionBy("event_hour").orderBy(
            F.col("max_emitted_at").desc(), F.col("source_version").desc()
        )
        authoritative_versions = (
            events_for_hours.groupBy("event_hour", "source_version")
            .agg(F.max("source_emitted_at").alias("max_emitted_at"))
            .withColumn("rn", F.row_number().over(version_rank_win))
            .filter(F.col("rn") == 1)
            .select("event_hour", "source_version")
        )
        reconciled_df = (
            events_for_hours.join(
                authoritative_versions, on=["event_hour", "source_version"], how="inner"
            )
            .groupBy("event_hour", "language", "platform", "page_title")
            .agg(
                F.sum("view_count").alias("view_count"),
                F.max("batch_id").alias("batch_id"),
            )
            .withColumn("updated_at", ts_lit)
        )
        hour_literals_sql = _format_hour_literals_sql(hours)
        target_stage_view = f"_stream_target_stage_{uuid.uuid4().hex}"
        reconciled_df.createOrReplaceTempView(target_stage_view)
        try:
            target_merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING {target_stage_view} AS source
            ON target.event_hour = source.event_hour
               AND target.language = source.language
               AND target.platform = source.platform
               AND target.page_title = source.page_title
            WHEN MATCHED THEN UPDATE SET
                target.view_count = source.view_count,
                target.batch_id = source.batch_id,
                target.updated_at = source.updated_at
            WHEN NOT MATCHED THEN INSERT (
                event_hour, language, platform, page_title, view_count, batch_id, updated_at
            ) VALUES (
                source.event_hour, source.language, source.platform, source.page_title,
                source.view_count, source.batch_id, source.updated_at
            )
            WHEN NOT MATCHED BY SOURCE
                AND target.event_hour IN ({hour_literals_sql})
                THEN DELETE
            """
            run_with_iceberg_retry(lambda: spark.sql(target_merge_sql), max_retries=max_retries)
        finally:
            spark.catalog.dropTempView(target_stage_view)
        if reconcile_journal_table_name:
            _upsert_reconcile_journal(
                spark, reconcile_journal_table_name, hours, "hourly_reconciled", batch_id, ts_val, max_retries
            )
        return {"reconciled_hours": len(hours), "complete_hours": len(hours), "empty_hours": 0}

    comp_rank_win = Window.partitionBy("event_hour", "source_version").orderBy(
        F.col("source_revision").desc(), F.col("emitted_at").desc()
    )
    completions_for_hours = (
        spark.table(completions_table_name)
        .filter(F.col("event_hour").isin(*hour_literals))
        .withColumn("_crn", F.row_number().over(comp_rank_win))
        .filter(F.col("_crn") == 1)
        .select(
            "event_hour",
            "source_version",
            F.col("source_key").alias("comp_source_key"),
            F.col("source_revision").alias("comp_source_revision"),
            "expected_record_count",
            "expected_total_views",
            "canonical_checksum",
            F.col("coverage_scope").alias("comp_coverage_scope"),
        )
    )
    observed_df = compute_spark_canonical_checksum(
        events_for_hours, group_cols=("event_hour", "source_version")
    )
    event_meta_df = events_for_hours.groupBy("event_hour", "source_version").agg(
        F.max("source_key").alias("ev_source_key"),
        F.max("source_revision").alias("ev_source_revision"),
        F.max("coverage_scope").alias("ev_coverage_scope"),
    )

    joined = (
        completions_for_hours.join(observed_df, on=["event_hour", "source_version"], how="full_outer")
        .join(event_meta_df, on=["event_hour", "source_version"], how="left")
        .withColumn("source_key", F.coalesce(F.col("comp_source_key"), F.col("ev_source_key"), F.lit("")))
        .withColumn(
            "source_revision",
            F.coalesce(F.col("comp_source_revision"), F.col("ev_source_revision"), F.lit(1).cast("bigint")),
        )
        .withColumn(
            "coverage_scope",
            F.coalesce(F.col("comp_coverage_scope"), F.col("ev_coverage_scope"), F.lit("full")),
        )
        .withColumn("observed_record_count", F.coalesce(F.col("observed_record_count"), F.lit(0).cast("bigint")))
        .withColumn("observed_total_views", F.coalesce(F.col("observed_total_views"), F.lit(0).cast("bigint")))
        .withColumn("observed_checksum", F.coalesce(F.col("observed_checksum"), F.lit(EMPTY_CANONICAL_CHECKSUM)))
        .withColumn("expected_record_count_val", F.coalesce(F.col("expected_record_count"), F.lit(-1).cast("bigint")))
        .withColumn("expected_total_views_val", F.coalesce(F.col("expected_total_views"), F.lit(-1).cast("bigint")))
        .withColumn("expected_checksum_val", F.coalesce(F.lower(F.col("canonical_checksum")), F.lit("")))
        .withColumn(
            "_is_complete",
            F.col("expected_record_count").isNotNull()
            & (F.col("observed_record_count") == F.col("expected_record_count_val"))
            & (F.col("observed_total_views") == F.col("expected_total_views_val"))
            & (F.col("observed_checksum") == F.col("expected_checksum_val")),
        )
        .withColumn("status", F.when(F.col("_is_complete"), F.lit("COMPLETE")).otherwise(F.lit("IN_PROGRESS")))
    )

    complete_rank_win = Window.partitionBy("event_hour").orderBy(
        F.col("source_revision").desc(), F.col("source_version").desc()
    )
    complete_winners = (
        joined.filter(F.col("status") == F.lit("COMPLETE"))
        .withColumn("_auth_rn", F.row_number().over(complete_rank_win))
        .filter(F.col("_auth_rn") == 1)
        .select(
            "event_hour",
            "source_version",
            F.col("expected_record_count_val").alias("_winner_expected_count"),
            F.lit(True).alias("_winner_flag"),
        )
    )

    storage_level = StorageLevel.MEMORY_AND_DISK if StorageLevel is not None else None
    status_df_raw = (
        joined.join(
            complete_winners.select("event_hour", "source_version", "_winner_flag"),
            on=["event_hour", "source_version"],
            how="left",
        )
        .withColumn("is_authoritative", F.coalesce(F.col("_winner_flag"), F.lit(False)))
        .withColumn("updated_at", ts_lit)
        .select(
            "event_hour",
            "source_version",
            "source_key",
            "source_revision",
            "status",
            "coverage_scope",
            "is_authoritative",
            F.col("expected_record_count_val").alias("expected_record_count"),
            "observed_record_count",
            F.col("expected_total_views_val").alias("expected_total_views"),
            "observed_total_views",
            F.col("expected_checksum_val").alias("expected_checksum"),
            "observed_checksum",
            "updated_at",
        )
    )
    status_df = (
        status_df_raw.persist(storage_level) if storage_level is not None else status_df_raw.persist()
    )
    try:
        if source_status_table_name:
            status_view = f"_stream_status_stage_{uuid.uuid4().hex}"
            status_df.createOrReplaceTempView(status_view)
            try:
                status_merge_sql = f"""
                MERGE INTO {source_status_table_name} AS target
                USING {status_view} AS source
                ON target.event_hour = source.event_hour
                   AND target.source_version = source.source_version
                WHEN MATCHED THEN UPDATE SET
                    target.source_key = source.source_key,
                    target.source_revision = source.source_revision,
                    target.status = source.status,
                    target.coverage_scope = source.coverage_scope,
                    target.is_authoritative = source.is_authoritative,
                    target.expected_record_count = source.expected_record_count,
                    target.observed_record_count = source.observed_record_count,
                    target.expected_total_views = source.expected_total_views,
                    target.observed_total_views = source.observed_total_views,
                    target.expected_checksum = source.expected_checksum,
                    target.observed_checksum = source.observed_checksum,
                    target.updated_at = source.updated_at
                WHEN NOT MATCHED THEN INSERT (
                    event_hour, source_version, source_key, source_revision, status, coverage_scope,
                    is_authoritative, expected_record_count, observed_record_count,
                    expected_total_views, observed_total_views, expected_checksum, observed_checksum,
                    updated_at
                ) VALUES (
                    source.event_hour, source.source_version, source.source_key, source.source_revision,
                    source.status, source.coverage_scope, source.is_authoritative,
                    source.expected_record_count, source.observed_record_count,
                    source.expected_total_views, source.observed_total_views,
                    source.expected_checksum, source.observed_checksum, source.updated_at
                )
                """
                run_with_iceberg_retry(lambda: spark.sql(status_merge_sql), max_retries=max_retries)
            finally:
                spark.catalog.dropTempView(status_view)

        winner_rows = (
            status_df.filter(F.col("is_authoritative"))
            .select("event_hour", "source_version", "expected_record_count")
            .collect()
        )
    finally:
        status_df.unpersist()

    nonempty_pairs = [
        (
            (
                r.event_hour.replace(tzinfo=timezone.utc)
                if r.event_hour.tzinfo is None
                else r.event_hour.astimezone(timezone.utc)
            ).replace(minute=0, second=0, microsecond=0),
            r.source_version,
        )
        for r in winner_rows
        if int(r.expected_record_count) > 0
    ]
    empty_hours = _truncate_utc_hours(
        [r.event_hour for r in winner_rows if int(r.expected_record_count) == 0]
    )

    if nonempty_pairs:
        nonempty_hours = sorted({h for h, _ in nonempty_pairs})
        nonempty_sql = _format_hour_literals_sql(nonempty_hours)
        pair_schema = T.StructType(
            [
                T.StructField("event_hour", T.TimestampType(), False),
                T.StructField("source_version", T.StringType(), False),
            ]
        )
        auth_pairs_df = spark.createDataFrame(nonempty_pairs, schema=pair_schema)
        reconciled_df = (
            events_for_hours.join(auth_pairs_df, on=["event_hour", "source_version"], how="inner")
            .groupBy("event_hour", "language", "platform", "page_title")
            .agg(
                F.sum("view_count").alias("view_count"),
                F.max("batch_id").alias("batch_id"),
            )
            .withColumn("updated_at", ts_lit)
        )
        target_stage_view = f"_stream_target_stage_{uuid.uuid4().hex}"
        reconciled_df.createOrReplaceTempView(target_stage_view)
        try:
            target_merge_sql = f"""
            MERGE INTO {table_name} AS target
            USING {target_stage_view} AS source
            ON target.event_hour = source.event_hour
               AND target.language = source.language
               AND target.platform = source.platform
               AND target.page_title = source.page_title
            WHEN MATCHED THEN UPDATE SET
                target.view_count = source.view_count,
                target.batch_id = source.batch_id,
                target.updated_at = source.updated_at
            WHEN NOT MATCHED THEN INSERT (
                event_hour, language, platform, page_title, view_count, batch_id, updated_at
            ) VALUES (
                source.event_hour, source.language, source.platform, source.page_title,
                source.view_count, source.batch_id, source.updated_at
            )
            WHEN NOT MATCHED BY SOURCE
                AND target.event_hour IN ({nonempty_sql})
                THEN DELETE
            """
            run_with_iceberg_retry(lambda: spark.sql(target_merge_sql), max_retries=max_retries)
        finally:
            spark.catalog.dropTempView(target_stage_view)

    if empty_hours:
        empty_sql = _format_hour_literals_sql(empty_hours)
        run_with_iceberg_retry(
            lambda: spark.sql(f"DELETE FROM {table_name} WHERE event_hour IN ({empty_sql})"),
            max_retries=max_retries,
        )

    manifest_uri: str | None = None
    if hourly_summary_table and hourly_top_table:
        nonempty_hours_list = sorted({h for h, _ in nonempty_pairs})
        manifest_uri = update_stream_serving_outputs(
            spark=spark,
            auth_nonempty_hours=nonempty_hours_list,
            auth_empty_hours=empty_hours,
            table_name=table_name,
            hourly_summary_table=hourly_summary_table,
            hourly_top_table=hourly_top_table,
            source_status_table_name=source_status_table_name,
            stream_manifest_dir=stream_manifest_dir,
            session_id=session_id,
            top_n=top_n,
            batch_id=batch_id,
            batch_ts=ts_val,
            max_retries=max_retries,
        )

    if reconcile_journal_table_name:
        final_stage = "published" if (hourly_summary_table and hourly_top_table) else "hourly_reconciled"
        _upsert_reconcile_journal(
            spark, reconcile_journal_table_name, hours, final_stage, batch_id, ts_val, max_retries
        )

    return {
        "reconciled_hours": len(hours),
        "complete_hours": len(winner_rows),
        "empty_hours": len(empty_hours),
        "manifest_uri": manifest_uri,
    }


def reconcile_pending_from_journal(
    spark: SparkSession,
    table_name: str,
    events_table_name: str = DEFAULT_EVENTS_TABLE,
    completions_table_name: str | None = DEFAULT_COMPLETIONS_TABLE,
    source_status_table_name: str | None = DEFAULT_SOURCE_STATUS_TABLE,
    reconcile_journal_table_name: str = DEFAULT_RECONCILE_JOURNAL_TABLE,
    require_completion: bool = True,
    max_retries: int = 3,
    hourly_summary_table: str | None = None,
    hourly_top_table: str | None = None,
    stream_manifest_dir: str | None = None,
    session_id: str = "default",
    top_n: int = 100,
) -> list[datetime]:
    """Reconcile any hours left in `events_committed` state after a mid-batch crash."""
    if not reconcile_journal_table_name or not spark.catalog.tableExists(reconcile_journal_table_name):
        return []
    done_stages = ["published"] if (hourly_summary_table and hourly_top_table) else ["hourly_reconciled", "published"]
    pending_rows = (
        spark.table(reconcile_journal_table_name)
        .filter(~F.col("stage").isin(*done_stages))
        .select("event_hour")
        .distinct()
        .collect()
    )
    pending_hours = _truncate_utc_hours([r.event_hour for r in pending_rows])
    if not pending_hours:
        return []
    logger.info("Reconciling %d pending hour(s) from journal %s", len(pending_hours), reconcile_journal_table_name)
    reconcile_committed_hours(
        spark=spark,
        touched_hours=pending_hours,
        table_name=table_name,
        events_table_name=events_table_name,
        completions_table_name=completions_table_name,
        source_status_table_name=source_status_table_name,
        reconcile_journal_table_name=reconcile_journal_table_name,
        require_completion=require_completion,
        max_retries=max_retries,
        hourly_summary_table=hourly_summary_table,
        hourly_top_table=hourly_top_table,
        stream_manifest_dir=stream_manifest_dir,
        session_id=session_id,
        top_n=top_n,
    )
    return pending_hours


def make_staged_upsert_writer(
    table_name: str,
    events_table_name: str = DEFAULT_EVENTS_TABLE,
    completions_table_name: str | None = DEFAULT_COMPLETIONS_TABLE,
    source_status_table_name: str | None = DEFAULT_SOURCE_STATUS_TABLE,
    reconcile_journal_table_name: str | None = DEFAULT_RECONCILE_JOURNAL_TABLE,
    require_completion: bool = True,
    max_retries: int = 3,
    hourly_summary_table: str | None = None,
    hourly_top_table: str | None = None,
    stream_manifest_dir: str | None = None,
    session_id: str = "default",
    top_n: int = 100,
):
    """Return a foreachBatch function that commits events/completions and reconciles touched hours."""

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        spark = batch_df.sparkSession
        # Eagerly checkpoint the micro-batch to executor block storage so Spark 3.5's
        # StreamingDeduplicateWithinWatermarkExec state store is evaluated exactly once
        # before running count() and multiple Iceberg MERGE INTO statements.
        materialized_batch = (
            batch_df.localCheckpoint(eager=True)
            if hasattr(batch_df, "localCheckpoint")
            else batch_df
        )
        if materialized_batch.count() == 0:
            return

        batch_ts = datetime.now(timezone.utc)
        normalized_events = _normalize_batch_events(materialized_batch, batch_id, batch_ts=batch_ts)
        if normalized_events.count() > 0:
            events_stage_view = f"_stream_events_stage_{uuid.uuid4().hex}"
            normalized_events.createOrReplaceTempView(events_stage_view)
            try:
                events_merge_sql = f"""
                MERGE INTO {events_table_name} AS target
                USING {events_stage_view} AS source
                ON target.event_hour = source.event_hour
                   AND target.source_version = source.source_version
                   AND target.line_id = source.line_id
                WHEN NOT MATCHED THEN INSERT (
                    event_hour, source_key, source_version, source_revision,
                    source_emitted_at, line_id, language, platform, page_title,
                    view_count, coverage_scope, batch_id, updated_at
                ) VALUES (
                    source.event_hour, source.source_key, source.source_version, source.source_revision,
                    source.source_emitted_at, source.line_id, source.language, source.platform,
                    source.page_title, source.view_count, source.coverage_scope,
                    source.batch_id, source.updated_at
                )
                """
                run_with_iceberg_retry(
                    lambda: spark.sql(events_merge_sql), max_retries=max_retries
                )
            finally:
                spark.catalog.dropTempView(events_stage_view)

        if completions_table_name:
            normalized_completions = _normalize_batch_completions(
                materialized_batch, batch_id, batch_ts=batch_ts
            )
            if normalized_completions is not None and normalized_completions.count() > 0:
                comp_stage_view = f"_stream_completions_stage_{uuid.uuid4().hex}"
                normalized_completions.createOrReplaceTempView(comp_stage_view)
                try:
                    comp_merge_sql = f"""
                    MERGE INTO {completions_table_name} AS target
                    USING {comp_stage_view} AS source
                    ON target.event_hour = source.event_hour
                       AND target.source_version = source.source_version
                       AND target.source_revision = source.source_revision
                    WHEN MATCHED THEN UPDATE SET
                        target.source_key = source.source_key,
                        target.expected_record_count = source.expected_record_count,
                        target.expected_total_views = source.expected_total_views,
                        target.canonical_checksum = source.canonical_checksum,
                        target.coverage_scope = source.coverage_scope,
                        target.max_events = source.max_events,
                        target.emitted_at = source.emitted_at,
                        target.batch_id = source.batch_id,
                        target.updated_at = source.updated_at
                    WHEN NOT MATCHED THEN INSERT (
                        event_hour, source_key, source_version, source_revision,
                        expected_record_count, expected_total_views, canonical_checksum,
                        coverage_scope, max_events, emitted_at, batch_id, updated_at
                    ) VALUES (
                        source.event_hour, source.source_key, source.source_version,
                        source.source_revision, source.expected_record_count,
                        source.expected_total_views, source.canonical_checksum,
                        source.coverage_scope, source.max_events, source.emitted_at,
                        source.batch_id, source.updated_at
                    )
                    """
                    run_with_iceberg_retry(
                        lambda: spark.sql(comp_merge_sql), max_retries=max_retries
                    )
                finally:
                    spark.catalog.dropTempView(comp_stage_view)

        touched_hours = _truncate_utc_hours(
            [r.event_hour for r in materialized_batch.select("event_hour").distinct().collect()]
        )
        if not touched_hours:
            return

        if reconcile_journal_table_name:
            _upsert_reconcile_journal(
                spark,
                reconcile_journal_table_name,
                touched_hours,
                "events_committed",
                batch_id,
                batch_ts,
                max_retries,
            )

        reconcile_committed_hours(
            spark=spark,
            touched_hours=touched_hours,
            table_name=table_name,
            events_table_name=events_table_name,
            completions_table_name=completions_table_name,
            source_status_table_name=source_status_table_name,
            reconcile_journal_table_name=reconcile_journal_table_name,
            require_completion=require_completion,
            batch_id=batch_id,
            batch_ts=batch_ts,
            max_retries=max_retries,
            hourly_summary_table=hourly_summary_table,
            hourly_top_table=hourly_top_table,
            stream_manifest_dir=stream_manifest_dir,
            session_id=session_id,
            top_n=top_n,
        )

    return write_batch


make_upsert_writer = make_staged_upsert_writer


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume replayed Wikimedia pageviews from Kafka into Iceberg via Structured Streaming."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--bootstrap-servers", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="wiki.pageviews.raw", help="Source Kafka topic")
    parser.add_argument(
        "--table",
        default="lakehouse.streaming.pageviews_hourly",
        help="Target Iceberg streaming table",
    )
    parser.add_argument(
        "--events-table",
        default=DEFAULT_EVENTS_TABLE,
        help="Durable Iceberg event log table for source_version reconciliation",
    )
    parser.add_argument(
        "--completions-table",
        default=DEFAULT_COMPLETIONS_TABLE,
        help="Iceberg table storing source completion manifests",
    )
    parser.add_argument(
        "--source-status-table",
        default=DEFAULT_SOURCE_STATUS_TABLE,
        help="Iceberg table recording IN_PROGRESS / COMPLETE source status per hour",
    )
    parser.add_argument(
        "--reconcile-journal-table",
        default=DEFAULT_RECONCILE_JOURNAL_TABLE,
        help="Durable Iceberg reconciliation journal table for mid-batch recovery",
    )
    parser.add_argument(
        "--allow-uncompleted-legacy",
        action="store_true",
        help="Allow uncompleted legacy payloads without completion manifests (not recommended)",
    )
    parser.add_argument(
        "--checkpoint-name",
        default="default",
        help="Subdirectory under s3a://<bucket>/checkpoints/stream_pageviews/",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=10,
        help="Micro-batch trigger interval in seconds",
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=50000,
        help="Maximum Kafka records processed per micro-batch",
    )
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=8,
        help="Spark SQL shuffle partitions (controls streaming state store partitions)",
    )
    parser.add_argument(
        "--watermark-hours",
        type=int,
        default=2,
        help="Event-time watermark horizon in hours (bounds dedup and late-data acceptance)",
    )
    parser.add_argument(
        "--allow-data-loss",
        action="store_true",
        help="Set Kafka failOnDataLoss=false (disabled by default to detect offset/retention loss)",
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
        "--hourly-summary-table",
        default=DEFAULT_STREAM_HOURLY_SUMMARY_TABLE,
        help="Iceberg stream serving hourly traffic summary table",
    )
    parser.add_argument(
        "--hourly-top-table",
        default=DEFAULT_STREAM_HOURLY_TOP_TABLE,
        help="Iceberg stream serving hourly top pages table",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=100,
        help="Top N pages per (event_hour, language) written to --hourly-top-table",
    )
    parser.add_argument(
        "--session-id",
        default="",
        help="Logical streaming session ID (defaults to --checkpoint-name)",
    )
    parser.add_argument(
        "--stream-manifest-dir",
        default="",
        help="Optional override directory/URI for Stream Manifest v1 JSON commits",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.shuffle_partitions < 1:
        logger.error("--shuffle-partitions must be at least 1")
        return 2
    if args.watermark_hours < 0:
        logger.error("--watermark-hours must be >= 0")
        return 2

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-stream-pageviews",
        shuffle_partitions=args.shuffle_partitions,
        catalog_type=args.catalog_type,
        warehouse_prefix=args.warehouse_prefix,
    )
    checkpoint_scheme = "s3" if args.catalog_type == "glue" else "s3a"
    checkpoint_path = (
        f"{checkpoint_scheme}://{args.bucket}/checkpoints/stream_pageviews/{args.checkpoint_name}"
    )
    session_id = args.session_id.strip() or args.checkpoint_name
    manifest_dir = args.stream_manifest_dir.strip() or (
        f"{checkpoint_scheme}://{args.bucket}/{args.warehouse_prefix.strip('/')}/manifests/stream/{session_id}"
    )

    try:
        validate_or_init_checkpoint_version(spark, checkpoint_path)
        ensure_streaming_table(
            spark,
            args.table,
            events_table_name=args.events_table,
            completions_table_name=args.completions_table,
            source_status_table_name=args.source_status_table,
            reconcile_journal_table_name=args.reconcile_journal_table,
            hourly_summary_table=args.hourly_summary_table,
            hourly_top_table=args.hourly_top_table,
        )
        reconcile_pending_from_journal(
            spark=spark,
            table_name=args.table,
            events_table_name=args.events_table,
            completions_table_name=args.completions_table,
            source_status_table_name=args.source_status_table,
            reconcile_journal_table_name=args.reconcile_journal_table,
            require_completion=not args.allow_uncompleted_legacy,
            hourly_summary_table=args.hourly_summary_table,
            hourly_top_table=args.hourly_top_table,
            stream_manifest_dir=manifest_dir,
            session_id=session_id,
            top_n=args.top_n,
        )
    except (IncompatibleCheckpointError, IncompatibleStreamingSchemaError) as exc:
        logger.error("STARTUP VALIDATION FAILED: %s", exc)
        spark.stop()
        return 2

    spark.streams.addListener(MetricsListener())

    payload_schema = T.StructType(
        [
            T.StructField("record_type", T.StringType(), nullable=True),
            T.StructField("event_hour", T.StringType(), nullable=True),
            T.StructField("language", T.StringType(), nullable=True),
            T.StructField("platform", T.StringType(), nullable=True),
            T.StructField("page_title", T.StringType(), nullable=True),
            T.StructField("view_count", T.LongType(), nullable=True),
            T.StructField("source_key", T.StringType(), nullable=True),
            T.StructField("source_version", T.StringType(), nullable=True),
            T.StructField("source_revision", T.LongType(), nullable=True),
            T.StructField("source_emitted_at", T.StringType(), nullable=True),
            T.StructField("line_id", T.StringType(), nullable=True),
            T.StructField("coverage_scope", T.StringType(), nullable=True),
            T.StructField("expected_record_count", T.LongType(), nullable=True),
            T.StructField("expected_total_views", T.LongType(), nullable=True),
            T.StructField("canonical_checksum", T.StringType(), nullable=True),
            T.StructField("max_events", T.LongType(), nullable=True),
            T.StructField("emitted_at", T.StringType(), nullable=True),
        ]
    )

    fail_on_data_loss = "false" if args.allow_data_loss else "true"
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", fail_on_data_loss)
        .load()
    )

    parsed = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), payload_schema).alias("data")
        )
        .select("data.*")
        .withColumn(
            "record_type",
            F.coalesce(
                F.when(F.length(F.trim(F.col("record_type"))) > 0, F.lower(F.trim(F.col("record_type")))),
                F.lit("data"),
            ),
        )
        .withColumn("event_hour", F.to_timestamp("event_hour"))
        .withColumn(
            "source_key",
            F.coalesce(F.trim(F.col("source_key")), F.lit("")),
        )
        .withColumn(
            "source_version",
            F.coalesce(
                F.when(F.length(F.trim(F.col("source_version"))) > 0, F.trim(F.col("source_version"))),
                F.lit("legacy-unknown"),
            ),
        )
        .withColumn(
            "source_revision",
            F.coalesce(F.col("source_revision").cast("bigint"), F.lit(1).cast("bigint")),
        )
        .withColumn(
            "coverage_scope",
            F.coalesce(
                F.when(F.length(F.trim(F.col("coverage_scope"))) > 0, F.lower(F.trim(F.col("coverage_scope")))),
                F.lit("full"),
            ),
        )
        .withColumn(
            "source_emitted_at",
            F.coalesce(
                F.to_timestamp("source_emitted_at"),
                F.to_timestamp("emitted_at"),
                F.current_timestamp(),
            ),
        )
        .withColumn(
            "dedup_key",
            F.when(
                F.col("record_type") == F.lit("completion"),
                F.concat_ws(
                    "|",
                    F.lit("completion"),
                    F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
                    F.col("source_version"),
                    F.col("source_revision").cast("string"),
                ),
            ).otherwise(
                F.coalesce(
                    F.when(F.length(F.trim(F.col("line_id"))) > 0, F.trim(F.col("line_id"))),
                    F.concat_ws(
                        "|",
                        F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
                        F.col("source_version"),
                        F.col("language"),
                        F.col("platform"),
                        F.col("page_title"),
                    ),
                )
            ),
        )
        .withColumn("line_id", F.col("dedup_key"))
        .filter(
            F.col("event_hour").isNotNull()
            & F.col("source_version").isNotNull()
            & F.col("dedup_key").isNotNull()
            & (
                (
                    (F.col("record_type") == F.lit("completion"))
                    & F.col("expected_record_count").isNotNull()
                    & F.col("expected_total_views").isNotNull()
                    & F.col("canonical_checksum").isNotNull()
                )
                | (
                    (F.col("record_type") == F.lit("data"))
                    & F.col("language").isNotNull()
                    & F.col("platform").isNotNull()
                    & F.col("page_title").isNotNull()
                    & (F.col("view_count") > 0)
                )
            )
        )
    )

    # Single stateful operator (append mode): deduplicate replayed source lines within the watermark
    # horizon, then persist raw versioned events and reconcile authoritative source_version sums
    # via idempotent Iceberg MERGE INTO inside foreachBatch.
    deduped = (
        parsed.withWatermark("event_hour", f"{args.watermark_hours} hours")
        .dropDuplicatesWithinWatermark(["event_hour", "dedup_key"])
    )

    query = (
        deduped.writeStream.outputMode("append")
        .foreachBatch(
            make_staged_upsert_writer(
                args.table,
                args.events_table,
                completions_table_name=args.completions_table,
                source_status_table_name=args.source_status_table,
                reconcile_journal_table_name=args.reconcile_journal_table,
                require_completion=not args.allow_uncompleted_legacy,
                hourly_summary_table=args.hourly_summary_table,
                hourly_top_table=args.hourly_top_table,
                stream_manifest_dir=manifest_dir,
                session_id=session_id,
                top_n=args.top_n,
            )
        )
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming query gracefully...")
        query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
