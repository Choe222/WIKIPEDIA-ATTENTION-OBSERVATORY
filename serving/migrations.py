from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import logging
import os
import re
import sys
from typing import Any
import uuid

logger = logging.getLogger(__name__)

CURRENT_SCHEMA_VERSION = 2

GENERATION_TABLE_SHORTS: tuple[str, ...] = (
    "gold_pageviews_daily",
    "daily_traffic_summary",
    "gold_hourly_traffic_summary",
    "gold_pageviews_hourly_top",
    "gold_attention_bursts",
)

CORE_TABLES_AND_LOG: tuple[str, ...] = GENERATION_TABLE_SHORTS + ("publication_log",)

ALLOWED_ENGINES: frozenset[str] = frozenset(
    {
        "MergeTree",
        "ReplacingMergeTree",
        "SharedMergeTree",
        "SharedReplacingMergeTree",
        "ReplicatedMergeTree",
        "ReplicatedReplacingMergeTree",
    }
)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE_PREFIX_RE = re.compile(r"^((?:stream_)?pub_[A-Za-z0-9_]+_)?$")

STREAM_GENERATION_TABLE_SHORTS: tuple[str, ...] = (
    "stream_hourly_traffic_summary",
    "stream_pageviews_hourly_top",
)


class IncompatibleSchemaError(RuntimeError):
    """Raised when existing ClickHouse tables cannot be safely read or migrated to v2."""


V2_TABLE_COLUMNS: dict[str, list[tuple[str, str, str]]] = {
    "gold_pageviews_daily": [
        ("event_date", "Date", ""),
        ("language", "LowCardinality(String)", ""),
        ("page_title", "String", ""),
        ("total_views", "UInt64", "toUInt64(0)"),
        ("desktop_views", "UInt64", "toUInt64(0)"),
        ("mobile_views", "UInt64", "toUInt64(0)"),
        ("active_hours", "UInt16", "toUInt16(0)"),
        ("peak_hourly_views", "UInt64", "toUInt64(0)"),
        ("daily_rank", "UInt32", "toUInt32(0)"),
        ("computed_at", "DateTime64(3, 'UTC')", "now64(3, 'UTC')"),
    ],
    "gold_attention_bursts": [
        ("event_date", "Date", ""),
        ("event_hour", "DateTime('UTC')", ""),
        ("language", "LowCardinality(String)", ""),
        ("page_title", "String", ""),
        ("hourly_views", "UInt64", "toUInt64(0)"),
        ("baseline_mean", "Float64", "toFloat64(0)"),
        ("baseline_std", "Float64", "toFloat64(0)"),
        ("baseline_observed_hours", "UInt16 DEFAULT 0", "toUInt16(0)"),
        ("z_score", "Float64", "toFloat64(0)"),
        ("growth_ratio", "Float64", "toFloat64(0)"),
        ("episode_id", "UInt64", "toUInt64(0)"),
        ("burst_duration_hours", "UInt16", "toUInt16(0)"),
        ("burst_active_hours", "UInt16 DEFAULT 0", "toUInt16(0)"),
        ("episode_count", "UInt16", "toUInt16(0)"),
        ("attention_type", "LowCardinality(String)", "'short_lived'"),
        ("computed_at", "DateTime64(3, 'UTC')", "now64(3, 'UTC')"),
    ],
    "daily_traffic_summary": [
        ("event_date", "Date", ""),
        ("language", "LowCardinality(String)", ""),
        ("total_views", "UInt64", "toUInt64(0)"),
        ("desktop_views", "UInt64", "toUInt64(0)"),
        ("mobile_views", "UInt64", "toUInt64(0)"),
        ("page_count", "UInt64", "toUInt64(0)"),
    ],
    "gold_hourly_traffic_summary": [
        ("event_date", "Date", ""),
        ("event_hour", "DateTime('UTC')", ""),
        ("language", "LowCardinality(String)", ""),
        ("total_views", "UInt64", "toUInt64(0)"),
        ("desktop_views", "UInt64", "toUInt64(0)"),
        ("mobile_views", "UInt64", "toUInt64(0)"),
        ("page_count", "UInt64", "toUInt64(0)"),
        ("computed_at", "DateTime64(3, 'UTC')", "now64(3, 'UTC')"),
    ],
    "gold_pageviews_hourly_top": [
        ("event_date", "Date", ""),
        ("event_hour", "DateTime('UTC')", ""),
        ("language", "LowCardinality(String)", ""),
        ("page_title", "String", ""),
        ("hourly_views", "UInt64", "toUInt64(0)"),
        ("desktop_views", "UInt64", "toUInt64(0)"),
        ("mobile_views", "UInt64", "toUInt64(0)"),
        ("hourly_rank", "UInt32", "toUInt32(0)"),
        ("computed_at", "DateTime64(3, 'UTC')", "now64(3, 'UTC')"),
    ],
    "publication_log": [
        ("run_id", "String", ""),
        ("generation_id", "String DEFAULT ''", "''"),
        ("table_prefix", "String DEFAULT ''", "''"),
        ("published_at", "DateTime64(3, 'UTC')", "now64(3, 'UTC')"),
        ("start_date", "Date", ""),
        ("end_date", "Date", ""),
        ("cutoff_hour", "String DEFAULT ''", "''"),
        ("publication_status", "LowCardinality(String) DEFAULT ''", "''"),
        ("coverage_status", "LowCardinality(String) DEFAULT ''", "''"),
        ("expected_hours", "UInt32 DEFAULT 0", "toUInt32(0)"),
        ("available_hours", "UInt32 DEFAULT 0", "toUInt32(0)"),
        ("manifest_uri", "String DEFAULT ''", "''"),
        ("status", "LowCardinality(String)", "'COMMITTED'"),
        ("snapshots_json", "String", "'{}'"),
    ],
    "schema_migrations": [
        ("version", "UInt32", ""),
        ("applied_at", "DateTime64(3, 'UTC')", ""),
        ("status", "LowCardinality(String)", ""),
        ("description", "String", ""),
        ("backup_tag", "String", ""),
        ("metadata_json", "String", ""),
    ],
}

MANDATORY_COLUMN_TYPES: dict[str, dict[str, str]] = {
    "gold_pageviews_daily": {
        "event_date": "date",
        "language": "string",
        "page_title": "string",
        "total_views": "int",
        "desktop_views": "int",
        "mobile_views": "int",
    },
    "gold_attention_bursts": {
        "event_date": "date",
        "event_hour": "datetime",
        "language": "string",
        "page_title": "string",
        "hourly_views": "int",
        "z_score": "float",
        "attention_type": "string",
    },
    "daily_traffic_summary": {
        "event_date": "date",
        "language": "string",
        "total_views": "int",
        "desktop_views": "int",
        "mobile_views": "int",
        "page_count": "int",
    },
    "gold_hourly_traffic_summary": {
        "event_date": "date",
        "event_hour": "datetime",
        "language": "string",
        "total_views": "int",
        "desktop_views": "int",
        "mobile_views": "int",
        "page_count": "int",
    },
    "gold_pageviews_hourly_top": {
        "event_date": "date",
        "event_hour": "datetime",
        "language": "string",
        "page_title": "string",
        "hourly_views": "int",
        "desktop_views": "int",
        "mobile_views": "int",
        "hourly_rank": "int",
    },
    "publication_log": {
        "run_id": "string",
        "published_at": "datetime",
        "start_date": "date",
        "end_date": "date",
        "status": "string",
        "snapshots_json": "string",
    },
}

TABLE_VIEWS_COLUMN: dict[str, str | None] = {
    "gold_pageviews_daily": "total_views",
    "gold_attention_bursts": "hourly_views",
    "daily_traffic_summary": "total_views",
    "gold_hourly_traffic_summary": "total_views",
    "gold_pageviews_hourly_top": "hourly_views",
    "publication_log": None,
}


def get_v2_create_sql(
    database: str, table_short: str, override_table: str | None = None
) -> str:
    """Return canonical ClickHouse v2 DDL for any serving, log, or migration table."""
    target = f"{database}.{override_table or table_short}"
    if_not_exists = "" if override_table else "IF NOT EXISTS "
    cols_sql = ",\n    ".join(
        f"{col} {dtype}" for col, dtype, _ in V2_TABLE_COLUMNS[table_short]
    )
    if table_short == "gold_pageviews_daily":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (language, event_date, daily_rank, page_title)"
        )
    if table_short == "gold_attention_bursts":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (language, attention_type, event_date, event_hour, page_title)"
        )
    if table_short == "daily_traffic_summary":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (event_date, language)"
        )
    if table_short == "gold_hourly_traffic_summary":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (event_date, language, event_hour)"
        )
    if table_short == "gold_pageviews_hourly_top":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (language, event_date, event_hour, hourly_rank, page_title)"
        )
    if table_short == "publication_log":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nORDER BY (published_at, run_id)"
        )
    if table_short == "schema_migrations":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n    {cols_sql}\n)\n"
            "ENGINE = MergeTree()\nORDER BY (applied_at, version)"
        )
    raise ValueError(f"Unknown ClickHouse table: {table_short}")


def _ch_type_family(ch_type: str) -> str:
    t = str(ch_type).strip()
    while t.startswith(("LowCardinality(", "Nullable(")) and t.endswith(")"):
        t = t.split("(", 1)[1][:-1].strip()
    if t.startswith("DateTime"):
        return "datetime"
    if t in ("Date", "Date32"):
        return "date"
    if t.startswith(("String", "FixedString")):
        return "string"
    if t.startswith(("UInt", "Int")):
        return "int"
    if t.startswith(("Float", "Decimal")):
        return "float"
    return "other"


def validate_identifier(name: str, label: str = "database") -> str:
    """Validate a ClickHouse identifier (e.g. database name) before SQL formatting."""
    if not isinstance(name, str) or not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"Unsafe or malformed ClickHouse {label}: {name!r}")
    return name


def validate_table_prefix(table_prefix: str) -> str:
    """Validate that a generation table prefix is safe for ClickHouse identifier formatting."""
    if not _TABLE_PREFIX_RE.fullmatch(table_prefix):
        raise ValueError(f"Unsafe or malformed generation table_prefix: {table_prefix!r}")
    return table_prefix


_EPOCH_MIN = datetime.min.replace(tzinfo=timezone.utc)


def _parse_utc_dt(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _pub_sort_key(row: dict[str, Any]) -> tuple[datetime, str, str]:
    return (
        _parse_utc_dt(row.get("published_at")) or _EPOCH_MIN,
        str(row.get("generation_id") or ""),
        str(row.get("run_id") or ""),
    )


def fetch_batch_publication_rows(
    ch_client, database: str = "wiki_obs"
) -> list[dict[str, Any]]:
    """Fetch COMMITTED and ROLLBACK rows from `publication_log`."""
    database = validate_identifier(database)
    res = ch_client.query(
        f"""
        SELECT
            run_id,
            generation_id,
            table_prefix,
            published_at,
            start_date,
            end_date,
            cutoff_hour,
            publication_status,
            coverage_status,
            expected_hours,
            available_hours,
            manifest_uri,
            status,
            snapshots_json
        FROM {database}.publication_log
        WHERE status IN ('COMMITTED', 'ROLLBACK')
        ORDER BY published_at DESC, generation_id DESC, run_id DESC
        """
    )
    rows = getattr(res, "result_rows", None) or []
    out: list[dict[str, Any]] = []
    for r in rows:
        run_id = str(r[0])
        out.append(
            {
                "run_id": run_id,
                "generation_id": str(r[1] or (run_id if str(r[12]) == "COMMITTED" else "")),
                "table_prefix": str(r[2] or ""),
                "published_at": r[3],
                "start_date": str(r[4]),
                "end_date": str(r[5]),
                "cutoff_hour": str(r[6] or ""),
                "publication_status": str(r[7] or ""),
                "coverage_status": str(r[8] or ""),
                "expected_hours": int(r[9] or 0),
                "available_hours": int(r[10] or 0),
                "manifest_uri": str(r[11] or ""),
                "status": str(r[12]),
                "snapshots_json": str(r[13] or "{}"),
            }
        )
    return out


def rank_batch_generations(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rank committed batch generations by rollback epoch, cutoff_hour DESC, then publication tie-breakers."""
    if not rows:
        return []
    chrono = sorted(rows, key=_pub_sort_key)
    epoch = 0
    committed_with_epoch: list[tuple[int, dict[str, Any]]] = []
    for row in chrono:
        status = str(row.get("status") or "")
        if status == "ROLLBACK":
            epoch += 1
            continue
        if status == "COMMITTED":
            committed_with_epoch.append((epoch, row))

    committed_with_epoch.sort(
        key=lambda item: (
            item[0],
            _parse_utc_dt(item[1].get("cutoff_hour")) is not None,
            _parse_utc_dt(item[1].get("cutoff_hour")) or _EPOCH_MIN,
            _pub_sort_key(item[1]),
        ),
        reverse=True,
    )

    ranked: list[dict[str, Any]] = []
    seen_gids: set[str] = set()
    for _, row in committed_with_epoch:
        gid = str(row.get("generation_id") or "")
        if gid:
            if gid in seen_gids:
                continue
            seen_gids.add(gid)
        ranked.append(row)
    return ranked


def resolve_active_generation(
    ch_client, database: str = "wiki_obs"
) -> dict[str, Any] | None:
    """Return the active COMMITTED publication generation pointer (or None if empty)."""
    rows = fetch_batch_publication_rows(ch_client, database=database)
    ranked = rank_batch_generations(rows)
    if not ranked:
        return None
    best = dict(ranked[0])
    best["table_prefix"] = validate_table_prefix(str(best.get("table_prefix") or ""))
    return best


def _inspect_database(ch_client, database: str) -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
    t_res = ch_client.query(
        f"""
        SELECT name, engine, partition_key, sorting_key, create_table_query
        FROM system.tables
        WHERE database = '{database}'
        """
    )
    c_res = ch_client.query(
        f"""
        SELECT table, name, type
        FROM system.columns
        WHERE database = '{database}'
        """
    )
    tables: dict[str, dict[str, str]] = {}
    for row in getattr(t_res, "result_rows", None) or []:
        tables[str(row[0])] = {
            "engine": str(row[1] or ""),
            "partition_key": str(row[2] or ""),
            "sorting_key": str(row[3] or ""),
            "create_table_query": str(row[4] or ""),
        }
    columns: dict[str, dict[str, str]] = {}
    for row in getattr(c_res, "result_rows", None) or []:
        columns.setdefault(str(row[0]), {})[str(row[1])] = str(row[2] or "")
    return tables, columns


def _verify_schema_compatibility(
    database: str,
    tables: dict[str, dict[str, str]],
    columns: dict[str, dict[str, str]],
    ch_client,
) -> None:
    if "schema_migrations" in tables:
        m_rows = (
            ch_client.query(
                f"SELECT version, status FROM {database}.schema_migrations ORDER BY applied_at DESC, version DESC"
            ).result_rows
            or []
        )
        latest_status_by_version: dict[int, str] = {}
        for ver, st_val in m_rows:
            v_int = int(ver)
            if v_int not in latest_status_by_version:
                latest_status_by_version[v_int] = str(st_val).upper()
        for v_int, st_upper in latest_status_by_version.items():
            if v_int > CURRENT_SCHEMA_VERSION and st_upper != "ROLLED_BACK":
                raise IncompatibleSchemaError(
                    f"Database {database} has schema_migrations version={v_int} > "
                    f"CURRENT_SCHEMA_VERSION={CURRENT_SCHEMA_VERSION} (status={st_upper}); refusing mutation."
                )

    for tbl in CORE_TABLES_AND_LOG:
        if tbl not in tables:
            continue
        engine = tables[tbl]["engine"]
        if engine not in ALLOWED_ENGINES:
            raise IncompatibleSchemaError(
                f"Table {database}.{tbl} uses unsupported engine {engine!r}; refusing mutation."
            )
        tbl_cols = columns.get(tbl, {})
        for col_name, expected_family in MANDATORY_COLUMN_TYPES[tbl].items():
            if col_name not in tbl_cols:
                raise IncompatibleSchemaError(
                    f"Table {database}.{tbl} is missing mandatory column {col_name!r}; refusing mutation."
                )
            actual_family = _ch_type_family(tbl_cols[col_name])
            if expected_family == "float":
                ok = actual_family in ("float", "int")
            else:
                ok = actual_family == expected_family
            if not ok:
                raise IncompatibleSchemaError(
                    f"Table {database}.{tbl} column {col_name!r} has incompatible type "
                    f"{tbl_cols[col_name]!r} (expected {expected_family}); refusing mutation."
                )


def _needs_migration(
    tbl: str, info: dict[str, str], tbl_cols: dict[str, str]
) -> bool:
    if "ReplacingMergeTree" in info["engine"]:
        return True
    if tbl in GENERATION_TABLE_SHORTS and info["partition_key"].strip() != "event_date":
        return True
    if tbl == "gold_attention_bursts" and "event_hour" not in info["sorting_key"]:
        return True
    expected_col_names = {col for col, _, _ in V2_TABLE_COLUMNS[tbl]}
    if not expected_col_names.issubset(tbl_cols.keys()):
        return True
    return False


def _record_schema_migration(
    ch_client,
    database: str,
    version: int,
    status: str,
    description: str,
    backup_tag: str,
    metadata: dict[str, Any],
) -> None:
    ch_client.insert(
        f"{database}.schema_migrations",
        [
            [
                int(version),
                datetime.now(timezone.utc),
                status,
                description,
                backup_tag,
                json.dumps(metadata, sort_keys=True),
            ]
        ],
        column_names=[
            "version",
            "applied_at",
            "status",
            "description",
            "backup_tag",
            "metadata_json",
        ],
    )


def _seed_initial_generation_if_needed(
    ch_client, database: str, tag_hint: str
) -> str | None:
    committed_gen_cnt = int(
        ch_client.query(
            f"""
            SELECT count()
            FROM {database}.publication_log
            WHERE status = 'COMMITTED' AND table_prefix != '' AND generation_id != ''
            """
        ).result_rows[0][0]
    )
    if committed_gen_cnt > 0:
        return None

    total_base_rows = 0
    min_dates: list[str] = []
    max_dates: list[str] = []
    for short in GENERATION_TABLE_SHORTS:
        cnt = int(ch_client.query(f"SELECT count() FROM {database}.{short}").result_rows[0][0])
        total_base_rows += cnt
        if cnt > 0:
            mm = ch_client.query(
                f"SELECT toString(min(event_date)), toString(max(event_date)) FROM {database}.{short}"
            ).result_rows[0]
            min_dates.append(str(mm[0]))
            max_dates.append(str(mm[1]))

    if total_base_rows == 0:
        return None

    safe_tag = re.sub(r"[^A-Za-z0-9_]", "_", tag_hint or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S"))
    gen_id = f"gen-migrated-{safe_tag}"
    table_prefix = f"pub_migrated_{safe_tag}_"

    for short in GENERATION_TABLE_SHORTS:
        dest_fqn = f"{database}.{table_prefix}{short}"
        src_fqn = f"{database}.{short}"
        ch_client.command(f"DROP TABLE IF EXISTS {dest_fqn}")
        ch_client.command(f"CREATE TABLE {dest_fqn} AS {src_fqn}")
        part_rows = (
            ch_client.query(
                f"""
                SELECT DISTINCT partition
                FROM system.parts
                WHERE database = '{database}' AND table = '{short}' AND active = 1
                ORDER BY partition
                """
            ).result_rows
            or []
        )
        if part_rows:
            for (part,) in part_rows:
                day_str = str(part).strip("'")
                ch_client.command(
                    f"ALTER TABLE {dest_fqn} REPLACE PARTITION '{day_str}' FROM {src_fqn}"
                )
        else:
            cnt = int(ch_client.query(f"SELECT count() FROM {src_fqn}").result_rows[0][0])
            if cnt > 0:
                ch_client.command(f"INSERT INTO {dest_fqn} SELECT * FROM {src_fqn}")

    start_d = datetime.strptime(min(min_dates), "%Y-%m-%d").date() if min_dates else date.today()
    end_d = datetime.strptime(max(max_dates), "%Y-%m-%d").date() if max_dates else date.today()
    ch_client.insert(
        f"{database}.publication_log",
        [
            [
                gen_id,
                gen_id,
                table_prefix,
                datetime.now(timezone.utc),
                start_d,
                end_d,
                "",
                "provisional",
                "partial",
                0,
                0,
                "",
                "COMMITTED",
                json.dumps({"migrated_from_v1": True}),
            ]
        ],
        column_names=[
            "run_id",
            "generation_id",
            "table_prefix",
            "published_at",
            "start_date",
            "end_date",
            "cutoff_hour",
            "publication_status",
            "coverage_status",
            "expected_hours",
            "available_hours",
            "manifest_uri",
            "status",
            "snapshots_json",
        ],
    )
    logger.info(
        "Seeded initial generation %s (prefix=%s) for pre-existing base table data",
        gen_id,
        table_prefix,
    )
    return gen_id


def ensure_and_migrate_clickhouse_schema(
    ch_client, database: str = "wiki_obs"
) -> dict[str, Any]:
    """Verify schema compatibility, safely migrate v1 ClickHouse tables to v2, and record version."""
    database = validate_identifier(database)
    tables, columns = _inspect_database(ch_client, database)
    _verify_schema_compatibility(database, tables, columns, ch_client)

    legacy_mvs: list[tuple[str, str]] = [
        (name, info["create_table_query"])
        for name, info in sorted(tables.items())
        if info["engine"] == "MaterializedView"
        and not name.startswith(("_bak_", "_mig_", "_rollback_"))
    ]
    tables_to_migrate = [
        tbl
        for tbl in CORE_TABLES_AND_LOG
        if tbl in tables and _needs_migration(tbl, tables[tbl], columns.get(tbl, {}))
    ]

    v2_recorded = False
    if "schema_migrations" in tables:
        m_rows = (
            ch_client.query(
                f"""
                SELECT version, status
                FROM {database}.schema_migrations
                ORDER BY applied_at DESC, version DESC
                LIMIT 1
                """
            ).result_rows
            or []
        )
        if m_rows and int(m_rows[0][0]) == CURRENT_SCHEMA_VERSION and str(m_rows[0][1]) == "APPLIED":
            v2_recorded = True

    all_core_present = all(tbl in tables for tbl in CORE_TABLES_AND_LOG) and "schema_migrations" in tables
    if all_core_present and not tables_to_migrate and not legacy_mvs and v2_recorded:
        seeded_gen = _seed_initial_generation_if_needed(ch_client, database, "v2init")
        return {
            "status": "up_to_date",
            "version": CURRENT_SCHEMA_VERSION,
            "migrated_tables": [],
            "backup_tag": "",
            "seeded_generation_id": seeded_gen,
        }

    ch_client.command(f"CREATE DATABASE IF NOT EXISTS {database}")
    ch_client.command(get_v2_create_sql(database, "schema_migrations"))

    for tbl in CORE_TABLES_AND_LOG:
        if tbl not in tables:
            ch_client.command(get_v2_create_sql(database, tbl))

    backup_tag = ""
    dropped_mvs_meta: list[dict[str, str]] = []
    if tables_to_migrate or legacy_mvs:
        backup_tag = (
            f"v1_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
        )
        for mv_name, mv_ddl in legacy_mvs:
            dropped_mvs_meta.append({"name": mv_name, "ddl": mv_ddl})
            ch_client.command(f"DROP VIEW IF EXISTS {database}.{mv_name}")

        created_mig: list[str] = []
        try:
            for tbl in tables_to_migrate:
                mig_tbl = f"_mig_v2_{tbl}"
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{mig_tbl}")
                ch_client.command(get_v2_create_sql(database, tbl, override_table=mig_tbl))
                created_mig.append(mig_tbl)

                src_cols = columns.get(tbl, {})
                target_cols: list[str] = []
                select_exprs: list[str] = []
                for col_name, _col_ddl, default_expr in V2_TABLE_COLUMNS[tbl]:
                    target_cols.append(col_name)
                    if col_name in src_cols:
                        select_exprs.append(col_name)
                    else:
                        select_exprs.append(default_expr)

                final_clause = (
                    " FINAL" if "ReplacingMergeTree" in tables[tbl]["engine"] else ""
                )
                ch_client.command(
                    f"INSERT INTO {database}.{mig_tbl} ({', '.join(target_cols)}) "
                    f"SELECT {', '.join(select_exprs)} FROM {database}.{tbl}{final_clause}"
                )

                views_col = TABLE_VIEWS_COLUMN.get(tbl)
                if views_col:
                    src_stat = ch_client.query(
                        f"SELECT count(), coalesce(sum({views_col}), 0) "
                        f"FROM {database}.{tbl}{final_clause}"
                    ).result_rows[0]
                    dst_stat = ch_client.query(
                        f"SELECT count(), coalesce(sum({views_col}), 0) "
                        f"FROM {database}.{mig_tbl}"
                    ).result_rows[0]
                    if (int(src_stat[0]), int(src_stat[1])) != (
                        int(dst_stat[0]),
                        int(dst_stat[1]),
                    ):
                        raise RuntimeError(
                            f"Migration parity check failed for {database}.{tbl}: "
                            f"source=({src_stat[0]}, {src_stat[1]}) "
                            f"target=({dst_stat[0]}, {dst_stat[1]})"
                        )
                else:
                    src_cnt = int(
                        ch_client.query(
                            f"SELECT count() FROM {database}.{tbl}{final_clause}"
                        ).result_rows[0][0]
                    )
                    dst_cnt = int(
                        ch_client.query(
                            f"SELECT count() FROM {database}.{mig_tbl}"
                        ).result_rows[0][0]
                    )
                    if src_cnt != dst_cnt:
                        raise RuntimeError(
                            f"Migration row count parity check failed for {database}.{tbl}: "
                            f"source={src_cnt} target={dst_cnt}"
                        )

            if tables_to_migrate:
                rename_pairs: list[str] = []
                for tbl in tables_to_migrate:
                    rename_pairs.append(
                        f"{database}.{tbl} TO {database}._bak_{backup_tag}_{tbl}"
                    )
                    rename_pairs.append(
                        f"{database}._mig_v2_{tbl} TO {database}.{tbl}"
                    )
                ch_client.command("RENAME TABLE " + ", ".join(rename_pairs))
                created_mig.clear()
        except Exception:
            for mig_tbl in created_mig:
                ch_client.command(f"DROP TABLE IF EXISTS {database}.{mig_tbl}")
            for mv in dropped_mvs_meta:
                if mv["ddl"]:
                    ch_client.command(mv["ddl"])
            raise

    seeded_gen = _seed_initial_generation_if_needed(
        ch_client, database, backup_tag or "v2init"
    )
    if not v2_recorded or tables_to_migrate or legacy_mvs:
        _record_schema_migration(
            ch_client=ch_client,
            database=database,
            version=CURRENT_SCHEMA_VERSION,
            status="APPLIED",
            description="ClickHouse v2 daily-partitioned generation-aware schema",
            backup_tag=backup_tag,
            metadata={
                "migrated_tables": tables_to_migrate,
                "dropped_mvs": dropped_mvs_meta,
                "seeded_generation_id": seeded_gen,
            },
        )

    return {
        "status": "migrated" if (tables_to_migrate or legacy_mvs) else "initialized",
        "version": CURRENT_SCHEMA_VERSION,
        "migrated_tables": tables_to_migrate,
        "backup_tag": backup_tag,
        "seeded_generation_id": seeded_gen,
    }


def rollback_clickhouse_migration(
    ch_client, database: str, backup_tag: str
) -> dict[str, Any]:
    """Restore backed-up tables and legacy MVs for `backup_tag` and record rollback."""
    if not backup_tag:
        raise ValueError("backup_tag must be non-empty for rollback.")

    tables, _ = _inspect_database(ch_client, database)
    bak_prefix = f"_bak_{backup_tag}_"
    backed_up = [
        name[len(bak_prefix) :]
        for name in sorted(tables)
        if name.startswith(bak_prefix)
    ]
    if not backed_up:
        raise RuntimeError(
            f"No backup tables with prefix {bak_prefix!r} found in {database}."
        )

    dropped_mvs: list[dict[str, str]] = []
    if "schema_migrations" in tables:
        meta_rows = (
            ch_client.query(
                f"""
                SELECT metadata_json
                FROM {database}.schema_migrations
                WHERE backup_tag = '{backup_tag}' AND status = 'APPLIED'
                ORDER BY applied_at DESC
                LIMIT 1
                """
            ).result_rows
            or []
        )
        if meta_rows and meta_rows[0][0]:
            try:
                parsed_meta = json.loads(str(meta_rows[0][0]))
                dropped_mvs = parsed_meta.get("dropped_mvs", []) or []
            except json.JSONDecodeError:
                dropped_mvs = []

    rename_pairs: list[str] = []
    tmp_drop: list[str] = []
    for tbl in backed_up:
        bak_tbl = f"{bak_prefix}{tbl}"
        if tbl in tables:
            tmp_tbl = f"_rollback_tmp_{backup_tag}_{tbl}"
            ch_client.command(f"DROP TABLE IF EXISTS {database}.{tmp_tbl}")
            rename_pairs.append(f"{database}.{tbl} TO {database}.{tmp_tbl}")
            tmp_drop.append(tmp_tbl)
        rename_pairs.append(f"{database}.{bak_tbl} TO {database}.{tbl}")

    ch_client.command("RENAME TABLE " + ", ".join(rename_pairs))
    for tmp_tbl in tmp_drop:
        ch_client.command(f"DROP TABLE IF EXISTS {database}.{tmp_tbl}")

    for mv in dropped_mvs:
        ddl = mv.get("ddl", "")
        if ddl:
            ch_client.command(ddl)

    if "schema_migrations" in tables:
        _record_schema_migration(
            ch_client=ch_client,
            database=database,
            version=CURRENT_SCHEMA_VERSION,
            status="ROLLED_BACK",
            description=f"Rolled back migration backup_tag={backup_tag}",
            backup_tag=backup_tag,
            metadata={"restored_tables": backed_up, "restored_mvs": [m.get("name") for m in dropped_mvs]},
        )

    return {
        "status": "rolled_back",
        "backup_tag": backup_tag,
        "restored_tables": backed_up,
        "restored_mvs": [m.get("name") for m in dropped_mvs],
    }


def get_stream_create_sql(
    database: str, table_short: str, override_table: str | None = None
) -> str:
    """Return additive ClickHouse DDL for isolated stream serving tables and pointer log."""
    database = validate_identifier(database)
    target = f"{database}.{override_table or table_short}"
    if_not_exists = "" if override_table else "IF NOT EXISTS "
    if table_short == "stream_hourly_traffic_summary":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n"
            "    event_date     Date,\n"
            "    event_hour     DateTime('UTC'),\n"
            "    language       LowCardinality(String),\n"
            "    total_views    UInt64,\n"
            "    desktop_views  UInt64,\n"
            "    mobile_views   UInt64,\n"
            "    page_count     UInt64,\n"
            "    computed_at    DateTime64(3, 'UTC')\n"
            ")\nENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (event_date, language, event_hour)"
        )
    if table_short == "stream_pageviews_hourly_top":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n"
            "    event_date     Date,\n"
            "    event_hour     DateTime('UTC'),\n"
            "    language       LowCardinality(String),\n"
            "    page_title     String,\n"
            "    hourly_views   UInt64,\n"
            "    desktop_views  UInt64,\n"
            "    mobile_views   UInt64,\n"
            "    hourly_rank    UInt32,\n"
            "    computed_at    DateTime64(3, 'UTC')\n"
            ")\nENGINE = MergeTree()\nPARTITION BY event_date\n"
            "ORDER BY (language, event_date, event_hour, hourly_rank, page_title)"
        )
    if table_short == "stream_publication_log":
        return (
            f"CREATE TABLE {if_not_exists}{target} (\n"
            "    run_id              String,\n"
            "    session_id          String DEFAULT '',\n"
            "    generation_id       String DEFAULT '',\n"
            "    table_prefix        String DEFAULT '',\n"
            "    published_at        DateTime64(3, 'UTC'),\n"
            "    start_hour          String DEFAULT '',\n"
            "    end_hour            String DEFAULT '',\n"
            "    cutoff_hour         String DEFAULT '',\n"
            "    publication_status  LowCardinality(String) DEFAULT 'provisional',\n"
            "    coverage_scope      LowCardinality(String) DEFAULT 'full',\n"
            "    expected_hours      UInt32 DEFAULT 0,\n"
            "    complete_hours      UInt32 DEFAULT 0,\n"
            "    in_progress_hours   UInt32 DEFAULT 0,\n"
            "    missing_hours       UInt32 DEFAULT 0,\n"
            "    zero_view_hours     UInt32 DEFAULT 0,\n"
            "    manifest_uri        String DEFAULT '',\n"
            "    status              LowCardinality(String),\n"
            "    snapshots_json      String\n"
            ")\nENGINE = MergeTree()\nORDER BY (published_at, run_id)"
        )
    raise ValueError(f"Unknown ClickHouse stream table: {table_short}")


def ensure_stream_serving_schema(ch_client, database: str = "wiki_obs") -> None:
    """Idempotently create additive stream serving tables without mutating batch tables."""
    database = validate_identifier(database)
    ch_client.command(f"CREATE DATABASE IF NOT EXISTS {database}")
    for tbl in (*STREAM_GENERATION_TABLE_SHORTS, "stream_publication_log"):
        ch_client.command(get_stream_create_sql(database, tbl))


def fetch_stream_publication_rows(
    ch_client, database: str = "wiki_obs"
) -> list[dict[str, Any]]:
    """Fetch all rows from `stream_publication_log` (empty list if table does not exist)."""
    database = validate_identifier(database)
    try:
        res = ch_client.query(
            f"""
            SELECT
                run_id,
                session_id,
                generation_id,
                table_prefix,
                published_at,
                start_hour,
                end_hour,
                cutoff_hour,
                publication_status,
                coverage_scope,
                expected_hours,
                complete_hours,
                in_progress_hours,
                missing_hours,
                zero_view_hours,
                manifest_uri,
                status,
                snapshots_json
            FROM {database}.stream_publication_log
            ORDER BY published_at DESC, generation_id DESC, run_id DESC
            """
        )
    except Exception as exc:
        msg = f"{type(exc).__name__}: {exc}".lower()
        if "unknown_table" in msg or "doesn't exist" in msg or "does not exist" in msg or "code: 60" in msg:
            return []
        raise
    rows = getattr(res, "result_rows", None) or []
    out: list[dict[str, Any]] = []
    for r in rows:
        run_id = str(r[0])
        status = str(r[16] or "")
        out.append(
            {
                "run_id": run_id,
                "session_id": str(r[1] or ""),
                "generation_id": str(r[2] or (run_id if status == "COMMITTED" else "")),
                "table_prefix": str(r[3] or ""),
                "published_at": r[4],
                "start_hour": str(r[5] or ""),
                "end_hour": str(r[6] or ""),
                "cutoff_hour": str(r[7] or ""),
                "publication_status": str(r[8] or "provisional"),
                "coverage_scope": str(r[9] or "full"),
                "expected_hours": int(r[10] or 0),
                "complete_hours": int(r[11] or 0),
                "in_progress_hours": int(r[12] or 0),
                "missing_hours": int(r[13] or 0),
                "zero_view_hours": int(r[14] or 0),
                "manifest_uri": str(r[15] or ""),
                "status": status,
                "snapshots_json": str(r[17] or "{}"),
            }
        )
    return out


def rank_stream_generations(
    rows: list[dict[str, Any]],
) -> tuple[bool, list[dict[str, Any]]]:
    """Return `(is_disabled, ranked_generations)` ordered by session segment, cutoff_hour DESC, then publication time."""
    if not rows:
        return False, []
    chrono = sorted(rows, key=_pub_sort_key)
    is_disabled = str(chrono[-1].get("status") or "") == "DISABLED"

    segment_id = 0
    prev_committed_session: str | None = None
    committed_with_segment: list[tuple[int, dict[str, Any]]] = []
    for row in chrono:
        status = str(row.get("status") or "")
        if status in ("DISABLED", "ROLLBACK"):
            segment_id += 1
            prev_committed_session = None
            continue
        if status != "COMMITTED":
            continue
        sess = str(row.get("session_id") or "")
        if prev_committed_session is not None and sess != prev_committed_session:
            segment_id += 1
        prev_committed_session = sess
        committed_with_segment.append((segment_id, row))

    committed_with_segment.sort(
        key=lambda item: (
            item[0],
            _parse_utc_dt(item[1].get("cutoff_hour")) is not None,
            _parse_utc_dt(item[1].get("cutoff_hour")) or _EPOCH_MIN,
            _pub_sort_key(item[1]),
        ),
        reverse=True,
    )

    ranked: list[dict[str, Any]] = []
    seen_gids: set[str] = set()
    for _, row in committed_with_segment:
        gid = str(row.get("generation_id") or "")
        if gid:
            if gid in seen_gids:
                continue
            seen_gids.add(gid)
        ranked.append(row)
    return is_disabled, ranked


def resolve_active_stream_generation(
    ch_client, database: str = "wiki_obs"
) -> dict[str, Any] | None:
    """Return active COMMITTED stream generation, or None if disabled/absent."""
    rows = fetch_stream_publication_rows(ch_client, database=database)
    is_disabled, ranked = rank_stream_generations(rows)
    if is_disabled or not ranked:
        return None
    best = dict(ranked[0])
    best["table_prefix"] = validate_table_prefix(str(best.get("table_prefix") or ""))
    return best


def rollback_stream_serving_mode(
    ch_client,
    database: str = "wiki_obs",
    reason: str = "operator_rollback",
) -> dict[str, Any]:
    """Disable stream serving mode cleanly while preserving all historical batch generations."""
    ensure_stream_serving_schema(ch_client, database=database)
    existing_rows = fetch_stream_publication_rows(ch_client, database=database)
    now_utc = datetime.now(timezone.utc)
    max_dt: datetime | None = None
    for r in existing_rows:
        dt = _parse_utc_dt(r.get("published_at"))
        if dt is not None and (max_dt is None or dt > max_dt):
            max_dt = dt
    if max_dt is not None and now_utc <= max_dt:
        now_utc = max_dt + timedelta(seconds=1)
    run_id = f"stream-disable-{now_utc.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    ch_client.insert(
        f"{database}.stream_publication_log",
        [
            [
                run_id,
                "",
                "",
                "",
                now_utc,
                "",
                "",
                "",
                "provisional",
                "full",
                0,
                0,
                0,
                0,
                0,
                "",
                "DISABLED",
                json.dumps({"reason": reason}),
            ]
        ],
        column_names=[
            "run_id",
            "session_id",
            "generation_id",
            "table_prefix",
            "published_at",
            "start_hour",
            "end_hour",
            "cutoff_hour",
            "publication_status",
            "coverage_scope",
            "expected_hours",
            "complete_hours",
            "in_progress_hours",
            "missing_hours",
            "zero_view_hours",
            "manifest_uri",
            "status",
            "snapshots_json",
        ],
    )
    return {"status": "disabled", "run_id": run_id, "reason": reason}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify, migrate, or roll back ClickHouse serving schema."
    )
    parser.add_argument(
        "--database",
        default=os.environ.get("CH_DB", "wiki_obs"),
        help="Target ClickHouse database (default: CH_DB or wiki_obs)",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("CH_HOST", "localhost"),
        help="ClickHouse hostname (default: CH_HOST or localhost)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("CH_PORT", "8123")),
        help="ClickHouse HTTP port (default: CH_PORT or 8123)",
    )
    parser.add_argument(
        "--user",
        default=os.environ.get("CH_USER", "default"),
        help="ClickHouse username (default: CH_USER or default)",
    )
    parser.add_argument(
        "--password",
        default=os.environ.get("CH_PASSWORD", ""),
        help="ClickHouse password (default: CH_PASSWORD)",
    )
    parser.add_argument(
        "--secure",
        action="store_true",
        default=os.environ.get("CH_SECURE", "").lower() in ("1", "true", "yes"),
        help="Enable HTTPS/TLS when connecting to ClickHouse",
    )
    parser.add_argument(
        "--rollback-backup-tag",
        default="",
        help="Optional backup_tag to roll back instead of applying forward migration",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None, ch_client: Any = None) -> int:
    args = parse_args(argv)
    if args.port < 1 or args.port > 65535:
        print(json.dumps({"status": "error", "error": f"Invalid --port: {args.port}"}), file=sys.stderr)
        return 2

    own_client = ch_client is None
    client = ch_client
    try:
        if own_client:
            import clickhouse_connect

            kwargs: dict[str, Any] = {
                "host": args.host,
                "port": args.port,
                "username": args.user,
                "password": args.password,
            }
            if args.secure:
                kwargs["secure"] = True
            client = clickhouse_connect.get_client(**kwargs)

        if args.rollback_backup_tag:
            result = rollback_clickhouse_migration(
                client, database=args.database, backup_tag=args.rollback_backup_tag
            )
        else:
            result = ensure_and_migrate_clickhouse_schema(client, database=args.database)

        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except Exception as exc:
        logger.error("ClickHouse migration CLI failed: %s", exc)
        print(json.dumps({"status": "error", "error": str(exc)}), file=sys.stderr)
        return 1
    finally:
        if own_client and client is not None and hasattr(client, "close"):
            try:
                client.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
