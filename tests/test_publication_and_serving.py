from __future__ import annotations

from datetime import date
import importlib
import json
from pathlib import Path
import sys
import types

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _import_loader():
    """Import serving.load_clickhouse with lightweight stubs if optional deps absent on host."""
    if "clickhouse_connect" not in sys.modules:
        fake_ch = types.ModuleType("clickhouse_connect")
        fake_ch.get_client = object
        sys.modules["clickhouse_connect"] = fake_ch
    if "pyarrow" not in sys.modules:
        fake_pa = types.ModuleType("pyarrow")
        fake_pa.Table = object
        sys.modules["pyarrow"] = fake_pa
    if "pyiceberg" not in sys.modules:
        fake_pi = types.ModuleType("pyiceberg")
        fake_expr = types.ModuleType("pyiceberg.expressions")
        fake_expr.EqualTo = object
        fake_tbl = types.ModuleType("pyiceberg.table")
        fake_tbl.StaticTable = object
        sys.modules["pyiceberg"] = fake_pi
        sys.modules["pyiceberg.expressions"] = fake_expr
        sys.modules["pyiceberg.table"] = fake_tbl
    return importlib.import_module("serving.load_clickhouse")


class _FakeArrowTable:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows
        self.num_rows = len(rows)
        self.column_names = list(rows[0].keys()) if rows else []

    def __getitem__(self, col: str):
        class _Val:
            def __init__(self, v):
                self._v = v

            def as_py(self):
                return self._v

        return [_Val(r[col]) for r in self._rows]


class _FakeClickHouse:
    def __init__(self, stg_counts=(0, 0), sum_views=0) -> None:
        self.commands: list[str] = []
        self.inserts: list[tuple[str, int]] = []
        self.stg_counts = stg_counts
        self.sum_views = sum_views

    def command(self, sql: str):
        self.commands.append(" ".join(sql.split()))

    def insert_arrow(self, table: str, arrow_tbl):
        self.inserts.append((table, arrow_tbl.num_rows))

    def query(self, sql: str):
        class _Res:
            def __init__(self, row):
                self.first_row = row

        if "_stg_daily_traffic_summary_" in sql:
            return _Res((self.sum_views,))
        return _Res(self.stg_counts)


def test_clickhouse_ddl_enforces_daily_partitions_burst_event_hour_and_no_mv_trigger():
    raw_ddl = (REPO_ROOT / "serving/clickhouse/init.sql").read_text(encoding="utf-8")
    active_ddl = "\n".join(
        line for line in raw_ddl.splitlines() if not line.lstrip().startswith("--")
    )
    assert "PARTITION BY event_date" in active_ddl
    assert "PARTITION BY toYYYYMM" not in active_ddl
    assert "CREATE MATERIALIZED VIEW" not in active_ddl
    assert "ReplacingMergeTree" not in active_ddl
    assert "ORDER BY (language, attention_type, event_date, event_hour, page_title)" in active_ddl
    assert "CREATE TABLE IF NOT EXISTS wiki_obs.publication_log" in active_ddl


def test_atomic_staging_replace_partition_and_empty_day_drop():
    loader = _import_loader()
    day = date(2026, 11, 16)

    # Non-empty day for gold_pageviews_daily stages both daily + summary and swaps partitions
    ch_ok = _FakeClickHouse(stg_counts=(2, 300), sum_views=300)
    batch = _FakeArrowTable(
        [
            {"event_date": day, "total_views": 100},
            {"event_date": day, "total_views": 200},
        ]
    )
    rows, views = loader.publish_day_batches_atomically(
        ch_client=ch_ok,
        database="wiki_obs_test",
        ch_table_short="gold_pageviews_daily",
        day=day,
        batches=iter([batch]),
        views_column="total_views",
        run_token="tok1",
    )
    assert (rows, views) == (2, 300)
    assert any(
        "ALTER TABLE wiki_obs_test.gold_pageviews_daily REPLACE PARTITION '2026-11-16' FROM wiki_obs_test._stg_gold_pageviews_daily_tok1"
        in c
        for c in ch_ok.commands
    )
    assert any(
        "ALTER TABLE wiki_obs_test.daily_traffic_summary REPLACE PARTITION '2026-11-16' FROM wiki_obs_test._stg_daily_traffic_summary_tok1"
        in c
        for c in ch_ok.commands
    )
    # Staging tables must be dropped cleanly
    assert ch_ok.commands[-1] == "DROP TABLE IF EXISTS wiki_obs_test._stg_gold_pageviews_daily_tok1"

    # Empty day must DROP PARTITION on both target and summary (never skip leaving stale rows!)
    ch_empty = _FakeClickHouse()
    rows_e, views_e = loader.publish_day_batches_atomically(
        ch_client=ch_empty,
        database="wiki_obs_test",
        ch_table_short="gold_pageviews_daily",
        day=day,
        batches=iter([]),
        views_column="total_views",
        run_token="tok2",
    )
    assert (rows_e, views_e) == (0, 0)
    assert "ALTER TABLE wiki_obs_test.gold_pageviews_daily DROP PARTITION '2026-11-16'" in ch_empty.commands
    assert "ALTER TABLE wiki_obs_test.daily_traffic_summary DROP PARTITION '2026-11-16'" in ch_empty.commands


def test_crash_mid_stream_never_touches_target_partition_and_cleans_staging():
    loader = _import_loader()
    day = date(2026, 11, 16)
    ch = _FakeClickHouse()

    def _exploding_batches():
        yield _FakeArrowTable([{"event_date": day, "total_views": 100}])
        raise ConnectionError("Simulated crash mid-batch load")

    with pytest.raises(ConnectionError, match="Simulated crash"):
        loader.publish_day_batches_atomically(
            ch_client=ch,
            database="wiki_obs_test",
            ch_table_short="gold_pageviews_daily",
            day=day,
            batches=_exploding_batches(),
            views_column="total_views",
            run_token="crash1",
        )

    # Target partition was NEVER altered or dropped; staging was cleaned up in finally
    assert not any("ALTER TABLE" in c for c in ch.commands)
    assert ch.commands[-1] == "DROP TABLE IF EXISTS wiki_obs_test._stg_gold_pageviews_daily_crash1"


def test_load_publication_manifest_reads_local_pinned_snapshots(tmp_path):
    loader = _import_loader()
    manifest_path = tmp_path / "latest.json"
    manifest_payload = {
        "run_id": "gold-20261207-abc123",
        "status": "COMMITTED",
        "tables": {
            "pageviews_daily": {"snapshot_id": 111},
            "hourly_traffic_summary": {"snapshot_id": 222},
            "pageviews_hourly_top": {"snapshot_id": 333},
            "attention_bursts": {"snapshot_id": 444},
        },
    }
    manifest_path.write_text(json.dumps(manifest_payload), encoding="utf-8")

    loaded = loader.load_publication_manifest(
        s3_client=None,
        bucket="wiki-obs-test",
        warehouse_prefix="iceberg-warehouse",
        manifest_uri=str(manifest_path),
    )
    assert loaded["run_id"] == "gold-20261207-abc123"
    assert loaded["tables"]["attention_bursts"]["snapshot_id"] == 444
