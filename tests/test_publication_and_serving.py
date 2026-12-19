from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import importlib
import json
from pathlib import Path
import re
import sys
import threading
import types

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


class _FakeArrowTable:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = list(rows)
        self.num_rows = len(self._rows)
        self.column_names = list(self._rows[0].keys()) if self._rows else []

    def __getitem__(self, col: str):
        class _Val:
            def __init__(self, v):
                self._v = v

            def as_py(self):
                return self._v

        return [_Val(r[col]) for r in self._rows]

    def slice(self, offset: int, length: int) -> "_FakeArrowTable":
        return _FakeArrowTable(self._rows[offset : offset + length])

    @staticmethod
    def from_batches(batches: list["_FakeArrowTable"]) -> "_FakeArrowTable":
        rows: list[dict] = []
        for b in batches:
            rows.extend(b._rows)
        return _FakeArrowTable(rows)


def _import_with_stubs(module_name: str, stubs: dict[str, types.ModuleType]):
    """Import a module with temporary sys.modules stubs, restoring absent real modules afterwards."""
    saved: dict[str, types.ModuleType | None] = {}
    for name, mod in stubs.items():
        saved[name] = sys.modules.get(name)
        if name not in sys.modules:
            sys.modules[name] = mod
    try:
        return importlib.import_module(module_name)
    finally:
        for name, orig in saved.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig


def _make_serving_stubs() -> dict[str, types.ModuleType]:
    fake_ch = types.ModuleType("clickhouse_connect")
    fake_ch.get_client = lambda **kwargs: None

    fake_pa = types.ModuleType("pyarrow")
    fake_pa.Table = _FakeArrowTable
    fake_pa.array = lambda vals, type=None: list(vals)
    fake_pa.uint16 = lambda: "uint16"

    fake_pi = types.ModuleType("pyiceberg")
    fake_expr = types.ModuleType("pyiceberg.expressions")
    fake_expr.EqualTo = lambda col, val: (col, val)
    fake_tbl = types.ModuleType("pyiceberg.table")
    fake_tbl.StaticTable = types.SimpleNamespace(from_metadata=lambda uri, properties=None: None)

    return {
        "clickhouse_connect": fake_ch,
        "pyarrow": fake_pa,
        "pyiceberg": fake_pi,
        "pyiceberg.expressions": fake_expr,
        "pyiceberg.table": fake_tbl,
    }


def _import_loader():
    """Import serving.load_clickhouse with lightweight stubs if optional deps absent on host."""
    return _import_with_stubs("serving.load_clickhouse", _make_serving_stubs())


def _import_migrations():
    return importlib.import_module("serving.migrations")


def _import_gold_job():
    return importlib.import_module("processing.spark.jobs.gold_attention_metrics")


def _import_manifest_module():
    return importlib.import_module("processing.common.manifest")


def _make_dashboard_stubs() -> dict[str, types.ModuleType]:
    stubs = _make_serving_stubs()

    class _FakeCol:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def metric(self, *args, **kwargs):
            return None

        def markdown(self, *args, **kwargs):
            return None

    def _cache_data(*args, **kwargs):
        if len(args) == 1 and callable(args[0]) and not kwargs:
            return args[0]

        def _decorator(fn):
            fn.clear = lambda: None
            return fn

        return _decorator

    _cache_data.clear = lambda: None  # type: ignore[attr-defined]

    fake_st = types.ModuleType("streamlit")
    fake_st.cache_data = _cache_data
    fake_st.session_state = {}
    fake_st.set_page_config = lambda **kw: None
    fake_st.columns = lambda spec: [_FakeCol() for _ in (spec if isinstance(spec, list) else range(spec))]
    fake_st.title = lambda *a, **kw: None
    fake_st.button = lambda *a, **kw: False
    fake_st.warning = lambda *a, **kw: None
    fake_st.error = lambda *a, **kw: None
    fake_st.caption = lambda *a, **kw: None
    fake_st.info = lambda *a, **kw: None
    fake_st.subheader = lambda *a, **kw: None
    fake_st.plotly_chart = lambda *a, **kw: None
    fake_st.dataframe = lambda *a, **kw: None
    fake_st.markdown = lambda *a, **kw: None
    fake_st.expander = lambda *a, **kw: _FakeCol()
    fake_st.sidebar = _FakeCol()
    fake_st.selectbox = lambda *a, **kw: None
    fake_st.slider = lambda *a, **kw: 20
    fake_st.rerun = lambda: None
    fake_st.stop = lambda: None

    fake_pd = types.ModuleType("pandas")
    fake_pd.DataFrame = object
    fake_px = types.ModuleType("plotly.express")
    fake_plotly = types.ModuleType("plotly")
    fake_plotly.express = fake_px

    stubs.update(
        {
            "streamlit": fake_st,
            "pandas": fake_pd,
            "plotly": fake_plotly,
            "plotly.express": fake_px,
        }
    )
    return stubs


def _import_dashboard():
    return _import_with_stubs("serving.dashboard", _make_dashboard_stubs())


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


class _QueryRes:
    def __init__(self, rows: list[tuple]):
        self.result_rows = rows
        self.first_row = rows[0] if rows else None


class _StatefulFakeClickHouse:
    """Thread-safe in-memory ClickHouse simulation supporting T1 generations & T2 migrations."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.databases: set[str] = set()
        # tables[db][tbl] = {"engine": str, "partition_key": str, "sorting_key": str, "ddl": str, "cols": [(name, type)], "rows": [dict]}
        self.tables: dict[str, dict[str, dict]] = {}
        # views[db][name] = {"ddl": str}
        self.views: dict[str, dict[str, dict]] = {}
        self.commands: list[str] = []
        self.on_command = None  # optional callback(sql) for fault injection

    def _split_fqn(self, fqn: str) -> tuple[str, str]:
        db, _, tbl = fqn.strip().partition(".")
        return db, tbl

    def _ensure_db(self, db: str) -> None:
        self.databases.add(db)
        self.tables.setdefault(db, {})
        self.views.setdefault(db, {})

    @staticmethod
    def _parse_create_table(sql: str) -> tuple[str, str, str, list[tuple[str, str]], str, str]:
        m = re.match(
            r"CREATE TABLE(?:\s+IF NOT EXISTS)?\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+AS\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)",
            sql,
            flags=re.IGNORECASE,
        )
        if m:
            return "AS", m.group(1), m.group(2), [], "", ""

        m = re.match(
            r"CREATE TABLE(?:\s+IF NOT EXISTS)?\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s*\((.*)\)\s*ENGINE\s*=\s*([A-Za-z0-9_]+)\(\)(.*)",
            sql,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not m:
            raise AssertionError(f"Unsupported CREATE TABLE SQL in fake CH: {sql}")
        fqn = m.group(1)
        cols_raw = m.group(2)
        engine = m.group(3)
        tail = m.group(4)

        cols: list[tuple[str, str]] = []
        for line in cols_raw.split("\n"):
            cleaned = line.strip().rstrip(",")
            if not cleaned:
                continue
            parts = cleaned.split(None, 1)
            cols.append((parts[0], parts[1]))

        part_m = re.search(r"PARTITION BY\s+(.+?)(?:\nORDER BY|\s+ORDER BY|$)", tail, flags=re.IGNORECASE | re.DOTALL)
        ord_m = re.search(r"ORDER BY\s+(.+)$", tail, flags=re.IGNORECASE | re.DOTALL)
        part_key = part_m.group(1).strip() if part_m else ""
        sort_key = ord_m.group(1).strip() if ord_m else ""
        return "DDL", fqn, engine, cols, part_key, sort_key

    def add_legacy_table(
        self,
        db: str,
        tbl: str,
        engine: str,
        partition_key: str,
        sorting_key: str,
        cols: list[tuple[str, str]],
        rows: list[dict],
    ) -> None:
        with self.lock:
            self._ensure_db(db)
            self.tables[db][tbl] = {
                "engine": engine,
                "partition_key": partition_key,
                "sorting_key": sorting_key,
                "ddl": f"CREATE TABLE {db}.{tbl} (...) ENGINE = {engine}()",
                "cols": list(cols),
                "rows": [dict(r) for r in rows],
            }

    def add_legacy_mv(self, db: str, name: str, ddl: str) -> None:
        with self.lock:
            self._ensure_db(db)
            self.views[db][name] = {"ddl": ddl}

    def command(self, sql: str) -> None:
        norm = " ".join(sql.split())
        if self.on_command is not None:
            self.on_command(norm)
        with self.lock:
            self.commands.append(norm)
            if norm.upper().startswith("CREATE DATABASE IF NOT EXISTS "):
                db = norm.split()[-1]
                self._ensure_db(db)
                return

            if norm.upper().startswith("DROP TABLE IF EXISTS "):
                db, tbl = self._split_fqn(norm.split()[-1])
                self.tables.get(db, {}).pop(tbl, None)
                return

            if norm.upper().startswith("DROP VIEW IF EXISTS "):
                db, vw = self._split_fqn(norm.split()[-1])
                self.views.get(db, {}).pop(vw, None)
                return

            if norm.upper().startswith("CREATE MATERIALIZED VIEW "):
                m = re.match(r"CREATE MATERIALIZED VIEW(?:\s+IF NOT EXISTS)?\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm, re.IGNORECASE)
                assert m
                db, vw = self._split_fqn(m.group(1))
                self._ensure_db(db)
                self.views[db][vw] = {"ddl": norm}
                return

            if norm.upper().startswith("CREATE TABLE"):
                kind, fqn, engine_or_src, cols, part_key, sort_key = self._parse_create_table(sql)
                db, tbl = self._split_fqn(fqn)
                self._ensure_db(db)
                if "IF NOT EXISTS" in norm.upper() and tbl in self.tables[db]:
                    return
                if kind == "AS":
                    sdb, stbl = self._split_fqn(engine_or_src)
                    src = self.tables[sdb][stbl]
                    self.tables[db][tbl] = {
                        "engine": src["engine"],
                        "partition_key": src["partition_key"],
                        "sorting_key": src["sorting_key"],
                        "ddl": src["ddl"],
                        "cols": list(src["cols"]),
                        "rows": [],
                    }
                else:
                    self.tables[db][tbl] = {
                        "engine": engine_or_src,
                        "partition_key": part_key,
                        "sorting_key": sort_key,
                        "ddl": norm,
                        "cols": cols,
                        "rows": [],
                    }
                return

            if norm.upper().startswith("RENAME TABLE "):
                body = norm[len("RENAME TABLE ") :]
                pairs = [p.strip() for p in body.split(",")]
                moves: list[tuple[tuple[str, str], tuple[str, str], dict]] = []
                for pair in pairs:
                    src_fqn, dst_fqn = [x.strip() for x in re.split(r"\s+TO\s+", pair, flags=re.IGNORECASE)]
                    sdb, stbl = self._split_fqn(src_fqn)
                    ddb, dtbl = self._split_fqn(dst_fqn)
                    moves.append(((sdb, stbl), (ddb, dtbl), self.tables[sdb][stbl]))
                for (sdb, stbl), _, _ in moves:
                    self.tables[sdb].pop(stbl)
                for _, (ddb, dtbl), meta in moves:
                    self._ensure_db(ddb)
                    self.tables[ddb][dtbl] = meta
                return

            m_rep = re.match(
                r"ALTER TABLE\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+REPLACE PARTITION\s+'([^']+)'\s+FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)",
                norm,
                flags=re.IGNORECASE,
            )
            if m_rep:
                ddb, dtbl = self._split_fqn(m_rep.group(1))
                day_str = m_rep.group(2)
                sdb, stbl = self._split_fqn(m_rep.group(3))
                dst_rows = self.tables[ddb][dtbl]["rows"]
                src_rows = self.tables[sdb][stbl]["rows"]
                kept = [r for r in dst_rows if str(r.get("event_date")) != day_str]
                copied = [dict(r) for r in src_rows if str(r.get("event_date")) == day_str]
                self.tables[ddb][dtbl]["rows"] = kept + copied
                return

            m_drop_part = re.match(
                r"ALTER TABLE\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+DROP PARTITION\s+'([^']+)'",
                norm,
                flags=re.IGNORECASE,
            )
            if m_drop_part:
                ddb, dtbl = self._split_fqn(m_drop_part.group(1))
                day_str = m_drop_part.group(2)
                self.tables[ddb][dtbl]["rows"] = [
                    r for r in self.tables[ddb][dtbl]["rows"] if str(r.get("event_date")) != day_str
                ]
                return

            if norm.upper().startswith("INSERT INTO "):
                self._exec_insert_select(norm)
                return

            raise AssertionError(f"Unhandled SQL command in fake CH: {norm}")

    def _exec_insert_select(self, norm: str) -> None:
        # Case 1: summary aggregation from _stg_gold_pageviews_daily
        m_sum = re.match(
            r"INSERT INTO\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+SELECT\s+event_date,\s+language,\s+sum\(total_views\).*FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+WHERE\s+event_date\s*=\s*toDate\('([^']+)'\)\s+GROUP BY",
            norm,
            flags=re.IGNORECASE,
        )
        if m_sum:
            ddb, dtbl = self._split_fqn(m_sum.group(1))
            sdb, stbl = self._split_fqn(m_sum.group(2))
            day_str = m_sum.group(3)
            grouped: dict[tuple, dict] = {}
            for r in self.tables[sdb][stbl]["rows"]:
                if str(r.get("event_date")) != day_str:
                    continue
                k = (r["event_date"], r["language"])
                acc = grouped.setdefault(
                    k,
                    {
                        "event_date": r["event_date"],
                        "language": r["language"],
                        "total_views": 0,
                        "desktop_views": 0,
                        "mobile_views": 0,
                        "page_count": 0,
                    },
                )
                acc["total_views"] += int(r["total_views"])
                acc["desktop_views"] += int(r.get("desktop_views", 0))
                acc["mobile_views"] += int(r.get("mobile_views", 0))
                acc["page_count"] += 1
            self.tables[ddb][dtbl]["rows"].extend(grouped.values())
            return

        # Case 2: migration copy INSERT INTO db._mig_v2_tbl (cols...) SELECT exprs... FROM db.tbl [FINAL]
        m_mig = re.match(
            r"INSERT INTO\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s*\(([^)]+)\)\s*SELECT\s+(.+?)\s+FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?:\s+FINAL)?$",
            norm,
            flags=re.IGNORECASE,
        )
        if m_mig:
            ddb, dtbl = self._split_fqn(m_mig.group(1))
            target_cols = [c.strip() for c in m_mig.group(2).split(",")]
            select_exprs = [e.strip() for e in m_mig.group(3).split(",")]
            sdb, stbl = self._split_fqn(m_mig.group(4))
            src_rows = self.tables[sdb][stbl]["rows"]
            for r in src_rows:
                new_row: dict = {}
                for col, expr in zip(target_cols, select_exprs):
                    if expr in r:
                        new_row[col] = r[expr]
                    elif expr.startswith("toUInt"):
                        new_row[col] = 0
                    elif expr.startswith("toFloat"):
                        new_row[col] = 0.0
                    elif expr == "''":
                        new_row[col] = ""
                    elif expr.startswith("'") and expr.endswith("'"):
                        new_row[col] = expr.strip("'")
                    elif expr.startswith("now64"):
                        new_row[col] = datetime.now(timezone.utc)
                    else:
                        new_row[col] = r.get(expr)
                self.tables[ddb][dtbl]["rows"].append(new_row)
            return

        # Case 3: SELECT * FROM
        m_all = re.match(
            r"INSERT INTO\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)\s+SELECT\s+\*\s+FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)$",
            norm,
            flags=re.IGNORECASE,
        )
        if m_all:
            ddb, dtbl = self._split_fqn(m_all.group(1))
            sdb, stbl = self._split_fqn(m_all.group(2))
            self.tables[ddb][dtbl]["rows"].extend(dict(r) for r in self.tables[sdb][stbl]["rows"])
            return

        raise AssertionError(f"Unhandled INSERT SQL in fake CH: {norm}")

    def insert(self, table: str, rows: list[list], column_names: list[str]) -> None:
        with self.lock:
            db, tbl = self._split_fqn(table)
            for row_vals in rows:
                self.tables[db][tbl]["rows"].append(dict(zip(column_names, row_vals)))

    def insert_arrow(self, table: str, arrow_tbl: _FakeArrowTable) -> None:
        with self.lock:
            db, tbl = self._split_fqn(table)
            self.tables[db][tbl]["rows"].extend(dict(r) for r in arrow_tbl._rows)

    def query(self, sql: str, parameters: dict | None = None):
        norm = " ".join(sql.split())
        with self.lock:
            if "FROM system.tables" in norm:
                if "coalesce(sum(total_bytes), 0)" in norm:
                    return _QueryRes([(0,)])
                m = re.search(r"database\s*=\s*'([^']+)'", norm)
                db = m.group(1) if m else ""
                out = []
                for name, meta in self.tables.get(db, {}).items():
                    out.append((name, meta["engine"], meta["partition_key"], meta["sorting_key"], meta["ddl"]))
                for name, meta in self.views.get(db, {}).items():
                    out.append((name, "MaterializedView", "", "", meta["ddl"]))
                return _QueryRes(out)

            if "FROM system.columns" in norm:
                m = re.search(r"database\s*=\s*'([^']+)'", norm)
                db = m.group(1) if m else ""
                out = []
                for tbl, meta in self.tables.get(db, {}).items():
                    for col, dtype in meta["cols"]:
                        out.append((tbl, col, dtype))
                return _QueryRes(out)

            if "FROM system.parts" in norm:
                m_db = re.search(r"database\s*=\s*'([^']+)'", norm)
                m_tbl = re.search(r"table\s*=\s*'([^']+)'", norm)
                db = m_db.group(1) if m_db else ""
                tbl = m_tbl.group(1) if m_tbl else ""
                rows = self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                parts = sorted({str(r["event_date"]) for r in rows if "event_date" in r})
                return _QueryRes([(p,) for p in parts])

            if "schema_migrations" in norm and "SELECT version, status" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                rows = sorted(
                    self.tables.get(db, {}).get(tbl, {}).get("rows", []),
                    key=lambda r: (r["applied_at"], r["version"]),
                    reverse=True,
                )
                if "LIMIT 1" in norm:
                    rows = rows[:1]
                return _QueryRes([(r["version"], r["status"]) for r in rows])

            if "schema_migrations" in norm and "SELECT metadata_json" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                m_tag = re.search(r"backup_tag\s*=\s*'([^']+)'", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                tag = m_tag.group(1) if m_tag else ""
                rows = [
                    r
                    for r in self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                    if r.get("backup_tag") == tag and r.get("status") == "APPLIED"
                ]
                return _QueryRes([(r["metadata_json"],) for r in rows[:1]])

            if "top_views > s.total_views" in norm:
                return _QueryRes([(0,)])

            if "stream_publication_log" in norm and "SELECT generation_id, run_id, table_prefix" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                rows = [
                    r
                    for r in self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                    if r.get("status") == "COMMITTED" and r.get("table_prefix") and r.get("generation_id")
                ]
                rows.sort(key=lambda r: (r["published_at"], r.get("generation_id", ""), r["run_id"]), reverse=True)
                return _QueryRes(
                    [
                        (
                            r["generation_id"],
                            r["run_id"],
                            r["table_prefix"],
                            r["published_at"],
                            r["snapshots_json"],
                        )
                        for r in rows
                    ]
                )

            if "stream_publication_log" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                rows = list(self.tables.get(db, {}).get(tbl, {}).get("rows", []))
                rows.sort(key=lambda r: (r["published_at"], r.get("generation_id", ""), r["run_id"]), reverse=True)
                if "LIMIT 1" in norm:
                    rows = rows[:1]
                return _QueryRes(
                    [
                        (
                            r["run_id"],
                            r.get("session_id", ""),
                            r.get("generation_id", ""),
                            r.get("table_prefix", ""),
                            r["published_at"],
                            r.get("start_hour", ""),
                            r.get("end_hour", ""),
                            r.get("cutoff_hour", ""),
                            r.get("publication_status", "provisional"),
                            r.get("coverage_scope", "full"),
                            r.get("expected_hours", 0),
                            r.get("complete_hours", 0),
                            r.get("in_progress_hours", 0),
                            r.get("missing_hours", 0),
                            r.get("zero_view_hours", 0),
                            r.get("manifest_uri", ""),
                            r["status"],
                            r["snapshots_json"],
                        )
                        for r in rows
                    ]
                )

            if "publication_log" in norm and "SELECT count()" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                rows = [
                    r
                    for r in self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                    if r.get("status") == "COMMITTED" and r.get("table_prefix") and r.get("generation_id")
                ]
                return _QueryRes([(len(rows),)])

            if "publication_log" in norm and "SELECT generation_id, run_id, table_prefix" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                rows = [
                    r
                    for r in self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                    if r.get("status") == "COMMITTED" and r.get("table_prefix") and r.get("generation_id")
                ]
                rows.sort(key=lambda r: (r["published_at"], r.get("generation_id", ""), r["run_id"]), reverse=True)
                return _QueryRes(
                    [
                        (
                            r["generation_id"],
                            r["run_id"],
                            r["table_prefix"],
                            r["published_at"],
                            r["snapshots_json"],
                        )
                        for r in rows
                    ]
                )

            if "publication_log" in norm and "SELECT run_id, generation_id, table_prefix" in norm:
                m_tbl = re.search(r"FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)", norm)
                db, tbl = self._split_fqn(m_tbl.group(1))
                allowed_statuses = (
                    {"COMMITTED", "ROLLBACK"}
                    if "IN ('COMMITTED', 'ROLLBACK')" in norm
                    else {"COMMITTED"}
                )
                rows = [
                    r
                    for r in self.tables.get(db, {}).get(tbl, {}).get("rows", [])
                    if r.get("status") in allowed_statuses
                ]
                rows.sort(key=lambda r: (r["published_at"], r.get("generation_id", ""), r["run_id"]), reverse=True)
                if "LIMIT 1" in norm:
                    rows = rows[:1]
                return _QueryRes(
                    [
                        (
                            r["run_id"],
                            r.get("generation_id", ""),
                            r.get("table_prefix", ""),
                            r["published_at"],
                            r["start_date"],
                            r["end_date"],
                            r.get("cutoff_hour", ""),
                            r.get("publication_status", ""),
                            r.get("coverage_status", ""),
                            r.get("expected_hours", 0),
                            r.get("available_hours", 0),
                            r.get("manifest_uri", ""),
                            r["status"],
                            r["snapshots_json"],
                        )
                        for r in rows
                    ]
                )

            m_mm = re.match(
                r"SELECT toString\(min\(event_date\)\), toString\(max\(event_date\)\) FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)",
                norm,
            )
            if m_mm:
                db, tbl = self._split_fqn(m_mm.group(1))
                dates = [str(r["event_date"]) for r in self.tables[db][tbl]["rows"]]
                return _QueryRes([(min(dates), max(dates))])

            m_agg = re.match(
                r"SELECT count\(\)(?:, coalesce\(sum\(([^)]+)\), 0\))? FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?:\s+FINAL)?(?:\s+WHERE event_date BETWEEN toDate\('([^']+)'\) AND toDate\('([^']+)'\))?$",
                norm,
            )
            if m_agg:
                sum_col = m_agg.group(1)
                db, tbl = self._split_fqn(m_agg.group(2))
                s_d = m_agg.group(3)
                e_d = m_agg.group(4)
                rows = self.tables[db][tbl]["rows"]
                if s_d and e_d:
                    rows = [r for r in rows if s_d <= str(r["event_date"]) <= e_d]
                if sum_col:
                    return _QueryRes([(len(rows), sum(int(r.get(sum_col, 0)) for r in rows))])
                return _QueryRes([(len(rows),)])

            m_sum_only = re.match(
                r"SELECT coalesce\(sum\(([^)]+)\), 0\) FROM\s+([A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?:\s+WHERE event_date BETWEEN toDate\('([^']+)'\) AND toDate\('([^']+)'\))?$",
                norm,
            )
            if m_sum_only:
                sum_col = m_sum_only.group(1)
                db, tbl = self._split_fqn(m_sum_only.group(2))
                s_d = m_sum_only.group(3)
                e_d = m_sum_only.group(4)
                rows = self.tables[db][tbl]["rows"]
                if s_d and e_d:
                    rows = [r for r in rows if s_d <= str(r["event_date"]) <= e_d]
                return _QueryRes([(sum(int(r.get(sum_col, 0)) for r in rows),)])

            raise AssertionError(f"Unhandled query SQL in fake CH: {norm}")


# ---------------------------------------------------------------------------
# Existing baseline tests (preserved intact)
# ---------------------------------------------------------------------------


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
    assert "CREATE TABLE IF NOT EXISTS wiki_obs.schema_migrations" in active_ddl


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


# ---------------------------------------------------------------------------
# T1: Multi-table atomic generation publish, concurrent readers, crash, empty, GC
# ---------------------------------------------------------------------------


def _make_generation_sync_mocks(monkeypatch, loader, day_data_by_table: dict[str, dict[str, list[dict]]]):
    """Patch Iceberg/credential helpers in loader to return deterministic Arrow data per table & day."""
    monkeypatch.setattr(
        loader,
        "get_iceberg_s3_properties_with_expiry",
        lambda region: ({"s3.region": region}, None, None),
    )

    class _FakeScan:
        def __init__(self, rows: list[dict]):
            self._rows = rows

        def to_arrow_batch_reader(self):
            if not self._rows:
                return iter([])
            return iter([_FakeArrowTable(self._rows)])

    class _FakeStaticTbl:
        def __init__(self, table_name: str):
            self._table_name = table_name

        def scan(self, row_filter=None, snapshot_id=None):
            _col, day_str = row_filter
            rows = day_data_by_table.get(self._table_name, {}).get(day_str, [])
            return _FakeScan(rows)

    monkeypatch.setattr(
        loader,
        "load_iceberg_static_table",
        lambda s3_client, bucket, region, namespace, table, **kw: _FakeStaticTbl(table),
    )


def _sample_day_payload(day: date, total_views: int) -> dict[str, dict[str, list[dict]]]:
    d_str = day.isoformat()
    return {
        "pageviews_daily": {
            d_str: [
                {
                    "event_date": day,
                    "language": "en",
                    "page_title": f"Page_{total_views}",
                    "total_views": total_views,
                    "desktop_views": total_views // 2,
                    "mobile_views": total_views - (total_views // 2),
                }
            ]
        },
        "hourly_traffic_summary": {
            d_str: [
                {
                    "event_date": day,
                    "language": "en",
                    "total_views": total_views,
                    "desktop_views": total_views // 2,
                    "mobile_views": total_views - (total_views // 2),
                    "page_count": 1,
                }
            ]
        },
        "pageviews_hourly_top": {
            d_str: [
                {
                    "event_date": day,
                    "language": "en",
                    "page_title": f"Page_{total_views}",
                    "hourly_views": total_views,
                    "hourly_rank": 1,
                }
            ]
        },
        "attention_bursts": {
            d_str: [
                {
                    "event_date": day,
                    "language": "en",
                    "page_title": f"Page_{total_views}",
                    "hourly_views": total_views,
                    "baseline_observed_hours": 24,
                    "burst_active_hours": 1,
                }
            ]
        },
    }


class _MemoryS3Pins:
    def __init__(self):
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
        self.objects[(Bucket, Key)] = Body if isinstance(Body, bytes) else Body.encode("utf-8")
        return {"ETag": '"pin-etag"'}


def test_t1_multi_table_generation_publish_concurrent_readers_crash_and_empty(monkeypatch):
    loader = _import_loader()
    migrations = _import_migrations()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_t1"
    loader.ensure_clickhouse_schema(ch, database=db)
    s3 = _MemoryS3Pins()

    d1 = date(2026, 11, 15)
    d2 = date(2026, 11, 16)

    # 1. Publish initial generation gen_1 on d1 (views=100) and d2 (views=200)
    payload_gen1 = {}
    p1 = _sample_day_payload(d1, 100)
    p2 = _sample_day_payload(d2, 200)
    for k in p1:
        payload_gen1[k] = {**p1[k], **p2[k]}
    _make_generation_sync_mocks(monkeypatch, loader, payload_gen1)

    res1 = loader.publish_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="wiki-obs-test",
        region="sg-sin-1",
        start_date=d1,
        end_date=d2,
        database=db,
    )
    gen1_prefix = res1["table_prefix"]

    # 2. Publish gen_2 updating ONLY d2 (views=999) while concurrent readers poll active generation
    payload_gen2 = _sample_day_payload(d2, 999)
    _make_generation_sync_mocks(monkeypatch, loader, payload_gen2)

    observed_snapshots: list[tuple[str, int, int, int]] = []
    stop_readers = threading.Event()

    def _reader_loop():
        while not stop_readers.is_set():
            gen = migrations.resolve_active_generation(ch, database=db)
            assert gen is not None
            pref = gen["table_prefix"]
            with ch.lock:
                daily_sum = sum(
                    r["total_views"] for r in ch.tables[db][f"{pref}gold_pageviews_daily"]["rows"]
                )
                summ_sum = sum(
                    r["total_views"] for r in ch.tables[db][f"{pref}daily_traffic_summary"]["rows"]
                )
                hourly_sum = sum(
                    r["total_views"] for r in ch.tables[db][f"{pref}gold_hourly_traffic_summary"]["rows"]
                )
            # Reader must ALWAYS observe consistent cross-table totals (gen1=300 or gen2=1099, never mixed)
            assert daily_sum == summ_sum == hourly_sum
            assert daily_sum in (300, 1099)
            observed_snapshots.append((pref, daily_sum, summ_sum, hourly_sum))

    reader = threading.Thread(target=_reader_loop)
    reader.start()
    try:
        res2 = loader.publish_generation_atomically(
            s3_client=s3,
            ch_client=ch,
            bucket="wiki-obs-test",
            region="sg-sin-1",
            start_date=d2,
            end_date=d2,
            database=db,
        )
    finally:
        stop_readers.set()
        reader.join(timeout=5)

    gen2_prefix = res2["table_prefix"]
    assert gen2_prefix != gen1_prefix
    assert len(observed_snapshots) > 0
    # Untouched partition d1 was preserved in gen2 alongside updated d2!
    active_after = migrations.resolve_active_generation(ch, database=db)
    assert active_after["table_prefix"] == gen2_prefix
    d1_rows = [r for r in ch.tables[db][f"{gen2_prefix}gold_pageviews_daily"]["rows"] if r["event_date"] == d1]
    d2_rows = [r for r in ch.tables[db][f"{gen2_prefix}gold_pageviews_daily"]["rows"] if r["event_date"] == d2]
    assert d1_rows[0]["total_views"] == 100
    assert d2_rows[0]["total_views"] == 999

    # 3. Simulated crash mid-publish (fail after 2 tables) cleans up uncommitted pub_{new}_* and preserves gen2
    orig_sync = loader.sync_table
    sync_calls = {"n": 0}

    def _failing_sync(*args, **kwargs):
        sync_calls["n"] += 1
        if sync_calls["n"] == 3:
            raise RuntimeError("Simulated crash after 2 of 4 Gold tables")
        return orig_sync(*args, **kwargs)

    monkeypatch.setattr(loader, "sync_table", _failing_sync)
    with pytest.raises(RuntimeError, match="Simulated crash"):
        loader.publish_generation_atomically(
            s3_client=s3,
            ch_client=ch,
            bucket="wiki-obs-test",
            region="sg-sin-1",
            start_date=d2,
            end_date=d2,
            database=db,
        )
    monkeypatch.setattr(loader, "sync_table", orig_sync)

    # No orphaned uncommitted pub_* tables remain; active generation is still gen2
    pub_prefixes_in_db = {
        t.split("gold_pageviews_daily")[0]
        for t in ch.tables[db]
        if t.startswith("pub_") and t.endswith("gold_pageviews_daily")
    }
    assert pub_prefixes_in_db == {gen1_prefix, gen2_prefix}
    assert migrations.resolve_active_generation(ch, database=db)["table_prefix"] == gen2_prefix

    # 4. Empty publication on d2 drops d2 rows in new generation while preserving d1
    _make_generation_sync_mocks(monkeypatch, loader, {k: {} for k in payload_gen2})
    res3 = loader.publish_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="wiki-obs-test",
        region="sg-sin-1",
        start_date=d2,
        end_date=d2,
        database=db,
    )
    gen3_prefix = res3["table_prefix"]
    for short in ("gold_pageviews_daily", "daily_traffic_summary", "gold_hourly_traffic_summary"):
        rows = ch.tables[db][f"{gen3_prefix}{short}"]["rows"]
        assert [r["event_date"] for r in rows] == [d1]


def test_t1_gc_old_generations_respects_retain_grace_and_ignores_legacy():
    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_gc"
    loader.ensure_clickhouse_schema(ch, database=db)
    s3 = _MemoryS3Pins()

    now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
    # Legacy row with empty table_prefix MUST be ignored by GC
    loader.record_publication(
        ch_client=ch,
        database=db,
        run_id="legacy-v1-run",
        start_date=date(2026, 11, 1),
        end_date=date(2026, 11, 1),
        snapshots={"pageviews_daily": 1},
        generation_id="legacy-v1-run",
        table_prefix="",
        published_at=now - timedelta(days=30),
    )

    prefixes: list[str] = []
    # Create 4 generations:
    # idx 0 (newest): age 5m -> retained by count & grace
    # idx 1: age 20m -> retained by count (retain_generations=2)
    # idx 2: age 30m -> outside retain_generations=2, BUT inside gc_grace_seconds=3600 -> MUST be kept!
    # idx 3 (oldest): age 2h -> outside retain_generations=2 AND outside gc_grace_seconds=3600 -> DROPPED!
    ages = [timedelta(minutes=5), timedelta(minutes=20), timedelta(minutes=30), timedelta(hours=2)]
    for i, age in enumerate(ages):
        pref = f"pub_g_{i}_"
        prefixes.append(pref)
        for short in ("gold_pageviews_daily", "daily_traffic_summary", "gold_hourly_traffic_summary", "gold_pageviews_hourly_top", "gold_attention_bursts"):
            ch.command(f"CREATE TABLE {db}.{pref}{short} AS {db}.{short}")
        loader.record_publication(
            ch_client=ch,
            database=db,
            run_id=f"run-{i}",
            start_date=date(2026, 11, 16),
            end_date=date(2026, 11, 16),
            snapshots={"pageviews_daily": 100 + i},
            generation_id=f"gen-{i}",
            table_prefix=pref,
            published_at=now - age,
        )

    dropped = loader.gc_old_generations(
        ch_client=ch,
        database=db,
        retain_generations=2,
        gc_grace_seconds=3600,
        s3_client=s3,
        bucket="wiki-obs-test",
        warehouse_prefix="iceberg-warehouse",
        now_utc=now,
    )
    assert dropped == [prefixes[3]]
    for short in ("gold_pageviews_daily", "daily_traffic_summary"):
        assert f"{prefixes[3]}{short}" not in ch.tables[db]
        assert f"{prefixes[2]}{short}" in ch.tables[db]
        assert f"{prefixes[1]}{short}" in ch.tables[db]
        assert f"{prefixes[0]}{short}" in ch.tables[db]

    # Active pins written to S3 for the 3 retained generations
    pins_raw = s3.objects[("wiki-obs-test", "iceberg-warehouse/manifests/serving/active_pins.json")]
    pins_doc = json.loads(pins_raw.decode("utf-8"))
    assert [g["generation_id"] for g in pins_doc["retained_generations"]] == ["gen-0", "gen-1", "gen-2"]


# ---------------------------------------------------------------------------
# T2: ClickHouse v1 -> v2 migration, pre-mutation rejection, and rollback
# ---------------------------------------------------------------------------


def _seed_v1_database(ch: _StatefulFakeClickHouse, db: str) -> None:
    d = date(2026, 11, 16)
    hr = datetime(2026, 11, 16, 10, 0, tzinfo=timezone.utc)
    ch.add_legacy_table(
        db,
        "gold_pageviews_daily",
        engine="ReplacingMergeTree",
        partition_key="toYYYYMM(event_date)",
        sorting_key="(language, event_date, daily_rank, page_title)",
        cols=[
            ("event_date", "Date"),
            ("language", "LowCardinality(String)"),
            ("page_title", "String"),
            ("total_views", "UInt64"),
            ("desktop_views", "UInt64"),
            ("mobile_views", "UInt64"),
            ("active_hours", "UInt16"),
            ("peak_hourly_views", "UInt64"),
            ("daily_rank", "UInt32"),
            ("computed_at", "DateTime64(3, 'UTC')"),
        ],
        rows=[
            {
                "event_date": d,
                "language": "en",
                "page_title": "Python",
                "total_views": 500,
                "desktop_views": 200,
                "mobile_views": 300,
                "active_hours": 10,
                "peak_hourly_views": 80,
                "daily_rank": 1,
                "computed_at": hr,
            }
        ],
    )
    ch.add_legacy_table(
        db,
        "gold_attention_bursts",
        engine="ReplacingMergeTree",
        partition_key="toYYYYMM(event_date)",
        sorting_key="(language, attention_type, event_date, page_title)",
        cols=[
            ("event_date", "Date"),
            ("event_hour", "DateTime('UTC')"),
            ("language", "LowCardinality(String)"),
            ("page_title", "String"),
            ("hourly_views", "UInt64"),
            ("baseline_mean", "Float64"),
            ("baseline_std", "Float64"),
            ("z_score", "Float64"),
            ("growth_ratio", "Float64"),
            ("episode_id", "UInt64"),
            ("burst_duration_hours", "UInt16"),
            ("episode_count", "UInt16"),
            ("attention_type", "LowCardinality(String)"),
            ("computed_at", "DateTime64(3, 'UTC')"),
        ],
        rows=[
            {
                "event_date": d,
                "event_hour": hr,
                "language": "en",
                "page_title": "Python",
                "hourly_views": 120,
                "baseline_mean": 20.0,
                "baseline_std": 5.0,
                "z_score": 20.0,
                "growth_ratio": 5.8,
                "episode_id": 1,
                "burst_duration_hours": 2,
                "episode_count": 1,
                "attention_type": "short_lived",
                "computed_at": hr,
            }
        ],
    )
    ch.add_legacy_table(
        db,
        "daily_traffic_summary",
        engine="MergeTree",
        partition_key="toYYYYMM(event_date)",
        sorting_key="(event_date, language)",
        cols=[
            ("event_date", "Date"),
            ("language", "LowCardinality(String)"),
            ("total_views", "UInt64"),
            ("desktop_views", "UInt64"),
            ("mobile_views", "UInt64"),
            ("page_count", "UInt64"),
        ],
        rows=[
            {
                "event_date": d,
                "language": "en",
                "total_views": 500,
                "desktop_views": 200,
                "mobile_views": 300,
                "page_count": 1,
            }
        ],
    )
    ch.add_legacy_table(
        db,
        "publication_log",
        engine="MergeTree",
        partition_key="",
        sorting_key="(published_at, run_id)",
        cols=[
            ("run_id", "String"),
            ("published_at", "DateTime64(3, 'UTC')"),
            ("start_date", "Date"),
            ("end_date", "Date"),
            ("status", "LowCardinality(String)"),
            ("snapshots_json", "String"),
        ],
        rows=[
            {
                "run_id": "v1-old-run",
                "published_at": hr,
                "start_date": d,
                "end_date": d,
                "status": "COMMITTED",
                "snapshots_json": "{}",
            }
        ],
    )
    ch.add_legacy_mv(
        db,
        "mv_daily_traffic_summary",
        f"CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.mv_daily_traffic_summary TO {db}.daily_traffic_summary AS SELECT event_date, language FROM {db}.gold_pageviews_daily",
    )


def test_t2_clickhouse_v1_to_v2_migration_preserves_rows_and_supports_rollback():
    migrations = _import_migrations()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_mig"
    _seed_v1_database(ch, db)

    res = migrations.ensure_and_migrate_clickhouse_schema(ch, database=db)
    assert res["status"] == "migrated"
    assert res["version"] == 2
    assert res["backup_tag"].startswith("v1_")
    assert res["seeded_generation_id"] is not None
    assert "mv_daily_traffic_summary" not in ch.views[db]

    # v2 schema properties and zero lost rows
    assert ch.tables[db]["gold_pageviews_daily"]["engine"] == "MergeTree"
    assert ch.tables[db]["gold_pageviews_daily"]["partition_key"] == "event_date"
    assert len(ch.tables[db]["gold_pageviews_daily"]["rows"]) == 1
    assert ch.tables[db]["gold_pageviews_daily"]["rows"][0]["total_views"] == 500
    assert ch.tables[db]["gold_attention_bursts"]["rows"][0]["baseline_observed_hours"] == 0
    assert ch.tables[db]["gold_attention_bursts"]["rows"][0]["burst_active_hours"] == 0

    # Active generation was seeded from migrated rows
    active_gen = migrations.resolve_active_generation(ch, database=db)
    assert active_gen is not None
    assert active_gen["generation_id"] == res["seeded_generation_id"]
    pref = active_gen["table_prefix"]
    assert ch.tables[db][f"{pref}gold_pageviews_daily"]["rows"][0]["total_views"] == 500

    # Rollback restores v1 ReplacingMergeTree, legacy MV, and records ROLLED_BACK
    rb = migrations.rollback_clickhouse_migration(ch, database=db, backup_tag=res["backup_tag"])
    assert rb["status"] == "rolled_back"
    assert ch.tables[db]["gold_pageviews_daily"]["engine"] == "ReplacingMergeTree"
    assert ch.tables[db]["gold_pageviews_daily"]["partition_key"] == "toYYYYMM(event_date)"
    assert "mv_daily_traffic_summary" in ch.views[db]
    assert ch.tables[db]["schema_migrations"]["rows"][-1]["status"] == "ROLLED_BACK"


def test_t2_clickhouse_migration_rejects_future_version_and_incompatible_schema_before_mutation():
    migrations = _import_migrations()

    # 1. schema_migrations version > 2 -> IncompatibleSchemaError before any mutation
    ch_future = _StatefulFakeClickHouse()
    ch_future.add_legacy_table(
        "db_fut",
        "schema_migrations",
        engine="MergeTree",
        partition_key="",
        sorting_key="(applied_at, version)",
        cols=[("version", "UInt32"), ("applied_at", "DateTime64(3, 'UTC')"), ("status", "String")],
        rows=[{"version": 99, "applied_at": datetime.now(timezone.utc), "status": "APPLIED"}],
    )
    with pytest.raises(migrations.IncompatibleSchemaError, match="version=99"):
        migrations.ensure_and_migrate_clickhouse_schema(ch_future, database="db_fut")
    assert ch_future.commands == []

    # 2. Missing mandatory key column (page_title) -> IncompatibleSchemaError before any mutation
    ch_bad_cols = _StatefulFakeClickHouse()
    ch_bad_cols.add_legacy_table(
        "db_bad",
        "gold_pageviews_daily",
        engine="MergeTree",
        partition_key="event_date",
        sorting_key="(language, event_date)",
        cols=[
            ("event_date", "Date"),
            ("language", "String"),
            ("total_views", "UInt64"),
            ("desktop_views", "UInt64"),
            ("mobile_views", "UInt64"),
        ],
        rows=[],
    )
    with pytest.raises(migrations.IncompatibleSchemaError, match="missing mandatory column 'page_title'"):
        migrations.ensure_and_migrate_clickhouse_schema(ch_bad_cols, database="db_bad")
    assert ch_bad_cols.commands == []


# ---------------------------------------------------------------------------
# T3 & T4: Strict Manifest, CLI Flag Validation, Gold Fencing & 4-Way Coverage
# ---------------------------------------------------------------------------


def _valid_v2_manifest() -> dict:
    return {
        "schema_version": 2,
        "run_id": "hourly-2026-11-16T16-20261116T180500Z",
        "fence_token": 7,
        "published_at": "2026-11-16T18:10:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3://wiki-obs-test/iceberg-warehouse",
        "start_date": "2026-11-16",
        "end_date": "2026-11-16",
        "cutoff_hour": "2026-11-16T16:00:00Z",
        "expected_hours": 24,
        "expected_through_cutoff_hours": 17,
        "available_hours": 17,
        "missing_hours": [],
        "zero_view_hours": [],
        "unpublished_hours": ["2026-11-16T17:00:00Z"],
        "coverage_status": "partial",
        "publication_status": "provisional",
        "status": "COMMITTED",
        "tables": {
            "pageviews_daily": {"snapshot_id": 101},
            "hourly_traffic_summary": {"snapshot_id": 102},
            "pageviews_hourly_top": {"snapshot_id": 103},
            "attention_bursts": {"snapshot_id": 104},
        },
    }


def test_t3_validate_publication_manifest_rejects_invalid_fields_before_mutation():
    manifest_mod = _import_manifest_module()
    base = _valid_v2_manifest()

    # Valid v2 passes
    validated = manifest_mod.validate_publication_manifest(
        base,
        expected_catalog_type="hadoop",
        expected_warehouse_root="s3a://wiki-obs-test/iceberg-warehouse/",
        req_start_date="2026-11-16",
        req_end_date="2026-11-16",
    )
    assert validated["run_id"] == base["run_id"]

    # Missing table
    m_missing_tbl = json.loads(json.dumps(base))
    del m_missing_tbl["tables"]["attention_bursts"]
    with pytest.raises(manifest_mod.ManifestValidationError, match="attention_bursts"):
        manifest_mod.validate_publication_manifest(m_missing_tbl)

    # snapshot_id: null
    m_null_snap = json.loads(json.dumps(base))
    m_null_snap["tables"]["pageviews_daily"]["snapshot_id"] = None
    with pytest.raises(manifest_mod.ManifestValidationError, match="snapshot_id"):
        manifest_mod.validate_publication_manifest(m_null_snap)

    # Wrong catalog_type
    with pytest.raises(manifest_mod.ManifestValidationError, match="catalog_type"):
        manifest_mod.validate_publication_manifest(base, expected_catalog_type="other")

    # Wrong warehouse_root
    with pytest.raises(manifest_mod.ManifestValidationError, match="warehouse_root"):
        manifest_mod.validate_publication_manifest(
            base, expected_warehouse_root="s3://other-bucket/iceberg-warehouse"
        )

    # Non-covering start_date / end_date
    with pytest.raises(manifest_mod.ManifestValidationError, match="start_date"):
        manifest_mod.validate_publication_manifest(base, req_start_date="2026-11-15")
    with pytest.raises(manifest_mod.ManifestValidationError, match="end_date"):
        manifest_mod.validate_publication_manifest(base, req_end_date="2026-11-17")

    # status != COMMITTED
    m_uncommitted = json.loads(json.dumps(base))
    m_uncommitted["status"] = "IN_PROGRESS"
    with pytest.raises(manifest_mod.ManifestValidationError, match="COMMITTED"):
        manifest_mod.validate_publication_manifest(m_uncommitted)

    # Missing v2 coverage fields
    m_missing_cov = json.loads(json.dumps(base))
    del m_missing_cov["cutoff_hour"]
    with pytest.raises(manifest_mod.ManifestValidationError, match="cutoff_hour"):
        manifest_mod.validate_publication_manifest(m_missing_cov)


def test_t3_loader_cli_rejects_conflicting_manifest_flags_before_any_clients(monkeypatch):
    loader = _import_loader()

    def _boom(*args, **kwargs):
        raise AssertionError("AWS/ClickHouse clients must NOT be called when CLI flags conflict")

    monkeypatch.setattr(loader.boto3, "client", _boom)
    monkeypatch.setattr(loader.clickhouse_connect, "get_client", _boom)

    rc1 = loader.main(
        [
            "--bucket", "bkt",
            "--start-date", "2026-11-16",
            "--end-date", "2026-11-16",
            "--ignore-manifest",
            "--require-manifest",
        ]
    )
    assert rc1 == 2

    rc2 = loader.main(
        [
            "--bucket", "bkt",
            "--start-date", "2026-11-16",
            "--end-date", "2026-11-16",
            "--ignore-manifest",
            "--manifest-uri", "s3://bkt/manifests/gold/run1.json",
        ]
    )
    assert rc2 == 2


def test_t3_gold_snapshot_fencing_verification():
    gold = _import_gold_job()

    class _SnapRow:
        def __init__(self, snapshot_id, parent_id, summary):
            self.snapshot_id = snapshot_id
            self.parent_id = parent_id
            self.summary = summary

    class _FakeSpark:
        def __init__(self, rows_by_table):
            self.rows_by_table = rows_by_table

        def sql(self, query: str):
            tbl = query.split("FROM ")[1].split(".snapshots")[0].strip()
            rows = self.rows_by_table[tbl]

            class _DF:
                def collect(self_inner):
                    return rows

            return _DF()

    # Valid fenced snapshot passes
    spark_ok = _FakeSpark(
        {
            "lakehouse.gold.pageviews_daily": [
                _SnapRow(200, 100, {"run_id": "run-7", "fence_token": "7"})
            ]
        }
    )
    snap = gold.capture_and_verify_written_snapshot(
        spark_ok,
        "lakehouse.gold.pageviews_daily",
        run_id="run-7",
        before_snap=100,
        fence_token=7,
    )
    assert snap == 200

    # Parent mismatch (concurrent writer interleaved) -> RuntimeError
    spark_bad_parent = _FakeSpark(
        {
            "lakehouse.gold.pageviews_daily": [
                _SnapRow(201, 150, {"run_id": "run-7", "fence_token": "7"})
            ]
        }
    )
    with pytest.raises(RuntimeError, match="Fencing violation"):
        gold.capture_and_verify_written_snapshot(
            spark_bad_parent,
            "lakehouse.gold.pageviews_daily",
            run_id="run-7",
            before_snap=100,
            fence_token=7,
        )

    # Interleaved change before manifest commit -> verify_snapshots_unchanged fails
    spark_interleaved = _FakeSpark(
        {
            "lakehouse.gold.pageviews_daily": [_SnapRow(999, 200, {})],
            "lakehouse.gold.hourly_traffic_summary": [_SnapRow(202, 101, {})],
            "lakehouse.gold.pageviews_hourly_top": [_SnapRow(203, 102, {})],
            "lakehouse.gold.attention_bursts": [_SnapRow(204, 103, {})],
        }
    )
    with pytest.raises(RuntimeError, match="Interleaved writer detected"):
        gold.verify_snapshots_unchanged(
            spark_interleaved,
            {
                "pageviews_daily": 200,
                "hourly_traffic_summary": 202,
                "pageviews_hourly_top": 203,
                "attention_bursts": 204,
            },
        )


def test_t4_four_way_hourly_coverage_and_provisional_vs_final():
    gold = _import_gold_job()
    d = date(2026, 11, 16)

    # 1. In-progress day (now=18:00Z -> default cutoff=16:00Z):
    # Hours 00..15 covered, hour 16 confirmed zero_view by Silver marker, hours 17..23 unpublished -> provisional
    cutoff = gold.compute_cutoff_hour(d, now_utc=datetime(2026, 11, 16, 18, 0, tzinfo=timezone.utc))
    assert cutoff == datetime(2026, 11, 16, 16, 0, tzinfo=timezone.utc)

    present = {datetime(2026, 11, 16, h, 0, tzinfo=timezone.utc) for h in range(16)}
    markers = {"2026-11-16T16": {"status": "zero_view"}}
    cov_in_progress = gold.classify_hourly_coverage(d, d, cutoff, present, markers)
    assert cov_in_progress["expected_hours"] == 24
    assert cov_in_progress["expected_through_cutoff_hours"] == 17
    assert cov_in_progress["available_hours"] == 17
    assert cov_in_progress["zero_view_hours"] == ["2026-11-16T16:00:00Z"]
    assert cov_in_progress["missing_hours"] == []
    assert len(cov_in_progress["unpublished_hours"]) == 7
    assert cov_in_progress["coverage_status"] == "partial"
    assert cov_in_progress["publication_status"] == "provisional"

    # 2. Historical day with a missing hour (no Silver rows AND no zero_view marker) -> missing_input, NEVER zero_view!
    cutoff_hist = gold.compute_cutoff_hour(d, now_utc=datetime(2026, 11, 18, 0, 0, tzinfo=timezone.utc))
    assert cutoff_hist == datetime(2026, 11, 16, 23, 0, tzinfo=timezone.utc)
    present_missing_h5 = {
        datetime(2026, 11, 16, h, 0, tzinfo=timezone.utc) for h in range(24) if h != 5
    }
    cov_missing = gold.classify_hourly_coverage(d, d, cutoff_hist, present_missing_h5, {})
    assert cov_missing["missing_hours"] == ["2026-11-16T05:00:00Z"]
    assert cov_missing["zero_view_hours"] == []
    assert cov_missing["coverage_status"] == "partial"
    assert cov_missing["publication_status"] == "provisional"

    # 3. Complete historical day (23 covered + 1 confirmed zero_view) -> complete / final
    cov_final = gold.classify_hourly_coverage(
        d, d, cutoff_hist, present_missing_h5, {"2026-11-16T05": {"status": "zero_view"}}
    )
    assert cov_final["available_hours"] == 24
    assert cov_final["missing_hours"] == []
    assert cov_final["unpublished_hours"] == []
    assert cov_final["coverage_status"] == "complete"
    assert cov_final["publication_status"] == "final"


# ---------------------------------------------------------------------------
# T7: Arrow Hard Row-Count Slicing & Credential Refresh
# ---------------------------------------------------------------------------


def test_t7_iter_arrow_chunks_enforces_hard_batch_rows_cap():
    loader = _import_loader()

    class _FakeScan:
        def to_arrow_batch_reader(self):
            # First RecordBatch is 7 rows (> batch_rows=3), second is 4 rows
            return iter(
                [
                    _FakeArrowTable([{"id": i} for i in range(7)]),
                    _FakeArrowTable([{"id": i} for i in range(7, 11)]),
                ]
            )

    class _FakeTable:
        def scan(self, row_filter=None, snapshot_id=None):
            return _FakeScan()

    chunks = list(loader._iter_arrow_chunks(_FakeTable(), "2026-11-16", snapshot_id=10, batch_rows=3))
    sizes = [c.num_rows for c in chunks]
    assert all(sz <= 3 for sz in sizes)
    assert sizes == [3, 3, 3, 2]
    assert [r["id"] for c in chunks for r in c._rows] == list(range(11))


def test_t7_credential_refresh_manager_and_expired_token_retry(monkeypatch):
    loader = _import_loader()

    clock = {"mono": 100.0, "now": datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)}
    cred_state = {"seq": 0, "refresh_flag": False, "expiry": clock["now"] + timedelta(minutes=30)}

    class _FakeSession:
        def __init__(self, region_name: str):
            self.region_name = region_name

        def get_credentials(self):
            cred_state["seq"] += 1
            seq = cred_state["seq"]

            class _Creds:
                _expiry_time = cred_state["expiry"]

                def refresh_needed(self):
                    return cred_state["refresh_flag"]

                def get_frozen_credentials(self):
                    return types.SimpleNamespace(
                        access_key=f"AKIA{seq}",
                        secret_key=f"SECRET{seq}",
                        token=f"TOK{seq}",
                    )

            return _Creds()

    monkeypatch.setattr(loader.boto3, "Session", _FakeSession)

    mgr = loader.CredentialRefreshManager(
        region="sg-sin-1",
        refresh_interval_seconds=600,
        expiry_buffer_seconds=300,
        monotonic_fn=lambda: clock["mono"],
        now_fn=lambda: clock["now"],
    )

    p1 = mgr.get_properties()
    assert p1["s3.session-token"] == "TOK1"
    assert mgr.refresh_count == 1

    # Within interval and far from expiry -> cached
    assert mgr.get_properties()["s3.session-token"] == "TOK1"
    assert mgr.refresh_count == 1

    # refresh_needed() returns True -> refreshes
    cred_state["refresh_flag"] = True
    assert mgr.get_properties()["s3.session-token"] == "TOK2"
    cred_state["refresh_flag"] = False

    # Near expiry (<= 300s remaining) -> refreshes
    clock["now"] = cred_state["expiry"] - timedelta(seconds=120)
    assert mgr.get_properties()["s3.session-token"] == "TOK3"

    # Elapsed refresh_interval_seconds -> refreshes
    cred_state["expiry"] = clock["now"] + timedelta(hours=2)
    clock["mono"] += 601.0
    assert mgr.get_properties()["s3.session-token"] == "TOK4"

    # Idempotent day retry recovers cleanly from ExpiredToken during sync_table
    ch = _StatefulFakeClickHouse()
    loader.ensure_clickhouse_schema(ch, database="wiki_obs_t7")
    d = date(2026, 11, 16)
    attempts = {"n": 0}

    def _flaky_static_table(s3_client, bucket, region, namespace, table, s3_properties=None, **kw):
        class _Tbl:
            def scan(self, row_filter=None, snapshot_id=None):
                class _Scan:
                    def to_arrow_batch_reader(self):
                        attempts["n"] += 1
                        if attempts["n"] == 1:
                            raise RuntimeError("ExpiredToken: The provided token has expired.")
                        return iter([_FakeArrowTable([{"event_date": d, "language": "en", "page_title": "P", "total_views": 42}])])

                return _Scan()

        return _Tbl()

    monkeypatch.setattr(loader, "load_iceberg_static_table", _flaky_static_table)
    rows = loader.sync_table(
        s3_client=None,
        ch_client=ch,
        bucket="wiki-obs-test",
        region="sg-sin-1",
        iceberg_table_name="pageviews_daily",
        ch_table_short="gold_pageviews_daily",
        start_date=d,
        end_date=d,
        database="wiki_obs_t7",
        views_column="total_views",
        cred_manager=mgr,
    )
    assert rows == 1
    assert attempts["n"] == 2
    assert len(ch.tables["wiki_obs_t7"]["gold_pageviews_daily"]["rows"]) == 1
    assert ch.tables["wiki_obs_t7"]["gold_pageviews_daily"]["rows"][0]["total_views"] == 42


# ---------------------------------------------------------------------------
# U1-U3: Dashboard importability, error transparency, DEGRADED/STALE & burst scope
# ---------------------------------------------------------------------------


def test_u1_u2_u3_dashboard_import_error_transparency_stale_fallback_and_burst_query(monkeypatch):
    dash = _import_dashboard()
    assert callable(dash.main)
    assert callable(dash.get_active_publication)
    assert callable(dash.format_freshness_banner)
    assert callable(dash.load_burst_classification_summary)

    # 1. get_active_publication distinguishes ok, empty, and explicit error kinds (never "unversioned")
    class _ClientOK:
        def query(self, sql):
            return _QueryRes(
                [
                    (
                        "run-1",
                        "gen-1",
                        "pub_g_1_",
                        datetime(2026, 11, 16, 18, 10, tzinfo=timezone.utc),
                        date(2026, 11, 16),
                        date(2026, 11, 16),
                        "2026-11-16T16:00:00Z",
                        "provisional",
                        "partial",
                        24,
                        17,
                        "s3://b/m.json",
                        "COMMITTED",
                        "{}",
                    )
                ]
            )

        def close(self):
            pass

    pub_ok = dash.get_active_publication(client=_ClientOK(), database="wiki_obs")
    assert pub_ok.status == "ok"
    assert pub_ok.generation_id == "gen-1"
    assert pub_ok.table_prefix == "pub_g_1_"

    # U1: format_freshness_banner surfaces cutoff_hour, published_at, available/expected, PROVISIONAL/FINAL, ui_refreshed_at
    banner = dash.format_freshness_banner(
        pub_ok, ui_refreshed_at=datetime(2026, 11, 16, 18, 15, 30, tzinfo=timezone.utc)
    )
    assert banner["cutoff_hour"] == "2026-11-16T16:00:00Z"
    assert banner["published_at"] == "2026-11-16 18:10:00 UTC"
    assert banner["coverage"] == "17/24h"
    assert banner["publication_status"] == "PROVISIONAL"
    assert banner["ui_refreshed_at"] == "2026-11-16 18:15:30 UTC"

    banner_final = dash.format_freshness_banner(
        dash.PublicationState(
            status="ok",
            generation_id="gen-2",
            table_prefix="pub_g_2_",
            metadata={
                **pub_ok.metadata,
                "expected_hours": 24,
                "available_hours": 24,
                "coverage_status": "complete",
                "publication_status": "final",
            },
        )
    )
    assert banner_final["coverage"] == "24/24h"
    assert banner_final["publication_status"] == "FINAL"

    class _ClientEmpty:
        def query(self, sql):
            return _QueryRes([])

        def close(self):
            pass

    pub_empty = dash.get_active_publication(client=_ClientEmpty(), database="wiki_obs")
    assert pub_empty.status == "empty"
    assert pub_empty.generation_id != "unversioned"

    for exc_msg, expected_kind in [
        ("Code: 516. Authentication failed: wrong password", "auth_error"),
        ("Code: 60. Table wiki_obs.publication_log doesn't exist (UNKNOWN_TABLE)", "schema_error"),
        ("Connection refused to clickhouse:8123", "connection_error"),
    ]:
        class _ClientErr:
            def __init__(self, msg):
                self._msg = msg

            def query(self, sql):
                raise RuntimeError(self._msg)

        pub_err = dash.get_active_publication(client=_ClientErr(exc_msg), database="wiki_obs")
        assert pub_err.status == "error"
        assert pub_err.error_kind == expected_kind
        assert pub_err.generation_id != "unversioned"

    # 2. U2: T1-consistent DEGRADED / STALE fallback preserves last_good generation across transient failure
    warnings_seen: list[str] = []
    queried_dates_prefix: list[str] = []

    class _FakeEmptyDF:
        empty = True

    monkeypatch.setattr(dash.st, "session_state", {"last_good_publication": pub_ok})
    monkeypatch.setattr(dash, "get_active_publication", lambda: dash.PublicationState(
        status="error",
        generation_id="",
        table_prefix="",
        metadata={},
        error_kind="connection_error",
        error_message="Connection timed out",
    ))
    monkeypatch.setattr(dash.st, "warning", lambda msg: warnings_seen.append(msg))
    monkeypatch.setattr(dash.st, "stop", lambda: None)

    def _capture_available_dates(gen_id: str, tbl_prefix: str):
        queried_dates_prefix.append(f"{gen_id}:{tbl_prefix}")
        return []

    monkeypatch.setattr(dash, "load_available_dates", _capture_available_dates)
    dash.main()
    assert any("DEGRADED / STALE" in w and "gen-1" in w for w in warnings_seen)
    assert queried_dates_prefix == ["gen-1:pub_g_1_"]

    # 3. U3: load_burst_classification_summary queries full range without LIMIT 100
    captured_sql: list[str] = []

    def _fake_query_df(sql: str, parameters=None):
        captured_sql.append(" ".join(sql.split()))
        return _FakeEmptyDF()

    monkeypatch.setattr(dash, "_query_df", _fake_query_df)
    dash.load_burst_classification_summary("gen-1", "pub_g_1_", "en", "2026-11-16")
    assert len(captured_sql) == 1
    assert "pub_g_1_gold_attention_bursts" in captured_sql[0]
    assert "GROUP BY attention_type" in captured_sql[0]
    assert "page_hour_count" in captured_sql[0]
    assert "episode_count" in captured_sql[0]
    assert "LIMIT 100" not in captured_sql[0]


# ---------------------------------------------------------------------------
# Gate 2 Regression Tests (M2 Repairs)
# ---------------------------------------------------------------------------


def test_regression_loader_fence_token_and_inline_manifest_fallback(tmp_path, monkeypatch):
    import importlib.util

    loader = _import_loader()

    # 1. parse_args accepts --fence-token
    parsed = loader.parse_args(
        [
            "--bucket", "bkt",
            "--start-date", "2026-11-16",
            "--end-date", "2026-11-16",
            "--fence-token", "7",
        ]
    )
    assert parsed.fence_token == 7

    manifest_path = tmp_path / "manifest_fence.json"
    manifest_payload = {
        "schema_version": 2,
        "run_id": "run-fence-7",
        "fence_token": 7,
        "published_at": "2026-11-16T18:10:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3a://bkt/iceberg-warehouse",
        "start_date": "2026-11-16",
        "end_date": "2026-11-16",
        "cutoff_hour": "2026-11-16T16:00:00Z",
        "expected_hours": 24,
        "available_hours": 17,
        "coverage_status": "partial",
        "publication_status": "provisional",
        "status": "COMMITTED",
        "tables": {
            "pageviews_daily": {"snapshot_id": 101},
            "hourly_traffic_summary": {"snapshot_id": 102},
            "pageviews_hourly_top": {"snapshot_id": 103},
            "attention_bursts": {"snapshot_id": 104},
        },
    }
    manifest_path.write_text(json.dumps(manifest_payload), encoding="utf-8")

    # 2. Mismatched --fence-token fails BEFORE ClickHouse client init
    monkeypatch.setattr(loader.boto3, "client", lambda *a, **kw: object())
    monkeypatch.setattr(
        loader.clickhouse_connect,
        "get_client",
        lambda **kw: (_ for _ in ()).throw(AssertionError("ClickHouse client must not init on fence mismatch")),
    )
    rc_bad = loader.main(
        [
            "--bucket", "bkt",
            "--start-date", "2026-11-16",
            "--end-date", "2026-11-16",
            "--manifest-uri", str(manifest_path),
            "--require-manifest",
            "--fence-token", "99",
        ]
    )
    assert rc_bad == 1

    # 3. Matching --fence-token proceeds cleanly through publish_generation_atomically
    fake_ch = _StatefulFakeClickHouse()
    monkeypatch.setattr(loader.clickhouse_connect, "get_client", lambda **kw: fake_ch)
    monkeypatch.setattr(
        loader,
        "publish_generation_atomically",
        lambda **kw: {
            "run_id": "run-fence-7",
            "generation_id": "gen-1",
            "table_prefix": "pub_g_1_",
            "counts": {
                "pageviews_daily": 1,
                "hourly_traffic_summary": 1,
                "pageviews_hourly_top": 1,
                "attention_bursts": 1,
            },
            "snapshots": {},
        },
    )
    rc_ok = loader.main(
        [
            "--bucket", "bkt",
            "--start-date", "2026-11-16",
            "--end-date", "2026-11-16",
            "--manifest-uri", str(manifest_path),
            "--require-manifest",
            "--fence-token", "7",
        ]
    )
    assert rc_ok == 0

    # 4. Standalone execution binds the single shared validator from processing.common.manifest
    dockerfile_text = (REPO_ROOT / "serving/Dockerfile").read_text(encoding="utf-8")
    assert "PYTHONPATH=/app" in dockerfile_text
    assert "COPY processing/common/ ./processing/common/" in dockerfile_text

    from processing.common import manifest as shared_manifest

    stubs = _make_serving_stubs()
    saved = {k: sys.modules.get(k) for k in stubs}
    for k, v in stubs.items():
        if k not in sys.modules:
            sys.modules[k] = v
    try:
        spec = importlib.util.spec_from_file_location(
            "_standalone_load_clickhouse_test", REPO_ROOT / "serving/load_clickhouse.py"
        )
        assert spec and spec.loader
        standalone_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(standalone_mod)
    finally:
        for k, orig in saved.items():
            if orig is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = orig

    assert standalone_mod.validate_publication_manifest is shared_manifest.validate_publication_manifest
    assert standalone_mod.validate_stream_manifest is shared_manifest.validate_stream_manifest
    assert standalone_mod.ManifestValidationError is shared_manifest.ManifestValidationError

    bad_cutoff = json.loads(json.dumps(manifest_payload))
    bad_cutoff["cutoff_hour"] = "not-a-timestamp"
    with pytest.raises(standalone_mod.ManifestValidationError, match="cutoff_hour"):
        standalone_mod.validate_publication_manifest(bad_cutoff)

    bad_pair = json.loads(json.dumps(manifest_payload))
    bad_pair["coverage_status"] = "complete"
    bad_pair["publication_status"] = "provisional"
    with pytest.raises(standalone_mod.ManifestValidationError, match="Inconsistent"):
        standalone_mod.validate_publication_manifest(bad_pair)


def test_regression_migrations_cli_and_rolled_back_future_version():
    migrations = _import_migrations()

    # 1. Forward migration & --rollback-backup-tag via migrations.main() CLI
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_mig_cli"
    _seed_v1_database(ch, db)

    rc_fwd = migrations.main(["--database", db], ch_client=ch)
    assert rc_fwd == 0
    applied_rows = [
        r for r in ch.tables[db]["schema_migrations"]["rows"] if r["status"] == "APPLIED"
    ]
    assert len(applied_rows) == 1
    btag = applied_rows[0]["backup_tag"]
    assert btag.startswith("v1_")

    rc_rb = migrations.main(["--database", db, "--rollback-backup-tag", btag], ch_client=ch)
    assert rc_rb == 0
    assert ch.tables[db]["gold_pageviews_daily"]["engine"] == "ReplacingMergeTree"
    assert ch.tables[db]["schema_migrations"]["rows"][-1]["status"] == "ROLLED_BACK"

    # 2. _verify_schema_compatibility allows startup when version > 2 was APPLIED then ROLLED_BACK
    ch_rb = _StatefulFakeClickHouse()
    ch_rb.add_legacy_table(
        "db_rb",
        "schema_migrations",
        engine="MergeTree",
        partition_key="",
        sorting_key="(applied_at, version)",
        cols=[("version", "UInt32"), ("applied_at", "DateTime64(3, 'UTC')"), ("status", "String")],
        rows=[
            {"version": 99, "applied_at": datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc), "status": "APPLIED"},
            {"version": 99, "applied_at": datetime(2026, 12, 7, 10, 5, tzinfo=timezone.utc), "status": "ROLLED_BACK"},
        ],
    )
    res_ok = migrations.ensure_and_migrate_clickhouse_schema(ch_rb, database="db_rb")
    assert res_ok["version"] == 2

    # Active version > 2 (ROLLED_BACK earlier, then APPLIED later) still fails
    ch_active_fut = _StatefulFakeClickHouse()
    ch_active_fut.add_legacy_table(
        "db_fut2",
        "schema_migrations",
        engine="MergeTree",
        partition_key="",
        sorting_key="(applied_at, version)",
        cols=[("version", "UInt32"), ("applied_at", "DateTime64(3, 'UTC')"), ("status", "String")],
        rows=[
            {"version": 99, "applied_at": datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc), "status": "ROLLED_BACK"},
            {"version": 99, "applied_at": datetime(2026, 12, 7, 10, 5, tzinfo=timezone.utc), "status": "APPLIED"},
        ],
    )
    with pytest.raises(migrations.IncompatibleSchemaError, match="version=99"):
        migrations.ensure_and_migrate_clickhouse_schema(ch_active_fut, database="db_fut2")


def test_task_item1_verify_active_generation_ready_and_cli(monkeypatch):
    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_ready"
    loader.ensure_clickhouse_schema(ch, database=db)

    # Empty ClickHouse (e.g., pod restarted before restore) must fail verification
    with pytest.raises(RuntimeError, match="no COMMITTED active generation"):
        loader.verify_active_generation_ready(ch, database=db)

    monkeypatch.setattr(loader.clickhouse_connect, "get_client", lambda **_kw: ch)
    assert loader.main(["--bucket", "bkt", "--database", db, "--verify-active-generation"]) == 1

    # Commit a generation and verify all 5 tables pass
    d = date(2026, 11, 16)
    _make_generation_sync_mocks(monkeypatch, loader, _sample_day_payload(d, 150))
    res = loader.publish_generation_atomically(
        s3_client=_MemoryS3Pins(),
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db,
    )
    verdict = loader.verify_active_generation_ready(ch, database=db)
    assert verdict["status"] == "ready"
    assert verdict["generation_id"] == res["generation_id"]
    assert verdict["tables_verified"] == 5
    assert loader.main(["--bucket", "bkt", "--database", db, "--verify-active-generation"]) == 0

    # Dropping one generation table simulates incomplete state
    ch.command(f"DROP TABLE IF EXISTS {db}.{res['table_prefix']}gold_attention_bursts")
    assert loader.main(["--bucket", "bkt", "--database", db, "--verify-active-generation"]) == 1


def test_task_item3_post_commit_pin_failure_isolated_and_reconcilable(monkeypatch):
    loader = _import_loader()
    migrations = _import_migrations()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_pin_iso"
    loader.ensure_clickhouse_schema(ch, database=db)

    class _FailingPinS3(_MemoryS3Pins):
        def __init__(self, fail_pins: bool = True) -> None:
            super().__init__()
            self.fail_pins = fail_pins

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if self.fail_pins and Key.endswith(("active_pins.json", "stream_active_pins.json")):
                raise OSError("simulated S3 outage on pin write")
            return super().put_object(Bucket=Bucket, Key=Key, Body=Body, **kwargs)

    d = date(2026, 11, 16)
    _make_generation_sync_mocks(monkeypatch, loader, _sample_day_payload(d, 300))
    s3 = _FailingPinS3(fail_pins=True)

    # Batch: pin write fails after ClickHouse commit, yet publish succeeds and dashboard reads new gen
    res = loader.publish_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db,
    )
    assert res["status"] == "committed"
    assert res["committed"] is True
    assert res["post_commit_ok"] is False
    assert res["pin_sync_status"] == "failed"
    assert len(res["post_commit_warnings"]) == 1
    active = migrations.resolve_active_generation(ch, database=db)
    assert active is not None and active["generation_id"] == res["generation_id"]

    # Reconcile pins via CLI without creating duplicate generation tables
    tables_before = sorted(ch.tables[db].keys())
    s3.fail_pins = False
    monkeypatch.setattr(loader.boto3, "client", lambda *_a, **_kw: s3)
    monkeypatch.setattr(loader.clickhouse_connect, "get_client", lambda **_kw: ch)
    rc_pin = loader.main(["--bucket", "bkt", "--database", db, "--reconcile-pins"])
    assert rc_pin == 0
    assert sorted(ch.tables[db].keys()) == tables_before
    pins_doc = json.loads(s3.objects[("bkt", "iceberg-warehouse/manifests/serving/active_pins.json")].decode())
    assert [g["generation_id"] for g in pins_doc["retained_generations"]] == [res["generation_id"]]

    # Stream: pin failure AND post-commit system.tables metrics failure still commit & feed coordinator
    orig_query = ch.query

    def _query_fail_stream_bytes(sql: str, parameters=None):
        if "coalesce(sum(total_bytes), 0)" in sql:
            raise RuntimeError("transient ClickHouse metrics query timeout")
        return orig_query(sql, parameters=parameters)

    monkeypatch.setattr(ch, "query", _query_fail_stream_bytes)
    s3.fail_pins = True
    monkeypatch.setattr(loader, "sync_table", lambda **_kw: 5)
    stream_manifest = {
        "schema_version": 1,
        "source_mode": "stream",
        "status": "COMMITTED",
        "publication_status": "provisional",
        "run_id": "stream-pin-fail-1",
        "session_id": "s1",
        "published_at": "2026-11-16T16:05:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3://bkt/iceberg-warehouse",
        "tables": {
            "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": 501},
            "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": 502},
        },
        "event_time_range": {"start_hour": "2026-11-16T16:00:00Z", "end_hour": "2026-11-16T16:00:00Z"},
        "cutoff_hour": "2026-11-16T16:00:00Z",
        "coverage": {"expected_hours": 1, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "full"},
        "source_versions": {},
    }
    sp = _import_with_stubs("serving.stream_publisher", _make_serving_stubs())

    coord = sp.StreamPublisherCoordinator(
        manifest_loader=lambda: stream_manifest,
        publish_fn=lambda m: loader.publish_stream_generation_atomically(
            s3_client=s3, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=m, database=db
        ),
    )
    first = coord.poll_once()
    assert first["status"] == "committed"
    assert first["committed"] is True
    assert first["post_commit_ok"] is False
    assert first["pin_sync_status"] == "failed"
    assert len(first["post_commit_warnings"]) == 2
    second = coord.poll_once()
    assert second["status"] == "noop"

    # Reconcile stream pins afterwards
    s3.fail_pins = False
    assert loader.main(["--bucket", "bkt", "--database", db, "--reconcile-pins", "--stream-pins"]) == 0
    assert ("bkt", "iceberg-warehouse/manifests/serving/stream_active_pins.json") in s3.objects


def test_task_item4_serialization_cutoff_monotonicity_and_tiebreaker(monkeypatch):
    import threading
    import time

    loader = _import_loader()
    migrations = _import_migrations()
    assert loader.parse_args(["--bucket", "b", "--start-date", "2026-11-16", "--end-date", "2026-11-16", "--allow-rollback"]).allow_rollback is True
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_order"
    loader.ensure_clickhouse_schema(ch, database=db)

    d = date(2026, 11, 16)
    _make_generation_sync_mocks(monkeypatch, loader, _sample_day_payload(d, 200))

    def _manifest(run_id: str, cutoff_hour: str, snap_base: int) -> dict:
        return {
            "schema_version": 2,
            "run_id": run_id,
            "status": "COMMITTED",
            "catalog_type": "hadoop",
            "warehouse_root": "s3a://bkt/iceberg-warehouse",
            "start_date": "2026-11-16",
            "end_date": "2026-11-16",
            "cutoff_hour": cutoff_hour,
            "expected_hours": 24,
            "available_hours": 20,
            "coverage_status": "partial",
            "publication_status": "provisional",
            "tables": {
                "pageviews_daily": {"snapshot_id": snap_base + 1},
                "hourly_traffic_summary": {"snapshot_id": snap_base + 2},
                "pageviews_hourly_top": {"snapshot_id": snap_base + 3},
                "attention_bursts": {"snapshot_id": snap_base + 4},
            },
        }

    # 1. Backwards cutoff_hour rejected BEFORE creating generation tables unless allow_rollback=True
    res_new = loader.publish_generation_atomically(
        s3_client=None,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db,
        manifest=_manifest("run-18", "2026-11-16T18:00:00Z", 100),
    )
    cmds_before = len(ch.commands)
    with pytest.raises(loader.StalePublicationError, match="backwards cutoff_hour"):
        loader.publish_generation_atomically(
            s3_client=None,
            ch_client=ch,
            bucket="bkt",
            region="sg-sin-1",
            start_date=d,
            end_date=d,
            database=db,
            manifest=_manifest("run-15-old", "2026-11-16T15:00:00Z", 200),
        )
    assert len(ch.commands) == cmds_before
    assert migrations.resolve_active_generation(ch, database=db)["generation_id"] == res_new["generation_id"]

    res_rb = loader.publish_generation_atomically(
        s3_client=None,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db,
        manifest=_manifest("run-15-restore", "2026-11-16T15:00:00Z", 200),
        allow_rollback=True,
    )
    assert migrations.resolve_active_generation(ch, database=db)["generation_id"] == res_rb["generation_id"]

    # 2. Tied published_at timestamps resolve deterministically by (generation_id DESC, run_id DESC)
    db_tie = "wiki_obs_tie"
    loader.ensure_clickhouse_schema(ch, database=db_tie)
    tied_ts = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    loader.record_publication(
        ch_client=ch, database=db_tie, run_id="run-a", start_date=d, end_date=d,
        snapshots={"pageviews_daily": 1}, generation_id="gen-a", table_prefix="pub_g_a_", published_at=tied_ts,
    )
    loader.record_publication(
        ch_client=ch, database=db_tie, run_id="run-z", start_date=d, end_date=d,
        snapshots={"pageviews_daily": 2}, generation_id="gen-z", table_prefix="pub_g_z_", published_at=tied_ts,
    )
    assert migrations.resolve_active_generation(ch, database=db_tie)["generation_id"] == "gen-z"

    # 3. Two concurrent publishers serialize on DatabasePublisherLock
    entered_first = threading.Event()
    release_first = threading.Event()
    orig_verify = loader._verify_generation_cross_table_totals
    in_critical = []

    def _tracked_verify(**kw):
        in_critical.append(kw["table_prefix"])
        if len(in_critical) == 1:
            entered_first.set()
            release_first.wait(timeout=5.0)
        return orig_verify(**kw)

    monkeypatch.setattr(loader, "_verify_generation_cross_table_totals", _tracked_verify)
    results_thr = []
    errors_thr = []

    def _worker(run_id: str, cutoff: str):
        try:
            results_thr.append(
                loader.publish_generation_atomically(
                    s3_client=None,
                    ch_client=ch,
                    bucket="bkt",
                    region="sg-sin-1",
                    start_date=d,
                    end_date=d,
                    database=db,
                    manifest=_manifest(run_id, cutoff, 300),
                )
            )
        except Exception as exc:
            errors_thr.append(exc)

    t1 = threading.Thread(target=_worker, args=("concurrent-19", "2026-11-16T19:00:00Z"))
    t2 = threading.Thread(target=_worker, args=("concurrent-20", "2026-11-16T20:00:00Z"))
    t1.start()
    assert entered_first.wait(timeout=3.0)
    t2.start()
    time.sleep(0.1)
    # Second publisher cannot enter load/verify while first holds DatabasePublisherLock
    assert len(in_critical) == 1
    release_first.set()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)
    assert not errors_thr
    assert len(results_thr) == 2
    assert results_thr[1]["published_at"] >= results_thr[0]["published_at"]


def test_task_item6_gc_skips_already_dropped_tables_and_preserves_history():
    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_gc_idempotent"
    loader.ensure_clickhouse_schema(ch, database=db)

    now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
    for i, mins in enumerate((5, 90)):
        pref = f"pub_gi_{i}_"
        for short in loader.GENERATION_TABLE_SHORTS:
            ch.command(f"CREATE TABLE {db}.{pref}{short} AS {db}.{short}")
        loader.record_publication(
            ch_client=ch,
            database=db,
            run_id=f"run-gi-{i}",
            start_date=date(2026, 11, 16),
            end_date=date(2026, 11, 16),
            snapshots={"pageviews_daily": 100 + i},
            generation_id=f"gen-gi-{i}",
            table_prefix=pref,
            published_at=now - timedelta(minutes=mins),
        )

    dropped1 = loader.gc_old_generations(
        ch_client=ch, database=db, retain_generations=1, gc_grace_seconds=3600, now_utc=now
    )
    assert dropped1 == ["pub_gi_1_"]
    cmds_after_first = len(ch.commands)

    # Second GC pass emits zero DROP TABLE commands while publication_log history remains intact
    dropped2 = loader.gc_old_generations(
        ch_client=ch, database=db, retain_generations=1, gc_grace_seconds=3600, now_utc=now
    )
    assert dropped2 == []
    assert [c for c in ch.commands[cmds_after_first:] if c.startswith("DROP TABLE")] == []
    assert len(ch.tables[db]["publication_log"]["rows"]) == 2

    # Same idempotent behavior for gc_old_stream_generations
    loader.ensure_stream_serving_schema(ch, database=db)
    for i, mins in enumerate((5, 90)):
        pref = f"stream_pub_gi_{i}_"
        for short in loader.STREAM_GENERATION_TABLE_SHORTS:
            ch.command(f"CREATE TABLE {db}.{pref}{short} AS {db}.{short}")
        ch.insert(
            f"{db}.stream_publication_log",
            [[f"sr-{i}", "s1", f"sgen-gi-{i}", pref, now - timedelta(minutes=mins), "", "", "2026-11-16T16:00:00Z", "provisional", "full", 1, 1, 0, 0, 0, "", "COMMITTED", "{}"]],
            column_names=["run_id", "session_id", "generation_id", "table_prefix", "published_at", "start_hour", "end_hour", "cutoff_hour", "publication_status", "coverage_scope", "expected_hours", "complete_hours", "in_progress_hours", "missing_hours", "zero_view_hours", "manifest_uri", "status", "snapshots_json"],
        )
    dropped_s1 = loader.gc_old_stream_generations(
        ch_client=ch, database=db, retain_generations=1, gc_grace_seconds=3600, now_utc=now
    )
    assert dropped_s1 == ["stream_pub_gi_1_"]
    cmds_after_s1 = len(ch.commands)
    dropped_s2 = loader.gc_old_stream_generations(
        ch_client=ch, database=db, retain_generations=1, gc_grace_seconds=3600, now_utc=now
    )
    assert dropped_s2 == []
    assert [c for c in ch.commands[cmds_after_s1:] if c.startswith("DROP TABLE")] == []
    assert len(ch.tables[db]["stream_publication_log"]["rows"]) == 2


def test_diff_finding_b_new_session_b15_and_b35_after_b35_active(monkeypatch):
    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_sess_scope"
    loader.ensure_clickhouse_schema(ch, database=db)
    monkeypatch.setattr(loader, "sync_table", lambda **_kw: 5)

    def _smanifest(run_id: str, session_id: str, cutoff: str, snap_a: int, snap_b: int) -> dict:
        return {
            "schema_version": 1,
            "source_mode": "stream",
            "status": "COMMITTED",
            "publication_status": "provisional",
            "run_id": run_id,
            "session_id": session_id,
            "published_at": "2026-11-16T16:05:00Z",
            "catalog_type": "hadoop",
            "warehouse_root": "s3://bkt/iceberg-warehouse",
            "tables": {
                "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": snap_a},
                "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": snap_b},
            },
            "event_time_range": {"start_hour": "2026-11-01T00:00:00Z", "end_hour": cutoff},
            "cutoff_hour": cutoff,
            "coverage": {"expected_hours": 3, "complete_hours": 2, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "subset"},
            "source_versions": {},
        }

    sp = _import_with_stubs("serving.stream_publisher", _make_serving_stubs())
    active_manifest: dict = {}
    coord = sp.StreamPublisherCoordinator(
        manifest_loader=lambda: active_manifest,
        publish_fn=lambda m: loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=m, database=db
        ),
    )

    # 1. Baseline session "accept" publishes b35 (02:00Z, snapshots 501/502)
    b35_accept = _smanifest("stream-accept-b35", "accept", "2026-11-01T02:00:00Z", 501, 502)
    active_manifest = b35_accept
    r_base = coord.poll_once()
    assert r_base["status"] == "committed"

    # 2. Same session going backwards (b35 -> b15) still raises StalePublicationError
    b15_same_sess = _smanifest("stream-accept-b15", "accept", "2026-11-01T01:00:00Z", 401, 402)
    with pytest.raises(loader.StalePublicationError, match="backwards cutoff_hour"):
        loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=b15_same_sess, database=db
        )

    # 3. New session starting at b15 (01:00Z) commits cleanly even though accept b35 (02:00Z) was active
    b15_new_sess = _smanifest("stream-new1-b15", "new-session-1", "2026-11-01T01:00:00Z", 401, 402)
    active_manifest = b15_new_sess
    r_new_b15 = coord.poll_once()
    assert r_new_b15["status"] == "committed"
    assert r_new_b15["session_id"] == "new-session-1"

    # 4. Re-activate accept b35, then a new session starting at b35 (identical snapshots 501/502) commits instead of noop
    r_accept_again = loader.publish_stream_generation_atomically(
        s3_client=None, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=b35_accept, database=db
    )
    assert r_accept_again["status"] == "committed"
    coord_b35 = sp.StreamPublisherCoordinator(
        manifest_loader=lambda: active_manifest,
        publish_fn=lambda m: loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=m, database=db
        ),
    )
    active_manifest = b35_accept
    assert coord_b35.poll_once()["status"] == "noop"

    b35_new_sess = _smanifest("stream-new2-b35", "new-session-2", "2026-11-01T02:00:00Z", 501, 502)
    active_manifest = b35_new_sess
    r_new_b35 = coord_b35.poll_once()
    assert r_new_b35["status"] == "committed"
    assert r_new_b35["session_id"] == "new-session-2"


def test_diff_finding_b_conditional_publisher_lock_ownership():
    import io
    from botocore.exceptions import ClientError

    loader = _import_loader()

    class _ConditionalLockS3:
        def __init__(self) -> None:
            self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
            self.seq = 0
            self.delete_calls = 0

        def get_object(self, Bucket: str, Key: str):
            item = self.objects.get((Bucket, Key))
            if item is None:
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
            return {"Body": io.BytesIO(item[0]), "ETag": item[1]}

        def put_object(self, Bucket: str, Key: str, Body: bytes, IfNoneMatch=None, IfMatch=None, **_kw):
            cur = self.objects.get((Bucket, Key))
            if IfNoneMatch == "*" and cur is not None:
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "exists"}}, "PutObject")
            if IfMatch is not None and (cur is None or cur[1] != IfMatch):
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "etag mismatch"}}, "PutObject")
            self.seq += 1
            etag = f'"etag-{self.seq}"'
            self.objects[(Bucket, Key)] = (Body, etag)
            return {"ETag": etag}

        def delete_object(self, **_kw):
            self.delete_calls += 1
            raise AssertionError("Conditional lock must not call unconditional delete_object")

    s3 = _ConditionalLockS3()
    bkt = "wiki-obs-lock-test"
    key = "iceberg-warehouse/locks/serving_pub_batch_db_lock.lock.json"

    # Writer 1 acquires lock; simulate process 1 expiry (no expires_at grace left)
    cm1 = loader.acquire_publisher_lock(
        s3_client=s3,
        bucket=bkt,
        warehouse_prefix="iceberg-warehouse",
        database="db_lock",
        mode="batch",
        owner_id="writer-1",
        lock_ttl_seconds=-1,
    )
    cm1.__enter__()
    # Clear process-lock map so Writer 2 behaves as a separate process contending on the shared S3 ETag alone
    loader._PUBLISHER_LOCKS.clear()

    with loader.acquire_publisher_lock(
        s3_client=s3,
        bucket=bkt,
        warehouse_prefix="iceberg-warehouse",
        database="db_lock",
        mode="batch",
        owner_id="writer-2",
        lock_ttl_seconds=60,
        lock_wait_seconds=1.0,
    ):
        lock_during_w2 = json.loads(s3.objects[(bkt, key)][0].decode())
        assert lock_during_w2["owner_id"] == "writer-2"
        assert lock_during_w2["status"] == "HELD"

        # Writer 1 exiting late MUST NOT delete or overwrite Writer 2's active lock!
        cm1.__exit__(None, None, None)

        lock_after_w1_exit = json.loads(s3.objects[(bkt, key)][0].decode())
        assert lock_after_w1_exit["owner_id"] == "writer-2"
        assert lock_after_w1_exit["status"] == "HELD"

    # After Writer 2 cleanly exits, lock status transitions to RELEASED
    lock_released = json.loads(s3.objects[(bkt, key)][0].decode())
    assert lock_released["owner_id"] == "writer-2"
    assert lock_released["status"] == "RELEASED"
    assert s3.delete_calls == 0


def test_diff_finding_a_load_bytes_none_sanitized_warnings_and_pin_retry(monkeypatch):
    import io
    from botocore.exceptions import ClientError

    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_pin_retry"
    loader.ensure_clickhouse_schema(ch, database=db)

    class _PinS3WithGet(_MemoryS3Pins):
        def __init__(self) -> None:
            super().__init__()
            self.fail_pins = True
            self.pin_puts = 0

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if Key.endswith("stream_active_pins.json"):
                self.pin_puts += 1
                if self.fail_pins:
                    raise OSError("s3-internal-token-xyz")
            return super().put_object(Bucket=Bucket, Key=Key, Body=Body, **kwargs)

        def get_object(self, Bucket: str, Key: str):
            val = self.objects.get((Bucket, Key))
            if val is None:
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
            return {"Body": io.BytesIO(val)}

    orig_query = ch.query

    def _fail_bytes(sql: str, parameters=None):
        if "coalesce(sum(total_bytes), 0)" in sql:
            raise RuntimeError("secret-dsn-password-999")
        return orig_query(sql, parameters=parameters)

    monkeypatch.setattr(ch, "query", _fail_bytes)
    monkeypatch.setattr(loader, "sync_table", lambda **_kw: 7)
    s3 = _PinS3WithGet()

    manifest = {
        "schema_version": 1,
        "source_mode": "stream",
        "status": "COMMITTED",
        "publication_status": "provisional",
        "run_id": "stream-r1",
        "session_id": "s-retry",
        "published_at": "2026-11-16T16:05:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3://bkt/iceberg-warehouse",
        "tables": {
            "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": 601},
            "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": 602},
        },
        "event_time_range": {"start_hour": "2026-11-16T16:00:00Z", "end_hour": "2026-11-16T16:00:00Z"},
        "cutoff_hour": "2026-11-16T16:00:00Z",
        "coverage": {"expected_hours": 1, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "full"},
        "source_versions": {},
    }

    sp = _import_with_stubs("serving.stream_publisher", _make_serving_stubs())
    publish_calls = 0

    def _pub(m):
        nonlocal publish_calls
        publish_calls += 1
        return loader.publish_stream_generation_atomically(
            s3_client=s3, ch_client=ch, bucket="bkt", region="sg-sin-1", manifest=m, database=db
        )

    coord = sp.StreamPublisherCoordinator(manifest_loader=lambda: manifest, publish_fn=_pub)

    # Poll 1: commits tables cleanly, returns load_bytes=None (not 0), sanitizes raw secrets from warnings
    r1 = coord.poll_once()
    assert r1["status"] == "committed"
    assert r1["committed"] is True
    assert r1["load_bytes"] is None
    assert r1["pin_sync_status"] == "failed"
    assert r1["post_commit_ok"] is False
    joined_warnings = " ".join(r1["post_commit_warnings"])
    assert "secret-dsn-password-999" not in joined_warnings
    assert "s3-internal-token-xyz" not in joined_warnings
    assert "OSError" in joined_warnings and "RuntimeError" in joined_warnings

    # Poll 2 after S3 recovery on SAME snapshots: retries pin write ONLY without creating new ClickHouse tables
    tables_before_retry = sorted(ch.tables[db].keys())
    s3.fail_pins = False
    r2 = coord.poll_once()
    assert publish_calls == 2
    assert r2["status"] == "noop"
    assert r2["pin_sync_status"] == "synced"
    assert r2["post_commit_ok"] is True
    assert sorted(ch.tables[db].keys()) == tables_before_retry
    assert ("bkt", "iceberg-warehouse/manifests/serving/stream_active_pins.json") in s3.objects

    # Poll 3: coordinator sees pin_sync_ok=True and skips calling loader completely
    r3 = coord.poll_once()
    assert r3["status"] == "noop"
    assert publish_calls == 2


def test_diff_finding_c_runbook_and_docs_cover_recovery_procedures():
    runbook = (REPO_ROOT / "docs/setup-and-operations.md").read_text(encoding="utf-8")
    assert "--verify-active-generation" in runbook
    assert "--reconcile-pins --stream-pins" in runbook
    assert "Procedure E: Kafka Broker Pod Replacement vs Lost Kafka Input" in runbook
    assert "--checkpoint-name" in runbook and "--session-id" in runbook
    assert "Preserve previous evidence before recovery" in runbook
    assert "verify_streaming_recovery.py" in runbook
    assert "duplicate_keys == 0" in runbook
    assert "Stop on mismatch" in runbook
    assert "--expected-keys" in runbook and "--expected-total-views" in runbook
    assert "600s" in runbook
    # Checklist 3-4 must use the active generation/prefix from --verify-active-generation and separate view totals from row counts
    assert "ORDER BY published_at DESC, generation_id DESC, run_id DESC LIMIT 1" not in runbook
    assert "${PREFIX}gold_pageviews_daily" in runbook
    assert "tables.<name>.row_count" in runbook
    assert "tables.pageviews_daily.total_views" in runbook
    # Procedure E 3-4 must explain unbounded expected_keys derivation and Top N independent ranking check
    assert "expected_keys` is logged only in bounded `--report-ground-truth` mode" in runbook
    assert "ORDER BY hourly_views DESC, page_title ASC" in runbook
    assert "never equate Top N summed views to overall `expected_total_views`" in runbook

    ops_doc = (REPO_ROOT / "docs/setup-and-operations.md").read_text(encoding="utf-8")
    assert "--verify-active-generation" in ops_doc and "Procedure E" in ops_doc


def test_codex_item_a_sanitized_logs_and_stream_pin_remediation(monkeypatch, caplog):
    import io
    import logging
    from botocore.exceptions import ClientError

    loader = _import_loader()
    ch = _StatefulFakeClickHouse()
    db = "wiki_obs_item_a"
    loader.ensure_clickhouse_schema(ch, database=db)

    class _PinFailS3(_MemoryS3Pins):
        def __init__(self) -> None:
            super().__init__()
            self.fail_pins = True

        def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
            if self.fail_pins and Key.endswith(("active_pins.json", "stream_active_pins.json")):
                raise RuntimeError("SYNTHETIC_MARKER")
            return super().put_object(Bucket=Bucket, Key=Key, Body=Body, **kwargs)

        def get_object(self, Bucket: str, Key: str):
            val = self.objects.get((Bucket, Key))
            if val is None:
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
            return {"Body": io.BytesIO(val)}

    d = date(2026, 11, 16)
    _make_generation_sync_mocks(monkeypatch, loader, _sample_day_payload(d, 100))
    s3 = _PinFailS3()

    def _fail_gc_batch(**_kw):
        raise RuntimeError("SYNTHETIC_MARKER")

    def _fail_gc_stream(**_kw):
        raise RuntimeError("SYNTHETIC_MARKER")

    monkeypatch.setattr(loader, "gc_old_generations", _fail_gc_batch)
    caplog.set_level(logging.WARNING, logger=loader.logger.name)

    res_batch = loader.publish_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db,
        manifest=_valid_v2_manifest(),
    )
    assert res_batch["pin_sync_status"] == "failed"
    assert res_batch["post_commit_ok"] is False
    assert "SYNTHETIC_MARKER" not in caplog.text
    assert "SYNTHETIC_MARKER" not in " ".join(res_batch["post_commit_warnings"])
    assert "operation=post_commit_gc" in caplog.text
    assert "operation=active_pin_write" in caplog.text
    assert res_batch["generation_id"] in caplog.text
    assert "error_type=RuntimeError" in caplog.text

    caplog.clear()
    monkeypatch.setattr(loader, "gc_old_stream_generations", _fail_gc_stream)
    monkeypatch.setattr(loader, "sync_table", lambda **_kw: 5)
    orig_query = ch.query

    def _fail_stream_bytes(sql: str, parameters=None):
        if "coalesce(sum(total_bytes), 0)" in sql:
            raise RuntimeError("SYNTHETIC_MARKER")
        return orig_query(sql, parameters=parameters)

    monkeypatch.setattr(ch, "query", _fail_stream_bytes)

    s_manifest = {
        "schema_version": 1,
        "source_mode": "stream",
        "status": "COMMITTED",
        "publication_status": "provisional",
        "run_id": "stream-item-a",
        "session_id": "s-item-a",
        "published_at": "2026-11-16T16:05:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3://bkt/iceberg-warehouse",
        "tables": {
            "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": 701},
            "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": 702},
        },
        "event_time_range": {"start_hour": "2026-11-16T16:00:00Z", "end_hour": "2026-11-16T16:00:00Z"},
        "cutoff_hour": "2026-11-16T16:00:00Z",
        "coverage": {"expected_hours": 1, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "full"},
        "source_versions": {},
    }
    res_stream = loader.publish_stream_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        manifest=s_manifest,
        database=db,
    )
    assert res_stream["committed"] is True
    assert res_stream["load_bytes"] is None
    assert res_stream["pin_sync_status"] == "failed"
    assert "SYNTHETIC_MARKER" not in caplog.text
    assert "SYNTHETIC_MARKER" not in " ".join(res_stream["post_commit_warnings"])
    for op_name in ("post_commit_stream_gc", "stream_active_pin_write", "stream_byte_metrics"):
        assert f"operation={op_name}" in caplog.text
    assert f"generation_id={res_stream['generation_id']}" in caplog.text
    assert "error_type=RuntimeError" in caplog.text
    assert "--reconcile-pins --stream-pins" in caplog.text
    stream_warnings = " ".join(res_stream["post_commit_warnings"])
    assert "--reconcile-pins --stream-pins" in stream_warnings
    assert "pause Iceberg snapshot expiration until verified" in stream_warnings

    caplog.clear()
    res_noop = loader.publish_stream_generation_atomically(
        s3_client=s3,
        ch_client=ch,
        bucket="bkt",
        region="sg-sin-1",
        manifest=s_manifest,
        database=db,
    )
    assert res_noop["status"] == "noop"
    assert res_noop["pin_sync_status"] == "failed"
    assert "SYNTHETIC_MARKER" not in caplog.text
    assert "SYNTHETIC_MARKER" not in " ".join(res_noop["post_commit_warnings"])
    assert "operation=stream_noop_pin_reconcile" in caplog.text
    assert f"generation_id={res_stream['generation_id']}" in caplog.text
    assert "--reconcile-pins --stream-pins" in caplog.text
    assert "pause Iceberg snapshot expiration until verified" in " ".join(res_noop["post_commit_warnings"])


def test_codex_item_b_reversed_cutoff_readers_gc_pins_and_preservations(monkeypatch):
    loader = _import_loader()
    migrations = _import_migrations()

    assert "600" in (loader.acquire_publisher_lock.__doc__ or "")

    # Part 1: Batch publication_log reversed cutoff + legacy + allow_rollback
    ch_batch = _StatefulFakeClickHouse()
    db_b = "wiki_obs_item_b_batch"
    loader.ensure_clickhouse_schema(ch_batch, database=db_b)
    s3_b = _MemoryS3Pins()
    d = date(2026, 11, 16)
    base_t = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    for short in loader.GENERATION_TABLE_SHORTS:
        ch_batch.command(f"CREATE TABLE {db_b}.pub_g_newcut_{short} AS {db_b}.{short}")
        ch_batch.command(f"CREATE TABLE {db_b}.pub_g_oldcut_{short} AS {db_b}.{short}")

    loader.record_publication(
        ch_client=ch_batch,
        database=db_b,
        run_id="run-18",
        start_date=d,
        end_date=d,
        snapshots={"pageviews_daily": 118},
        generation_id="gen-newcut",
        table_prefix="pub_g_newcut_",
        cutoff_hour="2026-11-16T18:00:00Z",
        published_at=base_t,
    )
    # Seed already-committed older cutoff with LATER published_at
    loader.record_publication(
        ch_client=ch_batch,
        database=db_b,
        run_id="run-15-late",
        start_date=d,
        end_date=d,
        snapshots={"pageviews_daily": 115},
        generation_id="gen-oldcut",
        table_prefix="pub_g_oldcut_",
        cutoff_hour="2026-11-16T15:00:00Z",
        published_at=base_t + timedelta(minutes=5),
    )

    assert migrations.resolve_active_generation(ch_batch, database=db_b)["generation_id"] == "gen-newcut"
    pin_b = loader.reconcile_active_pins(
        ch_client=ch_batch,
        s3_client=s3_b,
        bucket="bkt",
        database=db_b,
        retain_generations=1,
        gc_grace_seconds=0,
        now_utc=base_t + timedelta(minutes=10),
    )
    assert pin_b["retained_generations"] == ["gen-newcut"]
    dropped_b = loader.gc_old_generations(
        ch_client=ch_batch,
        database=db_b,
        retain_generations=1,
        gc_grace_seconds=0,
        s3_client=s3_b,
        bucket="bkt",
        now_utc=base_t + timedelta(minutes=10),
    )
    assert dropped_b == ["pub_g_oldcut_"]

    # Explicit rollback (allow_rollback=True) makes 14:00Z active, retained & pinned
    _make_generation_sync_mocks(monkeypatch, loader, _sample_day_payload(d, 140))
    rb_manifest = {
        **_valid_v2_manifest(),
        "run_id": "run-14-rollback",
        "cutoff_hour": "2026-11-16T14:00:00Z",
    }
    res_rb = loader.publish_generation_atomically(
        s3_client=s3_b,
        ch_client=ch_batch,
        bucket="bkt",
        region="sg-sin-1",
        start_date=d,
        end_date=d,
        database=db_b,
        manifest=rb_manifest,
        retain_generations=1,
        gc_grace_seconds=0,
        allow_rollback=True,
    )
    assert migrations.resolve_active_generation(ch_batch, database=db_b)["generation_id"] == res_rb["generation_id"]
    pin_rb = loader.reconcile_active_pins(
        ch_client=ch_batch,
        s3_client=s3_b,
        bucket="bkt",
        database=db_b,
        retain_generations=1,
        gc_grace_seconds=0,
        now_utc=datetime(2099, 1, 1, tzinfo=timezone.utc),
    )
    assert pin_rb["retained_generations"] == [res_rb["generation_id"]]

    # Legacy batch rows (empty cutoff_hour) still rank by published_at DESC
    db_leg = "wiki_obs_item_b_legacy"
    loader.ensure_clickhouse_schema(ch_batch, database=db_leg)
    loader.record_publication(
        ch_client=ch_batch, database=db_leg, run_id="leg-1", start_date=d, end_date=d,
        snapshots={"pageviews_daily": 1}, generation_id="gen-leg-1", table_prefix="pub_g_l1_",
        cutoff_hour="", published_at=base_t,
    )
    loader.record_publication(
        ch_client=ch_batch, database=db_leg, run_id="leg-2", start_date=d, end_date=d,
        snapshots={"pageviews_daily": 2}, generation_id="gen-leg-2", table_prefix="pub_g_l2_",
        cutoff_hour="", published_at=base_t + timedelta(minutes=1),
    )
    assert migrations.resolve_active_generation(ch_batch, database=db_leg)["generation_id"] == "gen-leg-2"

    # Part 2: Stream same-session reversed cutoff, rollback, new session, disable, legacy
    ch_s = _StatefulFakeClickHouse()
    db_s = "wiki_obs_item_b_stream"
    loader.ensure_clickhouse_schema(ch_s, database=db_s)
    loader.ensure_stream_serving_schema(ch_s, database=db_s)
    s3_s = _MemoryS3Pins()

    def _insert_stream_row(
        *, run_id: str, session_id: str, generation_id: str, table_prefix: str, cutoff_hour: str,
        published_at: datetime, snaps: dict[str, int], create_tables: bool = True,
    ) -> None:
        if create_tables:
            for short in loader.STREAM_GENERATION_TABLE_SHORTS:
                ch_s.command(f"CREATE TABLE {db_s}.{table_prefix}{short} AS {db_s}.{short}")
        ch_s.insert(
            f"{db_s}.stream_publication_log",
            [[run_id, session_id, generation_id, table_prefix, published_at, "2026-11-01T00:00:00Z", cutoff_hour, cutoff_hour, "provisional", "subset", 3, 2, 0, 0, 0, "", "COMMITTED", json.dumps(snaps)]],
            column_names=[
                "run_id", "session_id", "generation_id", "table_prefix", "published_at",
                "start_hour", "end_hour", "cutoff_hour", "publication_status", "coverage_scope",
                "expected_hours", "complete_hours", "in_progress_hours", "missing_hours",
                "zero_view_hours", "manifest_uri", "status", "snapshots_json",
            ],
        )

    _insert_stream_row(
        run_id="sr-orig-b35", session_id="orig", generation_id="sgen-b35", table_prefix="stream_pub_sg_b35_",
        cutoff_hour="2026-11-01T02:00:00Z", published_at=base_t, snaps={"hourly_traffic_summary": 501, "pageviews_hourly_top": 502},
    )
    # Seed already-committed same-session row with OLDER cutoff (01:00Z) and LATER published_at
    _insert_stream_row(
        run_id="sr-orig-b15-late", session_id="orig", generation_id="sgen-b15", table_prefix="stream_pub_sg_b15_",
        cutoff_hour="2026-11-01T01:00:00Z", published_at=base_t + timedelta(minutes=5), snaps={"hourly_traffic_summary": 401, "pageviews_hourly_top": 402},
    )

    assert migrations.resolve_active_stream_generation(ch_s, database=db_s)["generation_id"] == "sgen-b35"
    pin_s = loader.reconcile_active_pins(
        ch_client=ch_s, s3_client=s3_s, bucket="bkt", database=db_s,
        retain_generations=1, gc_grace_seconds=0, now_utc=base_t + timedelta(minutes=10), stream=True,
    )
    assert pin_s["retained_generations"] == ["sgen-b35"]
    dropped_s = loader.gc_old_stream_generations(
        ch_client=ch_s, database=db_s, retain_generations=1, gc_grace_seconds=0,
        s3_client=s3_s, bucket="bkt", now_utc=base_t + timedelta(minutes=10),
    )
    assert dropped_s == ["stream_pub_sg_b15_"]

    # Explicit rollback in same session "orig" to 01:00Z succeeds and becomes active/pinned
    monkeypatch.setattr(loader, "sync_table", lambda **_kw: 4)

    def _smanifest(run_id: str, session_id: str, cutoff: str, sa: int, sb: int) -> dict:
        return {
            "schema_version": 1,
            "source_mode": "stream",
            "status": "COMMITTED",
            "publication_status": "provisional",
            "run_id": run_id,
            "session_id": session_id,
            "published_at": "2026-12-10T12:15:00Z",
            "catalog_type": "hadoop",
            "warehouse_root": "s3://bkt/iceberg-warehouse",
            "tables": {
                "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": sa},
                "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": sb},
            },
            "event_time_range": {"start_hour": "2026-11-01T00:00:00Z", "end_hour": cutoff},
            "cutoff_hour": cutoff,
            "coverage": {"expected_hours": 3, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "subset"},
            "source_versions": {},
        }

    rb_s = loader.publish_stream_generation_atomically(
        s3_client=s3_s, ch_client=ch_s, bucket="bkt", region="sg-sin-1",
        manifest=_smanifest("sr-orig-rb", "orig", "2026-11-01T01:00:00Z", 401, 402),
        database=db_s, retain_generations=1, gc_grace_seconds=0, allow_rollback=True,
    )
    assert rb_s["status"] == "committed"
    assert migrations.resolve_active_stream_generation(ch_s, database=db_s)["generation_id"] == rb_s["generation_id"]

    # New session starting at 00:00Z supersedes old session "orig" in reader, GC & pins
    fresh_s = loader.publish_stream_generation_atomically(
        s3_client=s3_s, ch_client=ch_s, bucket="bkt", region="sg-sin-1",
        manifest=_smanifest("sr-fresh", "fresh-sess", "2026-11-01T00:00:00Z", 301, 302),
        database=db_s, retain_generations=1, gc_grace_seconds=0,
    )
    assert migrations.resolve_active_stream_generation(ch_s, database=db_s)["generation_id"] == fresh_s["generation_id"]
    assert loader.reconcile_active_pins(
        ch_client=ch_s, s3_client=s3_s, bucket="bkt", database=db_s,
        retain_generations=1, gc_grace_seconds=0, now_utc=datetime(2099, 1, 1, tzinfo=timezone.utc), stream=True,
    )["retained_generations"] == [fresh_s["generation_id"]]

    # Disable stream serving returns None, and publishing a new session afterwards re-enables it
    migrations.rollback_stream_serving_mode(ch_s, database=db_s, reason="test_disable")
    assert migrations.resolve_active_stream_generation(ch_s, database=db_s) is None
    after_disable_s = loader.publish_stream_generation_atomically(
        s3_client=s3_s, ch_client=ch_s, bucket="bkt", region="sg-sin-1",
        manifest=_smanifest("sr-after-disable", "post-disable", "2026-11-01T01:00:00Z", 305, 306),
        database=db_s, retain_generations=1, gc_grace_seconds=0,
    )
    assert migrations.resolve_active_stream_generation(ch_s, database=db_s)["generation_id"] == after_disable_s["generation_id"]

    # Legacy stream rows with empty cutoff_hour rank by published_at DESC
    db_sl = "wiki_obs_item_b_stream_leg"
    loader.ensure_stream_serving_schema(ch_s, database=db_sl)
    for idx, gid in enumerate(("sgen-leg-1", "sgen-leg-2")):
        ch_s.insert(
            f"{db_sl}.stream_publication_log",
            [[f"sl-{idx}", "leg-s", gid, f"stream_pub_sg_l{idx}_", base_t + timedelta(minutes=idx), "", "", "", "provisional", "full", 1, 1, 0, 0, 0, "", "COMMITTED", "{}"]],
            column_names=[
                "run_id", "session_id", "generation_id", "table_prefix", "published_at",
                "start_hour", "end_hour", "cutoff_hour", "publication_status", "coverage_scope",
                "expected_hours", "complete_hours", "in_progress_hours", "missing_hours",
                "zero_view_hours", "manifest_uri", "status", "snapshots_json",
            ],
        )
    assert migrations.resolve_active_stream_generation(ch_s, database=db_sl)["generation_id"] == "sgen-leg-2"


def test_regression_gold_snapshot_fencing_rejects_non_null_parent_on_first_commit():
    gold = _import_gold_job()

    class _SnapRow:
        def __init__(self, snapshot_id, parent_id, summary):
            self.snapshot_id = snapshot_id
            self.parent_id = parent_id
            self.summary = summary

    class _FakeSpark:
        def sql(self, query: str):
            return types.SimpleNamespace(
                collect=lambda: [_SnapRow(200, 150, {"run_id": "run-1"})]
            )

    with pytest.raises(RuntimeError, match="expected parent_id=None for first commit"):
        gold.capture_and_verify_written_snapshot(
            _FakeSpark(),
            "lakehouse.gold.pageviews_daily",
            run_id="run-1",
            before_snap=None,
            fence_token=1,
        )


def test_final_manifest_requires_all_declared_hours():
    manifest_mod = _import_manifest_module()
    m = dict(_valid_v2_manifest(), coverage_status="complete", publication_status="final")
    with pytest.raises(manifest_mod.ManifestValidationError, match="coverage"):
        manifest_mod.validate_publication_manifest(m)
    m.update(available_hours=24, unpublished_hours=[], expected_through_cutoff_hours=24,
             cutoff_hour="2026-11-16T23:00:00Z")
    manifest_mod.validate_publication_manifest(m)
    for change in ({"start_date": "2026-11-01"}, {"missing_hours": ["2026-11-16T09:00:00Z"]}):
        with pytest.raises(manifest_mod.ManifestValidationError, match="coverage"):
            manifest_mod.validate_publication_manifest({**m, **change})


def test_iceberg_s3_properties_custom_endpoint(monkeypatch):
    loader = _import_loader()

    class _Creds:
        access_key = "AKTEST"
        secret_key = "SKTEST"
        token = None

    class _SessionStub:
        def __init__(self, region_name: str = "") -> None:
            self.region_name = region_name

        def get_credentials(self):
            return self

        def get_frozen_credentials(self):
            return _Creds()

    monkeypatch.setattr(loader.boto3, "Session", _SessionStub)
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)

    props_linode_default, _, _ = loader.get_iceberg_s3_properties_with_expiry("sg-sin-1")
    assert props_linode_default["s3.endpoint"] == "https://sg-sin-1.linodeobjects.com"
    assert props_linode_default["s3.path-style-access"] == "true"

    monkeypatch.setenv("S3_ENDPOINT", "http://127.0.0.1:9000")
    props_local, _, _ = loader.get_iceberg_s3_properties_with_expiry("sg-sin-1")
    assert props_local["s3.endpoint"] == "http://127.0.0.1:9000"
    assert props_local["s3.path-style-access"] == "true"


def test_iceberg_rest_catalog_loading_and_background_lock_renewal(monkeypatch):
    import io
    import json
    import sys
    import time
    import types
    from botocore.exceptions import ClientError

    loader = _import_loader()

    # 1. REST catalog loading path + missing URI validation
    monkeypatch.delenv("ICEBERG_CATALOG_URI", raising=False)
    with pytest.raises(ValueError, match="ICEBERG_CATALOG_URI"):
        loader.load_iceberg_static_table(
            None,
            "bkt",
            "sg-sin-1",
            "gold",
            "pageviews_daily",
            catalog_type="rest",
            s3_properties={"s3.endpoint": "https://sg-sin-1.linodeobjects.com"},
        )

    captured_cat: list[tuple[str, dict, str]] = []

    class _FakeCatalog:
        def __init__(self, name: str, kw: dict) -> None:
            self.name = name
            self.kw = kw

        def load_table(self, ident: str):
            captured_cat.append((self.name, self.kw, ident))
            return f"loaded:{ident}"

    fake_cat_mod = types.ModuleType("pyiceberg.catalog")
    fake_cat_mod.load_catalog = lambda name, **kw: _FakeCatalog(name, kw)
    monkeypatch.setitem(sys.modules, "pyiceberg.catalog", fake_cat_mod)

    tbl = loader.load_iceberg_static_table(
        None,
        "bkt",
        "sg-sin-1",
        "gold",
        "pageviews_daily",
        catalog_type="rest",
        warehouse_prefix="iceberg-warehouse",
        catalog_uri="http://polaris:8181",
        s3_properties={"s3.endpoint": "https://sg-sin-1.linodeobjects.com"},
    )
    assert tbl == "loaded:gold.pageviews_daily"
    assert captured_cat[0][1]["type"] == "rest"
    assert captured_cat[0][1]["uri"] == "http://polaris:8181"
    assert captured_cat[0][1]["warehouse"] == "s3://bkt/iceberg-warehouse"

    # 2. Background publisher lock renewal extends expires_at and updates ETag cleanly
    class _LockS3:
        def __init__(self) -> None:
            self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
            self.seq = 0
            self.puts = 0

        def get_object(self, Bucket: str, Key: str):
            item = self.objects.get((Bucket, Key))
            if item is None:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            return {"Body": io.BytesIO(item[0]), "ETag": item[1]}

        def put_object(self, Bucket: str, Key: str, Body: bytes, IfNoneMatch=None, IfMatch=None, **_kw):
            cur = self.objects.get((Bucket, Key))
            if IfNoneMatch == "*" and cur is not None:
                raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
            if IfMatch is not None and (cur is None or cur[1] != IfMatch):
                raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
            self.seq += 1
            self.puts += 1
            etag = f'"etag-{self.seq}"'
            self.objects[(Bucket, Key)] = (Body, etag)
            return {"ETag": etag}

    s3 = _LockS3()
    loader._PUBLISHER_LOCKS.clear()
    with loader.acquire_publisher_lock(
        s3_client=s3,
        bucket="bkt",
        warehouse_prefix="wh",
        database="db_renew",
        mode="batch",
        owner_id="w-renew",
        lock_ttl_seconds=60,
        renew_interval_seconds=0.02,
    ):
        deadline = time.monotonic() + 1.0
        while s3.puts < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert s3.puts >= 2
        held_doc = json.loads(s3.objects[("bkt", "wh/locks/serving_pub_batch_db_renew.lock.json")][0].decode())
        assert held_doc["owner_id"] == "w-renew"
        assert held_doc["status"] == "HELD"

    rel_doc = json.loads(s3.objects[("bkt", "wh/locks/serving_pub_batch_db_renew.lock.json")][0].decode())
    assert rel_doc["status"] == "RELEASED"
