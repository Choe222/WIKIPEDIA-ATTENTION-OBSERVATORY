from __future__ import annotations

from datetime import date, datetime, timezone
import importlib
import sys
import threading
import time
import types

import pytest

from processing.common.manifest import ManifestValidationError, validate_stream_manifest


def _import_with_stubs(module_name: str, stubs: dict[str, types.ModuleType]):
    saved: dict[str, types.ModuleType | None] = {}
    preexisting_serving = {k for k in sys.modules if k.startswith("serving.")}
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
        for name in list(sys.modules):
            if name.startswith("serving.") and name not in preexisting_serving:
                sys.modules.pop(name, None)


def _make_serving_stubs() -> dict[str, types.ModuleType]:
    class _FakeClientError(Exception):
        def __init__(self, msg: str = "") -> None:
            super().__init__(msg)
            self.response = {"Error": {"Code": ""}}

    fake_ch = types.ModuleType("clickhouse_connect")
    fake_ch.get_client = lambda **kw: None
    fake_pa = types.ModuleType("pyarrow")
    fake_pa.Table = object
    fake_pi = types.ModuleType("pyiceberg")
    fake_expr = types.ModuleType("pyiceberg.expressions")
    fake_expr.EqualTo = lambda c, v: (c, v)
    fake_tbl = types.ModuleType("pyiceberg.table")
    fake_tbl.StaticTable = object
    fake_boto = types.ModuleType("boto3")
    fake_boto.Session = lambda **kw: None
    fake_boto.client = lambda *a, **kw: None
    fake_bc = types.ModuleType("botocore")
    fake_bce = types.ModuleType("botocore.exceptions")
    fake_bce.ClientError = _FakeClientError
    return {
        "clickhouse_connect": fake_ch,
        "pyarrow": fake_pa,
        "pyiceberg": fake_pi,
        "pyiceberg.expressions": fake_expr,
        "pyiceberg.table": fake_tbl,
        "boto3": fake_boto,
        "botocore": fake_bc,
        "botocore.exceptions": fake_bce,
    }


def _make_dashboard_stubs() -> dict[str, types.ModuleType]:
    stubs = _make_serving_stubs()

    class _FakeCol:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def metric(self, *a, **kw):
            return None

        def markdown(self, *a, **kw):
            return None

        def radio(self, *a, **kw):
            return "Historical batch"

    def _cache_data(*args, **kwargs):
        if len(args) == 1 and callable(args[0]) and not kwargs:
            return args[0]

        def _dec(fn):
            fn.clear = lambda: None
            return fn

        return _dec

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


def _sample_stream_manifest(
    run_id: str = "stream-s1-b1",
    snap_sum: int = 101,
    snap_top: int = 202,
    scope: str = "full",
) -> dict:
    return {
        "schema_version": 1,
        "source_mode": "stream",
        "status": "COMMITTED",
        "publication_status": "provisional",
        "run_id": run_id,
        "session_id": "s1",
        "published_at": "2026-12-11T04:10:00Z",
        "catalog_type": "hadoop",
        "warehouse_root": "s3://test-bkt/iceberg-warehouse",
        "tables": {
            "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": snap_sum},
            "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": snap_top},
        },
        "event_time_range": {
            "start_hour": "2026-11-16T16:00:00Z",
            "end_hour": "2026-11-16T17:00:00Z",
        },
        "cutoff_hour": "2026-11-16T17:00:00Z",
        "coverage": {
            "expected_hours": 2,
            "complete_hours": 2,
            "in_progress_hours": 0,
            "missing_hours": 0,
            "zero_view_hours": 0,
            "coverage_scope": scope,
        },
        "source_versions": {
            "2026-11-16T16:00:00Z": {"source_version": "sha256:111111111111", "source_revision": 1},
            "2026-11-16T17:00:00Z": {"source_version": "sha256:222222222222", "source_revision": 1},
        },
    }


def test_validate_stream_manifest_strict_contract():
    valid = _sample_stream_manifest()
    assert validate_stream_manifest(valid, expected_catalog_type="hadoop", expected_session_id="s1") == valid

    # Reject batch manifest or wrong source_mode/status/publication_status
    for mut in (
        {"source_mode": "batch"},
        {"schema_version": 2},
        {"publication_status": "final"},
        {"status": "PENDING"},
        {"session_id": ""},
        {"tables": {"hourly_traffic_summary": {"snapshot_id": 1}}},
        {"tables": {"hourly_traffic_summary": {"snapshot_id": 0}, "pageviews_hourly_top": {"snapshot_id": 2}}},
        {"coverage": {"expected_hours": 1, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 0, "coverage_scope": "partial"}},
        {"event_time_range": {"start_hour": "2026-11-16T18:00:00Z", "end_hour": "2026-11-16T17:00:00Z"}},
    ):
        bad = {**valid, **mut}
        with pytest.raises(ManifestValidationError):
            validate_stream_manifest(bad)


def test_stream_publisher_coordinator_noop_single_flight_and_coalescing():
    pub_mod = _import_with_stubs("serving.stream_publisher", _make_serving_stubs())

    m1 = _sample_stream_manifest(run_id="r1", snap_sum=10, snap_top=20)
    m2 = _sample_stream_manifest(run_id="r2", snap_sum=11, snap_top=21)
    m3 = _sample_stream_manifest(run_id="r3", snap_sum=12, snap_top=22)

    published_runs: list[str] = []
    entered_r1 = threading.Event()
    release_r1 = threading.Event()

    def _publish(m: dict) -> dict:
        published_runs.append(m["run_id"])
        if m["run_id"] == "r1":
            entered_r1.set()
            release_r1.wait(timeout=5.0)
        return {"status": "committed", "run_id": m["run_id"], "load_rows": 5}

    coord = pub_mod.StreamPublisherCoordinator(
        manifest_loader=lambda: m1,
        publish_fn=_publish,
    )

    # Start r1 in background; while in-flight, submit r2 then r3 -> r2 coalesced away, only r3 executes next!
    t = threading.Thread(target=coord.submit_or_coalesce, args=(m1,))
    t.start()
    assert entered_r1.wait(timeout=2.0)

    res2 = coord.submit_or_coalesce(m2)
    res3 = coord.submit_or_coalesce(m3)
    assert res2["status"] == "coalesced"
    assert res3["status"] == "coalesced"

    release_r1.set()
    t.join(timeout=5.0)

    # Only r1 and r3 executed (never r2!)
    assert published_runs == ["r1", "r3"]

    # Subsequent unchanged poll for r3 -> strict no-op without invoking _publish!
    coord._manifest_loader = lambda: m3
    noop_res = coord.poll_once()
    assert noop_res["status"] == "noop"
    assert noop_res["reason"] == "unchanged_snapshots"
    assert published_runs == ["r1", "r3"]


def test_dashboard_stream_mode_banner_error_transparency_and_isolation():
    dash = _import_with_stubs("serving.dashboard", _make_dashboard_stubs())

    class _FakeErrClient:
        def query(self, sql, parameters=None):
            raise ConnectionError("Connection refused to ClickHouse")

        def close(self):
            pass

    err_pub = dash.get_active_stream_publication(client=_FakeErrClient(), database="wiki_obs")
    assert err_pub.status == "error"
    assert err_pub.error_kind == "connection_error"

    ok_pub = dash.PublicationState(
        status="ok",
        generation_id="sgen-20261211T041000Z-abc123",
        table_prefix="stream_pub_sg_1_",
        metadata={
            "run_id": "stream-s1-b1",
            "session_id": "s1",
            "published_at": "2026-12-11T04:10:00Z",
            "start_hour": "2026-11-16T16:00:00Z",
            "end_hour": "2026-11-16T17:00:00Z",
            "cutoff_hour": "2026-11-16T17:00:00Z",
            "coverage_scope": "subset",
            "expected_hours": 2,
            "complete_hours": 2,
            "in_progress_hours": 0,
        },
    )
    banner = dash.format_stream_freshness_banner(ok_pub)
    assert "PROVISIONAL" in banner["source_mode"]
    assert "current traffic" not in " ".join(banner.values()).lower()
    assert banner["event_time_range"] == "2026-11-16T16:00:00Z .. 2026-11-16T17:00:00Z"
    assert banner["coverage"] == "2/2h (SUBSET)"

    # Stream queries must target ONLY stream_* tables and never touch gold_attention_bursts
    queries_seen: list[str] = []
    dash._query_df = lambda sql, parameters=None: queries_seen.append(sql) or types.SimpleNamespace(empty=True)
    dash.load_stream_hourly_summary(ok_pub.generation_id, ok_pub.table_prefix)
    dash.load_stream_available_hours(ok_pub.generation_id, ok_pub.table_prefix, "en")
    dash.load_stream_hourly_top(ok_pub.generation_id, ok_pub.table_prefix, "en", "2026-11-16 16:00:00", 10)
    assert len(queries_seen) == 3
    assert all("stream_pub_sg_1_stream_" in q for q in queries_seen)
    assert all("gold_attention_bursts" not in q and "gold_pageviews_daily" not in q for q in queries_seen)


def test_same_engine_clickhouse_detail_vs_preagg_benchmark(tmp_path, monkeypatch):
    import json

    stubs = _make_serving_stubs()

    class _FakeCH:
        def query(self, sql: str, parameters=None):
            if "system.tables" in sql:
                return types.SimpleNamespace(
                    result_rows=[
                        ("pub_g_1_gold_pageviews_daily", 50000, 4096000),
                        ("pub_g_1_daily_traffic_summary", 2, 1024),
                    ]
                )
            if "publication_log" in sql:
                return types.SimpleNamespace(
                    result_rows=[
                        (
                            "r1",
                            "gen-1",
                            "pub_g_1_",
                            datetime(2026, 11, 16, tzinfo=timezone.utc),
                            "2026-11-16",
                            "2026-11-16",
                            "2026-11-16T23:00:00Z",
                            "final",
                            "complete",
                            24,
                            24,
                            "s3://bkt/m.json",
                            "COMMITTED",
                            "{}",
                        )
                    ]
                )
            if "gold_pageviews_daily" in sql:
                time.sleep(0.004)
                return types.SimpleNamespace(
                    result_rows=[("en", 1000, 400, 600, 50), ("vi", 200, 50, 150, 10)],
                    summary={"read_rows": "50000", "read_bytes": "2048000"},
                )
            if "daily_traffic_summary" in sql:
                time.sleep(0.0005)
                return types.SimpleNamespace(
                    result_rows=[("en", 1000, 400, 600, 50), ("vi", 200, 50, 150, 10)],
                    summary={"read_rows": "2", "read_bytes": "512"},
                )
            raise AssertionError(f"Unexpected SQL: {sql}")

    bench = _import_with_stubs("serving.benchmark_raw_vs_preagg", stubs)
    monkeypatch.setattr(bench.clickhouse_connect, "get_client", lambda **kw: _FakeCH())

    res = bench.benchmark_clickhouse_detail_vs_preagg(
        _FakeCH(),
        database="wiki_obs",
        table_prefix="pub_g_1_",
        target_date=date(2026, 11, 16),
        iterations=3,
        include_storage_stats=True,
        build_refresh_seconds=4.2,
    )
    assert res["rows_match"] is True
    assert res["row_count"] == 2
    assert res["speedup"] > 1.0
    assert res["detail_read_rows"] == 50000
    assert res["preagg_read_rows"] == 2
    assert res["storage_stats"]["detail_bytes"] == 4096000
    assert res["storage_stats"]["preagg_bytes"] == 1024
    assert res["build_refresh_seconds"] == 4.2

    out_json = tmp_path / "e01_same_engine.json"
    rc = bench.main(
        [
            "--target-date",
            "2026-11-16",
            "--mode",
            "same_engine",
            "--iterations",
            "3",
            "--build-refresh-seconds",
            "4.2",
            "--output-json",
            str(out_json),
        ]
    )
    assert rc == 0
    payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert payload["mode"] == "same_engine"
    assert payload["same_engine"]["detail_read_bytes"] == 2048000


def test_archived_bursts_keep_original_metric_and_provenance():
    import json
    from pathlib import Path

    archive = json.loads((Path(__file__).parents[1] / "serving/historical_bursts.json").read_text())
    assert archive["run"] and archive["generation"]
    for lang in ("en", "vi"):
        assert archive[lang]
        for row in archive[lang]:
            assert row["growth_ratio"] == pytest.approx((row["hourly_views"] + 1) / (row["baseline_mean"] + 1))
            assert row["z_score"] >= 3 and row["growth_ratio"] >= 2


def test_dashboard_handles_connection_failure_before_query(monkeypatch):
    dash = _import_with_stubs("serving.dashboard", _make_dashboard_stubs())

    def unavailable():
        raise ConnectionError("Connection refused")

    monkeypatch.setattr(dash, "_new_client", unavailable)
    for lookup in (dash.get_active_publication, dash.get_active_stream_publication):
        state = lookup()
        assert state.status == "error" and state.error_kind == "connection_error"


def test_refresh_renders_selected_stream_in_current_pass(monkeypatch):
    dash = _import_with_stubs("serving.dashboard", _make_dashboard_stubs())
    monkeypatch.setattr(dash, "st", _make_dashboard_stubs()["streamlit"])
    events = []
    monkeypatch.setattr(dash.st, "button", lambda *args, **kwargs: True)
    monkeypatch.setattr(dash.st.cache_data, "clear", lambda: events.append("clear"))
    monkeypatch.setattr(dash.st, "rerun", lambda: events.append("extra rerun"))
    monkeypatch.setattr(dash.st.sidebar, "radio", lambda *args, **kwargs: dash.SOURCE_MODE_STREAM)
    monkeypatch.setattr(dash, "_render_streaming_replay_mode", lambda: events.append("stream"))

    dash.main()

    assert events == ["clear", "stream"]
