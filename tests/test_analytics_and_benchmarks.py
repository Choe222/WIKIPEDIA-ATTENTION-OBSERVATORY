from __future__ import annotations

import csv
from datetime import datetime, timezone
import importlib
import json
import os
from pathlib import Path
import sys
import types

REPO_ROOT = Path(__file__).resolve().parents[1]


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


def _serving_stubs() -> dict[str, types.ModuleType]:
    class _FakeClientError(Exception):
        pass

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


def test_burst_sensitivity_grid_covers_all_classes_and_cli_demo(tmp_path):
    from serving import analyze_burst_sensitivity as sens

    series = sens.build_synthetic_demo_series()
    bursts = sens.evaluate_causal_bursts_python(
        series,
        lookback_hours=48,
        min_baseline_hours=24,
        min_views=100,
        z_threshold=3.0,
        ratio_threshold=2.0,
    )
    classes = {b["attention_type"] for b in bursts}
    assert classes == {"short_lived", "sustained", "recurring"}

    out_json = tmp_path / "sensitivity.json"
    out_csv = tmp_path / "sensitivity.csv"
    rc = sens.main(["--fixture-demo", "--output-json", str(out_json), "--output-csv", str(out_csv)])
    assert rc == 0
    rows = json.loads(out_json.read_text(encoding="utf-8"))["rows"]
    assert len(rows) == 27
    assert {r["lookback_hours"] for r in rows} == {168}
    assert out_csv.exists()
    with out_csv.open(encoding="utf-8") as fh:
        csv_rows = list(csv.DictReader(fh))
    assert len(csv_rows) == 27


def test_query_suite_templates_and_runner_metrics(tmp_path):
    stubs = _serving_stubs()
    suite = _import_with_stubs("serving.run_query_suite", stubs)
    templates = suite.load_query_templates()
    assert sorted(templates) == [
        "q01_top_pages_daily",
        "q02_weekly_traffic_pattern",
        "q03_long_tail_concentration",
        "q04_attention_bursts_by_type",
        "q05_language_normalized_comparison",
        "q06_hourly_top_pages",
    ]

    class _FakeCH:
        def query(self, sql: str, parameters=None):
            assert "wiki_obs.pub_g_1_" in sql
            return types.SimpleNamespace(
                column_names=["page", "views"],
                result_rows=[("row1", 100)],
                summary={"read_rows": "1234", "read_bytes": "56789"},
            )

    rows = suite.run_suite(
        _FakeCH(),
        database="wiki_obs",
        table_prefix="pub_g_1_",
        start_date="2026-11-16",
        end_date="2026-11-16",
        language="en",
        top_k=10,
        warm_runs=2,
    )
    assert all(r["columns"] == ["page", "views"] and r["rows"] == [["row1", 100]] for r in rows)
    assert len(rows) == 6
    assert all(r["row_count"] == 1 and r["read_rows"] == 1234 and r["read_bytes"] == 56789 for r in rows)
    assert all(r["warm_p95_ms"] >= r["warm_median_ms"] for r in rows)


def test_dashboard_long_tail_concentration_and_normalized_language_sql():
    stubs = _serving_stubs()

    class _Col:
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False

    fake_st = types.ModuleType("streamlit")
    fake_st.cache_data = lambda *a, **k: (lambda fn: fn) if not (len(a) == 1 and callable(a[0]) and not k) else a[0]
    fake_st.cache_data.clear = lambda: None  # type: ignore[attr-defined]
    fake_st.sidebar = _Col()
    fake_pd = types.ModuleType("pandas")
    fake_pd.DataFrame = object
    fake_px = types.ModuleType("plotly.express")
    fake_plotly = types.ModuleType("plotly")
    fake_plotly.express = fake_px
    stubs.update({"streamlit": fake_st, "pandas": fake_pd, "plotly": fake_plotly, "plotly.express": fake_px})

    dash = _import_with_stubs("serving.dashboard", stubs)
    seen: list[str] = []
    dash._query_df = lambda sql, parameters=None: seen.append(sql) or {"ok": True}
    dash.load_long_tail_concentration("g1", "pub_g_1_", "en", "2026-11-16")
    assert len(seen) == 1
    assert "top_10_share_pct" in seen[0] and "top_100_share_pct" in seen[0] and "top_1pct_share_pct" in seen[0]


def test_replay_producer_speedup_factor_and_manifest_out(tmp_path, monkeypatch):
    import gzip
    import io

    stubs = _serving_stubs()
    fake_kafka = types.ModuleType("confluent_kafka")
    produced: list[dict] = []

    class _FakeProducer:
        def __init__(self, conf):
            self.conf = conf

        def poll(self, timeout):
            return 0

        def produce(self, topic, key=None, value=None, callback=None, on_delivery=None, **kwargs):
            produced.append(json.loads(value.decode("utf-8")))
            cb = on_delivery or callback
            if cb is not None:
                cb(None, None)

        def flush(self, timeout):
            return 0

    fake_kafka.Producer = _FakeProducer
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(b"en Main_Page 120 0\nvi Trang_Ch%C3%ADnh 45 0\n")
    gz_bytes = buf.getvalue()

    class _FakeS3:
        def get_object(self, Bucket: str, Key: str):
            return {"Body": io.BytesIO(gz_bytes), "Metadata": {"kept_rows": "360000"}}

    stubs["confluent_kafka"] = fake_kafka
    rp = _import_with_stubs("streaming.replay_producer", stubs)
    monkeypatch.setattr(rp.boto3, "client", lambda *a, **kw: _FakeS3())

    manifest_path = tmp_path / "replay_manifest.json"
    rc = rp.main(
        [
            "--bucket", "bkt",
            "--start", "2026-11-16T16",
            "--end", "2026-11-16T16",
            "--rate-limit", "0",
            "--speedup-factor", "2.0",
            "--run-id", "replay-test-run",
            "--manifest-out", str(manifest_path),
        ]
    )

    assert rc == 0
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["run_id"] == "replay-test-run"
    assert manifest["speedup_factor"] == 2.0
    assert manifest["total_delivered"] == 2
    assert len(produced) == 3  # 2 data + 1 completion
    assert produced[-1]["record_type"] == "completion"


def test_parse_spark_event_logs_multihost_and_shuffle_metrics(tmp_path):
    from scripts.parse_spark_event_logs import analyze_event_logs

    events = [
        {"Event": "SparkListenerApplicationStart", "App ID": "app-123", "App Name": "wiki-obs-silver"},
        {"Event": "SparkListenerExecutorAdded", "Executor ID": "1", "Executor Info": {"Host": "172.31.1.10", "Total Cores": 2}},
        {"Event": "SparkListenerExecutorAdded", "Executor ID": "2", "Executor Info": {"Host": "172.31.1.11", "Total Cores": 2}},
        {"Event": "SparkListenerExecutorAdded", "Executor ID": "3", "Executor Info": {"Host": "172.31.1.12", "Total Cores": 2}},
        {"Event": "SparkListenerExecutorAdded", "Executor ID": "4", "Executor Info": {"Host": "172.31.1.13", "Total Cores": 2}},
        {"Event": "SparkListenerStageCompleted", "Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0, "Stage Name": "exchange"}},
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 0,
            "Stage Attempt ID": 0,
            "Task End Reason": {"Reason": "Success"},
            "Task Info": {"Executor ID": "1", "Host": "172.31.1.10", "Duration": 100},
            "Task Metrics": {
                "Input Metrics": {"Bytes Read": 1000},
                "Shuffle Read Metrics": {"Remote Bytes Read": 100, "Local Bytes Read": 50},
                "Shuffle Write Metrics": {"Shuffle Bytes Written": 500},
                "Disk Bytes Spilled": 256,
                "Memory Bytes Spilled": 512,
            },
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 0,
            "Stage Attempt ID": 0,
            "Task End Reason": {"Reason": "Success"},
            "Task Info": {"Executor ID": "2", "Host": "172.31.1.11", "Duration": 100},
            "Task Metrics": {"Input Metrics": {"Bytes Read": 1000}, "Shuffle Write Metrics": {"Shuffle Bytes Written": 500}},
        },
        {
            "Event": "SparkListenerTaskEnd",
            "Stage ID": 0,
            "Stage Attempt ID": 0,
            "Task End Reason": {"Reason": "Success"},
            "Task Info": {"Executor ID": "3", "Host": "172.31.1.12", "Duration": 500},
            "Task Metrics": {"Input Metrics": {"Bytes Read": 0}},
        },
    ]
    log_file = tmp_path / "app-123"
    log_file.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

    report = analyze_event_logs(str(tmp_path))
    assert report["applications_analyzed"] == 1
    assert report["max_distinct_hosts_per_app"] == 4
    app = report["applications"][0]
    assert app["executor_count"] == 4
    assert app["total_executor_cores"] == 8
    assert app["shuffle_write_ratio"] == 0.5
    assert app["max_straggler_ratio"] == 5.0
    assert app["disk_spill_bytes"] == 256
