from __future__ import annotations

import csv
from datetime import datetime, timezone
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import types

import pytest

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


def test_plot_experiment_charts_generates_svgs_and_manifest(tmp_path):
    from scripts import plot_experiment_charts as plotter

    res_dir = tmp_path / "results"
    out_dir = tmp_path / "charts"
    res_dir.mkdir()

    (res_dir / "e01_raw_vs_preagg.json").write_text(
        json.dumps({"same_engine": {"detail_median_ms": 25.0, "preagg_median_ms": 2.0}}),
        encoding="utf-8",
    )
    (res_dir / "storage_layout.json").write_text(
        json.dumps({"layouts": [{"label": "day_lang", "q1_vi_ms": 120.0}, {"label": "day_only", "q1_vi_ms": 980.0}]}),
        encoding="utf-8",
    )
    (res_dir / "batch_scaleout_distributed.csv").write_text(
        "executors,elapsed_seconds\n1,120\n2,68\n4,39\n",
        encoding="utf-8",
    )
    (res_dir / "streaming_rate.csv").write_text(
        "batch_id,duration_ms,falling_behind\n0,1200,false\n1,11500,true\n",
        encoding="utf-8",
    )

    manifest = plotter.generate_charts(res_dir, out_dir)
    assert [c["experiment"] for c in manifest["charts"]] == ["E01", "E02", "E03", "E04"]
    for c in manifest["charts"]:
        svg = (out_dir / c["chart"]).read_text(encoding="utf-8")
        assert "<svg " in svg and "</svg>" in svg
    assert (out_dir / "charts_manifest.json").exists()


def test_emr_stream_experiment_evaluator_and_dry_run(tmp_path):
    from scripts import run_emr_stream_experiments as stream_exp

    stable = stream_exp.evaluate_rate_stage(
        "r1_100",
        target_rps=100.0,
        speedup_factor=1.0,
        trigger_seconds=10,
        samples=[
            {"input_rps": 98, "processed_rps": 120, "duration_ms": 2500, "kafka_lag_records": 0, "replay_ingest_ts": 100.0, "output_available_ts": 102.5},
            {"input_rps": 101, "processed_rps": 125, "duration_ms": 2700, "kafka_lag_records": 10, "replay_ingest_ts": 110.0, "output_available_ts": 112.7},
            {"input_rps": 100, "processed_rps": 130, "duration_ms": 2600, "kafka_lag_records": 0, "replay_ingest_ts": 120.0, "output_available_ts": 122.6},
        ],
    )
    assert stable["sustainable"] is True
    assert stable["falling_behind_batches"] == 0
    assert stable["median_e2e_latency_ms"] == 2600.0

    rec = stream_exp.compute_recovery_metrics(
        fault_ts=datetime(2026, 12, 11, 4, 0, 0, tzinfo=timezone.utc),
        restart_ts=datetime(2026, 12, 11, 4, 0, 30, tzinfo=timezone.utc),
        caught_up_ts=datetime(2026, 12, 11, 4, 1, 15, tzinfo=timezone.utc),
        reconciliation={"missing_windows": 0, "duplicate_keys": 0, "checksum_match": True},
    )
    assert rec["recovery_seconds"] == 75.0
    assert rec["catchup_seconds"] == 45.0
    assert rec["passed"] is True

    rc = stream_exp.main(["--dry-run", "--out-dir", str(tmp_path / "splan")])
    assert rc == 0
    plan = json.loads((tmp_path / "splan/stream_experiment_plan.json").read_text(encoding="utf-8"))
    assert plan["dry_run"] is True and plan["creates_resources"] is False
    assert len(plan["e04_rate_sweep"]) == 3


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


@pytest.mark.parametrize("mode", ["scaleout", "layout", "volume", "monthly", "optimize"])
def test_run_distributed_emr_modes_dry_run(tmp_path, mode):
    script = REPO_ROOT / "scripts/run_distributed_emr.sh"
    out_dir = tmp_path / f"emr_{mode}"
    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "MODE": mode,
        "DRY_RUN": "true",
        "OUT_DIR": str(out_dir),
        "BATCH_EXECUTORS": "4",
        "START_MONTH": "2026-11",
        "END_MONTH": "2026-11",
        "BUDGET_LEDGER_PATH": str(tmp_path / "absent_ledger.json"),
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert not (tmp_path / "absent_ledger.json").exists()
    if mode == "scaleout":
        rows = list(csv.DictReader((out_dir / "batch_scaleout_distributed.csv").open(encoding="utf-8")))
        assert [r["executors"] for r in rows] == ["1", "2", "4"]
    elif mode == "layout":
        rows = list(csv.DictReader((out_dir / "storage_layout_write.csv").open(encoding="utf-8")))
        assert [r["layout"] for r in rows] == ["day_lang", "day_only"]
    elif mode == "volume":
        rows = list(csv.DictReader((out_dir / "volume_scaling.csv").open(encoding="utf-8")))
        assert len(rows) == 2
    elif mode == "monthly":
        rows = list(csv.DictReader((out_dir / "cost_ledger.csv").open(encoding="utf-8")))
        assert [r["executors"] for r in rows] == ["4", "4"]
    elif mode == "optimize":
        rows = list(csv.DictReader((out_dir / "cost_ledger.csv").open(encoding="utf-8")))
        assert [r["job_name"] for r in rows] == ["optimize-aqe-parts"]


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


def test_one_shot_cloud_runner_syntax_and_dry_run(tmp_path):
    script = REPO_ROOT / "scripts/run_one_shot_cloud.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0

    out_dir = tmp_path / "oneshot_dry"
    absent_ledger = tmp_path / "absent_ledger.json"
    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "BUDGET_USD": "100",
        "DRY_RUN": "true",
        "OUT_DIR": str(out_dir),
        "BUDGET_LEDGER_PATH": str(absent_ledger),
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert not absent_ledger.exists()

    plan = json.loads((out_dir / "one_shot_plan.json").read_text(encoding="utf-8"))
    assert plan["dry_run"] is True
    assert plan["creates_resources"] is False
    assert plan["aws_region"] == "ap-southeast-2"
    assert plan["budget_usd"] == 100.0
    assert plan["max_runtime_minutes"] == 540
    assert plan["max_runtime_minutes"] < 600
    assert plan["batch_and_overall_plan"]["approved_to_run"] is True


def test_iam_policy_json_files_and_setup_script_valid():
    import re

    policies_dir = REPO_ROOT / "infra/iam/policies"
    json_files = sorted(policies_dir.glob("*.json"))
    assert len(json_files) == 5
    for jf in json_files:
        raw = jf.read_text(encoding="utf-8")
        doc = json.loads(raw)
        assert doc["Version"] == "2012-10-17"
        assert isinstance(doc["Statement"], list) and len(doc["Statement"]) >= 1
        if jf.name == "wiki_obs_dev_emr_policy.json":
            assert len(re.sub(r"\s+", "", raw)) <= 2048

    setup_sh = REPO_ROOT / "infra/iam/setup_iam_admin.sh"
    assert subprocess.run(["bash", "-n", str(setup_sh)], check=False).returncode == 0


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


def test_plot_experiment_charts_extended_e05_e06_and_optimization(tmp_path):
    from scripts.plot_experiment_charts import generate_charts

    results_dir = tmp_path / "results"
    out_dir = tmp_path / "charts"
    results_dir.mkdir()
    (results_dir / "e05_recovery.json").write_text(
        json.dumps({"recovery_seconds": 18.5, "catchup_seconds": 9.2}), encoding="utf-8"
    )
    (results_dir / "volume_scaling.csv").write_text(
        "window_label,elapsed_seconds\n1d,42.0\n7d,198.5\n", encoding="utf-8"
    )
    (results_dir / "compute_optimization.json").write_text(
        json.dumps(
            {
                "configs": [
                    {"config_id": "aqe_off_p64", "aqe_enabled": False, "shuffle_partitions": 64, "median_ms": 120.0},
                    {"config_id": "aqe_on_p64", "aqe_enabled": True, "shuffle_partitions": 64, "median_ms": 85.0},
                ]
            }
        ),
        encoding="utf-8",
    )

    manifest = generate_charts(results_dir, out_dir)
    names = {c["chart"] for c in manifest["charts"]}
    assert {"e05_recovery.svg", "e06_volume_scaling.svg", "o02_o06_compute_optimization.svg"} <= names
    for name in names:
        assert "<svg" in (out_dir / name).read_text(encoding="utf-8")
