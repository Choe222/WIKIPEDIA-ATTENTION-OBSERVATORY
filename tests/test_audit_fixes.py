from __future__ import annotations

import argparse
from collections import deque
from contextlib import contextmanager
import importlib
from pathlib import Path
import sys
import types

import pytest

from ingestion import ingest_pageviews
from scripts import linode_k3s_cluster as linode
from serving import migrations


@contextmanager
def _isolated_import(module_name: str, stubs: dict[str, types.ModuleType]):
    """Import a module with temporary sys.modules stubs and clean up all newly cached modules."""
    preexisting = set(sys.modules)
    saved = {name: sys.modules.get(name) for name in stubs}
    for name, mod in stubs.items():
        sys.modules[name] = mod
    sys.modules.pop(module_name, None)
    try:
        yield importlib.import_module(module_name)
    finally:
        for name in list(sys.modules):
            if name not in preexisting:
                sys.modules.pop(name, None)
        for name, orig in saved.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig


def _serving_stubs() -> dict[str, types.ModuleType]:
    class _FakeDF:
        empty = True

    fake_ch = types.ModuleType("clickhouse_connect")
    fake_ch.get_client = lambda **_kw: None
    fake_pd = types.ModuleType("pandas")
    fake_pd.DataFrame = _FakeDF
    fake_px = types.ModuleType("plotly.express")
    fake_plotly = types.ModuleType("plotly")
    fake_plotly.express = fake_px
    fake_st = types.ModuleType("streamlit")
    fake_st.cache_data = lambda **_kw: (lambda fn: fn)
    fake_st.session_state = {}
    fake_pa = types.ModuleType("pyarrow")
    fake_pa.Table = object
    fake_pi = types.ModuleType("pyiceberg")
    fake_pi_exp = types.ModuleType("pyiceberg.expressions")
    fake_pi_exp.EqualTo = lambda col, val: (col, val)
    fake_pi_tbl = types.ModuleType("pyiceberg.table")
    fake_pi_tbl.StaticTable = object
    return {
        "clickhouse_connect": fake_ch,
        "pandas": fake_pd,
        "plotly": fake_plotly,
        "plotly.express": fake_px,
        "streamlit": fake_st,
        "pyarrow": fake_pa,
        "pyiceberg": fake_pi,
        "pyiceberg.expressions": fake_pi_exp,
        "pyiceberg.table": fake_pi_tbl,
    }


def _pyspark_stubs() -> dict[str, types.ModuleType]:
    class _FakeCol:
        def __ge__(self, _other):
            return _FakeCol()

        def __le__(self, _other):
            return _FakeCol()

        def __lt__(self, _other):
            return _FakeCol()

        def __gt__(self, _other):
            return _FakeCol()

        def __ne__(self, _other):
            return _FakeCol()

        def __sub__(self, _other):
            return _FakeCol()

        def __and__(self, _other):
            return _FakeCol()

        def __or__(self, _other):
            return _FakeCol()

        def isNotNull(self):
            return _FakeCol()

        def isNull(self):
            return _FakeCol()

        def alias(self, _name):
            return _FakeCol()

    class _Dummy:
        pass

    pyspark_mod = types.ModuleType("pyspark")
    sql_mod = types.ModuleType("pyspark.sql")
    streaming_mod = types.ModuleType("pyspark.sql.streaming")
    pyspark_mod.StorageLevel = _Dummy
    sql_mod.DataFrame = _Dummy
    sql_mod.SparkSession = _Dummy
    sql_mod.Window = _Dummy
    sql_mod.functions = types.SimpleNamespace(
        col=lambda _name: _FakeCol(),
        lit=lambda _v: _FakeCol(),
        when=lambda *_a, **_kw: types.SimpleNamespace(otherwise=lambda *_oa: _FakeCol()),
        coalesce=lambda *_a, **_kw: _FakeCol(),
        sum=lambda *_a, **_kw: _FakeCol(),
        count=lambda *_a, **_kw: _FakeCol(),
        abs=lambda *_a, **_kw: _FakeCol(),
    )
    sql_mod.types = types.SimpleNamespace()
    streaming_mod.StreamingQueryListener = _Dummy
    return {
        "pyspark": pyspark_mod,
        "pyspark.sql": sql_mod,
        "pyspark.sql.streaming": streaming_mod,
    }


def test_linode_up_rolls_back_vms_on_ssh_timeout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    deleted_ids: list[int] = []
    created_seq = iter([101, 102])

    monkeypatch.setenv("LINODE_TOKEN", "fake-token")
    monkeypatch.setenv("WIKI_OBS_SSH_CIDR", "203.0.113.10/32")

    def fake_api(method: str, path: str, _token: str, payload=None):
        if method == "GET" and path == "/vpcs":
            return {"data": [{"id": 1, "label": "wiki-obs-vpc", "subnets": [{"id": 2}]}]}
        if method == "GET" and path == "/networking/firewalls":
            return {"data": [{"id": 3, "label": "wiki-obs-fw"}]}
        if method == "GET" and path == "/linode/instances":
            return {"data": []}
        if method == "POST" and path == "/linode/instances":
            lid = next(created_seq)
            return {"id": lid, "ipv4": [f"198.51.100.{lid}"]}
        if method == "GET" and path.startswith("/linode/instances/"):
            lid = int(path.rsplit("/", 1)[-1])
            return {"id": lid, "status": "running", "ipv4": [f"198.51.100.{lid}"]}
        if method == "DELETE" and path.startswith("/linode/instances/"):
            deleted_ids.append(int(path.rsplit("/", 1)[-1]))
            return {}
        raise AssertionError(f"Unexpected call: {method} {path}")

    key_file = tmp_path / "id_ed25519"
    key_file.write_text("priv", encoding="utf-8")
    (tmp_path / "id_ed25519.pub").write_text("ssh-ed25519 AAAA test", encoding="utf-8")
    state_file = tmp_path / "state.json"

    monkeypatch.setattr(linode, "api_request", fake_api)
    monkeypatch.setattr(linode, "wait_ssh", lambda *_a, **_kw: (_ for _ in ()).throw(TimeoutError("ssh timeout")))

    args = argparse.Namespace(
        region="sg-sin-2",
        type="g6-standard-6",
        image="linode/ubuntu24.04",
        workers=1,
        state_file=str(state_file),
        ssh_key=str(key_file),
        ssh_cidr="",
        allow_open_ssh=False,
    )
    with pytest.raises(TimeoutError, match="ssh timeout"):
        linode.cmd_up(args)

    assert sorted(deleted_ids) == [101, 102]
    assert not state_file.exists()


def test_linode_ssh_cidr_guard_and_cmd_down_ignores_unrelated_vms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.delenv("WIKI_OBS_SSH_CIDR", raising=False)
    with pytest.raises(ValueError, match="--ssh-cidr"):
        linode._resolve_ssh_cidr("", False)
    assert linode._resolve_ssh_cidr("198.51.100.5/32", False) == "198.51.100.5/32"
    assert linode._resolve_ssh_cidr("", True) == "0.0.0.0/0"

    monkeypatch.setenv("LINODE_TOKEN", "fake-token")
    monkeypatch.setattr(
        linode,
        "api_request",
        lambda method, path, _t, _p=None: {"data": [{"id": 999, "label": "other-vm", "tags": ["other"]}]}
        if (method, path) == ("GET", "/linode/instances")
        else {"data": []},
    )
    assert linode.cmd_down(argparse.Namespace(state_file=str(tmp_path / "missing.json"))) == 0


def test_verify_boundary_returns_nonzero_on_mismatch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    class _FakeDF:
        def filter(self, *_a):
            return self

        def select(self, *_a):
            return self

        def join(self, *_a, **_kw):
            return self

        def agg(self, *_a):
            return self

        def collect(self):
            return [
                types.SimpleNamespace(
                    union_rows=10,
                    key_diffs=2,
                    z_diffs=0,
                    type_diffs=0,
                    ep_count_diffs=0,
                )
            ]

    class _FakeSpark:
        def __init__(self):
            self.conf = types.SimpleNamespace(set=lambda *_a: None)
            self.stopped = False

        def table(self, *_a):
            return _FakeDF()

        def stop(self):
            self.stopped = True

    with _isolated_import("processing.spark.jobs.verify_boundary_and_parity", _pyspark_stubs()) as vbp:
        fake_spark = _FakeSpark()
        monkeypatch.setattr(vbp, "create_spark_session", lambda **_kw: fake_spark)
        monkeypatch.setattr(vbp.gold, "build_attention_bursts", lambda **_kw: _FakeDF())

        out_json = tmp_path / "boundary.json"
        rc = vbp.main(["--mode", "boundary", "--bucket", "test-bkt", "--output-json", str(out_json)])
        assert rc == 1
        assert fake_spark.stopped is True


def test_stream_atomic_json_s3a_skips_delete_before_rename():
    calls: list[str] = []

    class _Out:
        def write(self, data: bytes):
            calls.append(f"write:{len(data)}")

        def close(self):
            calls.append("close")

    class _FS:
        def exists(self, _p):
            return True

        def mkdirs(self, _p):
            calls.append("mkdirs")

        def create(self, path, overwrite: bool):
            calls.append(f"create:{path}:{overwrite}")
            return _Out()

        def delete(self, *_a):
            raise AssertionError("Must not delete S3A target before writing")

        def rename(self, *_a):
            raise AssertionError("Must not issue non-atomic S3A rename")

    class _FakePath:
        def __init__(self, uri: str):
            self._uri = uri

        def getFileSystem(self, _hc):
            return _FS()

        def getParent(self):
            return "parent"

        def __str__(self) -> str:
            return self._uri

    spark = types.SimpleNamespace(
        _jvm=types.SimpleNamespace(
            org=types.SimpleNamespace(
                apache=types.SimpleNamespace(
                    hadoop=types.SimpleNamespace(
                        fs=types.SimpleNamespace(Path=_FakePath)
                    )
                )
            )
        ),
        _jsc=types.SimpleNamespace(hadoopConfiguration=lambda: {}),
    )
    with _isolated_import("processing.spark.jobs.stream_pageviews", _pyspark_stubs()) as sp:
        sp._write_json_text_atomic(spark, "s3a://bkt/manifests/latest.json", '{"ok":true}')
    assert calls == ["create:s3a://bkt/manifests/latest.json:True", "write:11", "close"]


def test_validate_identifier_and_dashboard_30_day_window(monkeypatch: pytest.MonkeyPatch):
    with _isolated_import("serving.dashboard", _serving_stubs()) as dash:
        assert migrations.validate_identifier("wiki_obs") == "wiki_obs"
        for bad in ("", "wiki_obs; DROP TABLE x", "wiki-obs", "123db", "db.sub"):
            with pytest.raises(ValueError, match="database"):
                migrations.validate_identifier(bad)
            with pytest.raises(ValueError, match="database"):
                dash._qualified_table("", "daily_traffic_summary", database=bad)

        captured_sql: list[str] = []
        monkeypatch.setattr(
            dash,
            "_query_df",
            lambda sql, parameters=None: captured_sql.append(sql) or types.SimpleNamespace(empty=True),
        )
        dash.load_daily_summary("g1", "", "2026-11-30", 30)
        assert "greatest(0, %(window_days)s - 1)" in captured_sql[0]


def test_stream_publisher_history_bounded_and_unbounded_loop():
    with _isolated_import("serving.stream_publisher", _serving_stubs()) as pub:
        coord = pub.StreamPublisherCoordinator(
            manifest_loader=lambda: None,
            publish_fn=lambda _m: {"status": "noop"},
        )
        res = coord.run_loop(poll_interval_seconds=0.0, max_iterations=250, sleep_fn=lambda _s: None)
        assert len(res) == 250
        assert isinstance(coord.history, deque)
        assert len(coord.history) == 200


def test_ingest_s3_endpoint_resolution(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)
    assert ingest_pageviews._resolve_s3_endpoint("sg-sin-1") == "https://sg-sin-1.linodeobjects.com"
    monkeypatch.setenv("S3_ENDPOINT", "https://sg-sin-1.linodeobjects.com")
    assert ingest_pageviews._resolve_s3_endpoint("sg-sin-1") == "https://sg-sin-1.linodeobjects.com"
    monkeypatch.delenv("S3_ENDPOINT")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
    assert ingest_pageviews._resolve_s3_endpoint("sg-sin-1") == "http://127.0.0.1:9000"


@pytest.mark.parametrize("budget, expected", [("6", 0), ("5.99", 1), ("150", 0)])
def test_linode_cost_uses_caller_budget(tmp_path, monkeypatch, capsys, budget, expected):
    import json

    monkeypatch.setenv("LINODE_TOKEN", "test")
    monkeypatch.setenv("BUCKET", "example")
    monkeypatch.setenv("BUDGET_USD", budget)
    monkeypatch.setattr(linode, "api_request", lambda *args: {"data": []})
    monkeypatch.setattr(sys, "argv", [
        "linode_k3s_cluster.py", "cost", "--hourly-rate", "1", "--elapsed-hours", "1",
        "--state-file", str(tmp_path / "absent.json"),
    ])
    assert linode.main() == expected
    report = json.loads(capsys.readouterr().out)
    assert report["budget_usd"] == float(budget)
    assert report["within_budget"] == (expected == 0)
