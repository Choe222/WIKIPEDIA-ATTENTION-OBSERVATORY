"""Offline checks for isolated Q03 experiments and E01 log summaries."""
import importlib
import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


def _script(monkeypatch, name, client, out):
    module = SimpleNamespace(get_client=lambda **kwargs: client)
    monkeypatch.setitem(sys.modules, "clickhouse_connect", module)
    monkeypatch.setattr(sys, "argv", [name, "--out", str(out)])
    script = importlib.import_module("scripts." + name)
    monkeypatch.setattr(script, "clickhouse_connect", module)
    return script


def test_q03_preserves_existing_database(monkeypatch, tmp_path):
    ch = Mock()
    script = _script(monkeypatch, "run_q03_preagg_experiment", ch, tmp_path / "out")
    monkeypatch.setattr(script, "resolve_active_generation", lambda *a, **kw: {
        "generation_id": "test", "table_prefix": "gen_", "start_date": "2026-11-01",
        "end_date": "2026-11-30",
    })
    ch.command.side_effect = RuntimeError("already exists")
    with pytest.raises(RuntimeError, match="already exists"):
        script.main()
    ch.command.assert_called_once_with("CREATE DATABASE wiki_obs_q03_preagg_exp")
    ch.close.assert_called_once()


def test_q03_result_mismatch_skips_benchmark(monkeypatch, tmp_path):
    out = tmp_path / "out"
    ch = Mock()
    script = _script(monkeypatch, "run_q03_preagg_experiment", ch, out)
    monkeypatch.setattr(script, "resolve_active_generation", lambda *a, **kw: {
        "generation_id": "test", "table_prefix": "gen_", "start_date": "2026-11-01",
        "end_date": "2026-11-30",
    })
    ch.query.side_effect = [SimpleNamespace(first_row=row) for row in
                            [(1, 2), (3, 4), (1,), (2,), (3,), (4,)]]
    assert script.main() == 1
    assert json.loads(out.read_text())["cells"] == []
    assert ch.command.call_args.args[0] == "DROP DATABASE IF EXISTS wiki_obs_q03_preagg_exp"


def test_e01_failures_do_not_emit_nan_or_latency(monkeypatch, tmp_path):
    out = tmp_path / "out"
    ch = Mock()
    script = _script(monkeypatch, "dump_e01_query_log_audit", ch, out)
    ch.query.return_value.result_rows = [
        ("q03", "ExceptionWhileProcessing", 241, 99, 0, 1, 0, 0, float("nan"), float("nan"), 42)
    ]
    assert script.main() == 0
    row = json.loads(out.read_text())["rows"][0]
    assert row["p50_succ_ms"] is None and row["avg_read_bytes_succ"] is None
