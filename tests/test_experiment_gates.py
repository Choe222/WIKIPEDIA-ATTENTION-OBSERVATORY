from concurrent.futures import ThreadPoolExecutor
import subprocess
from pathlib import Path

import pytest

from scripts.cost_ledger import BudgetExceededError, BudgetLedger


def test_budget_reserved_before_submit_across_all_scopes_and_lost_response(tmp_path):
    ledger = BudgetLedger(tmp_path / "ledger.json")
    request = dict(applicationId="app", name="experiment", executionRoleArn="role")

    def reserve(_):
        try:
            return ledger.reserve_submission(["daily", "experiment"], request, 6, 10)
        except BudgetExceededError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        tokens = [t for t in pool.map(reserve, range(2)) if t]
    assert len(tokens) == 1
    assert set(ledger.read()["scopes"]["daily"]["jobs"]) == set(tokens)
    assert set(ledger.read()["scopes"]["experiment"]["jobs"]) == set(tokens)

    calls = []

    class Remote:
        def start_job_run(self, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                raise TimeoutError("response lost after remote submission")
            return {"jobRunId": "remote-job"}

    with pytest.raises(TimeoutError):
        ledger.submit_reserved(tokens[0], Remote())
    assert ledger.check_budget("daily", 4, 10)["allowed"]
    with pytest.raises(BudgetExceededError):
        ledger.check_budget("daily", 5, 10)
    assert ledger.submit_reserved(tokens[0], Remote()) == "remote-job"
    assert calls[0] == calls[1]
    assert calls[0]["clientToken"] == tokens[0]
    for scope in ("daily", "experiment"):
        assert set(ledger.read()["scopes"][scope]["jobs"]) == {"remote-job"}


def test_budget_scope_failure_does_not_partially_reserve(tmp_path):
    ledger = BudgetLedger(tmp_path / "ledger.json")
    request = dict(applicationId="app", name="experiment")
    ledger.reserve_submission(["daily"], request, 8, 10)
    with pytest.raises(BudgetExceededError):
        ledger.reserve_submission(["new-experiment", "daily"], request, 3, 10)
    assert "new-experiment" not in ledger.read()["scopes"]


@pytest.mark.parametrize("function,args", [
    ("wait_for_stream_started", ["missing.log", "0"]),
    ("wait_for_stream_rows", ["missing.log", "50000", "0"]),
])
def test_stream_timeout_fails_experiment(function, args):
    script = (Path(__file__).resolve().parents[1] / "scripts/run_cloud_experiments.sh").read_text()
    functions = script[script.index("wait_for_healthy() {"):script.index("run_chunked_silver() {")]
    result = subprocess.run(["bash", "-c", functions + '\n"$@"', "test", function, *args], capture_output=True)
    assert result.returncode == 1


def test_experiments_keep_watchdog_and_load_each_immutable_manifest():
    script = (Path(__file__).resolve().parents[1] / "scripts/run_cloud_experiments.sh").read_text()
    assert "shutdown -c" not in script
    assert 'wait "${REPLAY_BG_PID}" || true' not in script
    assert '--run-id ${RUN_ID}-${c_start} --no-update-latest' in script
    assert '--require-manifest --manifest-uri' in script
    assert 'done < "${OUT_DIR}/gold_chunks.csv"' in script
