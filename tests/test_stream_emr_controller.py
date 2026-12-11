from __future__ import annotations

from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import sys
import types

import pytest

from scripts.cloud_preflight import run_offline_preflight
from scripts.cost_ledger import BudgetLedger
from scripts.experiment_plan import build_experiment_plan
from scripts.stream_emr_controller import (
    DuplicateSessionError,
    SessionControlError,
    get_streaming_session_status,
    reconcile_sessions,
    start_streaming_session,
    stop_streaming_session,
)


def _load_watchdog_module():
    path = Path(__file__).resolve().parents[1] / "infra/emr/lambda/cancel_emr_job.py"
    spec = importlib.util.spec_from_file_location("cancel_emr_job", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    saved = sys.modules.get("boto3")
    if "boto3" not in sys.modules:
        sys.modules["boto3"] = types.ModuleType("boto3")
    try:
        spec.loader.exec_module(mod)
    finally:
        if saved is None:
            sys.modules.pop("boto3", None)
        else:
            sys.modules["boto3"] = saved
    return mod


cancel_matching_runs = _load_watchdog_module().cancel_matching_runs


class _FakeClock:
    def __init__(self, start: datetime | None = None) -> None:
        self.now = start or datetime(2026, 12, 11, 10, 0, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: int) -> None:
        self.now = self.now + timedelta(seconds=seconds)


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_object(self, Bucket: str, Key: str, Body: bytes, **_kw) -> None:
        self.objects[f"s3://{Bucket}/{Key}"] = Body


class _FakeScheduler:
    def __init__(self) -> None:
        self.schedules: dict[str, dict] = {}
        self.deleted: list[str] = []

    def create_schedule(self, **kwargs) -> None:
        self.schedules[kwargs["Name"]] = kwargs

    def delete_schedule(self, Name: str) -> None:
        self.deleted.append(Name)
        self.schedules.pop(Name, None)


class _FakeEMR:
    def __init__(
        self,
        *,
        drop_start_response: bool = False,
        delayed_cancel_polls: int = 0,
        cancel_raises: bool = False,
        util_known: bool = True,
    ) -> None:
        self.drop_start_response = drop_start_response
        self.delayed_cancel_polls = delayed_cancel_polls
        self.cancel_raises = cancel_raises
        self.util_known = util_known
        self.runs: dict[str, dict] = {}
        self.start_calls: list[dict] = []
        self.cancel_calls: list[str] = []
        self.stopped_apps: list[str] = []
        self._seq = 0
        self._cancel_poll_count: dict[str, int] = {}

    def start_job_run(self, **kwargs):
        self.start_calls.append(kwargs)
        token = kwargs.get("clientToken")
        for existing_id, info in self.runs.items():
            if info.get("clientToken") == token:
                if self.drop_start_response:
                    raise TimeoutError("lost network response after EMR accepted start_job_run")
                return {"jobRunId": existing_id}
        self._seq += 1
        j_id = f"jr-{self._seq}"
        self.runs[j_id] = {
            "id": j_id,
            "name": kwargs["name"],
            "tags": dict(kwargs.get("tags") or {}),
            "clientToken": token,
            "state": "RUNNING",
        }
        if self.drop_start_response:
            raise TimeoutError("lost network response after EMR accepted start_job_run")
        return {"jobRunId": j_id}

    def list_job_runs(self, applicationId: str, states: list[str] | None = None, **_kw):
        allowed = set(states or [])
        out = []
        for r in self.runs.values():
            if not allowed or r["state"] in allowed:
                out.append({"id": r["id"], "name": r["name"], "tags": r["tags"], "state": r["state"]})
        return {"jobRuns": out}

    def get_job_run(self, applicationId: str, jobRunId: str):
        r = self.runs[jobRunId]
        if r["state"] == "CANCELLING":
            cnt = self._cancel_poll_count.get(jobRunId, 0) + 1
            self._cancel_poll_count[jobRunId] = cnt
            if cnt > self.delayed_cancel_polls:
                r["state"] = "CANCELLED"
        payload = {"jobRunId": jobRunId, "state": r["state"]}
        if r["state"] == "CANCELLED" and self.util_known:
            payload["totalResourceUtilization"] = {"vCPUHour": 2.0, "memoryGBHour": 8.0, "storageGBHour": 10.0}
            payload["billedResourceUtilization"] = {"vCPUHour": 2.0, "memoryGBHour": 8.0, "storageGBHour": 10.0}
        return {"jobRun": payload}

    def cancel_job_run(self, applicationId: str, jobRunId: str):
        self.cancel_calls.append(jobRunId)
        if self.cancel_raises:
            raise RuntimeError("EMR CancelJobRun throttled")
        self.runs[jobRunId]["state"] = "CANCELLING" if self.delayed_cancel_polls > 0 else "CANCELLED"

    def stop_application(self, applicationId: str):
        self.stopped_apps.append(applicationId)


def test_stream_controller_happy_path_duplicate_guard_and_delayed_cancel(tmp_path):
    clk = _FakeClock()
    s3 = _FakeS3()
    sched = _FakeScheduler()
    emr = _FakeEMR(delayed_cancel_polls=2, util_known=True)
    ledger_path = tmp_path / "ledger.json"
    sessions_dir = tmp_path / "sessions"

    started = start_streaming_session(
        session_id="sess-1",
        checkpoint_name="ckpt-s1",
        topic="wiki.pageviews.raw",
        bootstrap_servers="10.0.1.5:19092",
        deadline_minutes=15,
        max_compute_usd=5.0,
        bucket="test-bkt",
        app_id="app-stream-1",
        execution_role_arn="arn:aws:iam::123456789012:role/stream-role",
        watchdog_lambda_arn="arn:aws:lambda:ap-southeast-2:123456789012:function:wd",
        scheduler_role_arn="arn:aws:iam::123456789012:role/sched-role",
        ledger_path=ledger_path,
        sessions_dir=sessions_dir,
        s3_client=s3,
        emr_client=emr,
        scheduler_client=sched,
        clock=clk,
    )
    assert started["status"] == "ACTIVE"
    assert started["job_run_id"] == "jr-1"
    assert started["schedule_name"] in sched.schedules
    assert len(emr.start_calls) == 1
    assert emr.start_calls[0]["mode"] == "STREAMING"

    # Duplicate start rejected before any network call
    with pytest.raises(DuplicateSessionError):
        start_streaming_session(
            session_id="sess-1",
            checkpoint_name="ckpt-s1",
            topic="wiki.pageviews.raw",
            bootstrap_servers="10.0.1.5:19092",
            deadline_minutes=15,
            max_compute_usd=5.0,
            bucket="test-bkt",
            app_id="app-stream-1",
            execution_role_arn="arn:aws:iam::123456789012:role/stream-role",
            ledger_path=ledger_path,
            sessions_dir=sessions_dir,
            s3_client=s3,
            emr_client=emr,
            scheduler_client=sched,
            clock=clk,
        )
    assert len(emr.start_calls) == 1

    st = get_streaming_session_status(
        session_id="sess-1", ledger_path=ledger_path, sessions_dir=sessions_dir, emr_client=emr, clock=clk
    )
    assert st["remote_state"] == "RUNNING"
    assert st["remaining_deadline_seconds"] == 15 * 60

    # Stop waits through delayed CANCELLING -> CANCELLED, reconciles usage, deletes watchdog, stops app
    stopped = stop_streaming_session(
        session_id="sess-1",
        stop_app=True,
        ledger_path=ledger_path,
        sessions_dir=sessions_dir,
        emr_client=emr,
        scheduler_client=sched,
        clock=clk,
        sleep_fn=lambda _s: clk.advance(1),
    )
    assert stopped["status"] == "STOPPED"
    assert stopped["remote_state"] == "CANCELLED"
    assert stopped["budget"]["usage_status"] == "known"
    assert sched.deleted == [started["schedule_name"]]
    assert emr.stopped_apps == ["app-stream-1"]


def test_stream_controller_crash_before_submit_past_deadline_never_resubmits(tmp_path):
    clk = _FakeClock()
    emr = _FakeEMR()
    ledger_path = tmp_path / "ledger.json"
    ledger = BudgetLedger(ledger_path)
    deadline_iso = (clk() + timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    ledger.reserve_submission(
        scopes=["session:crash-pre", "daily:2026-12-11"],
        request={
            "applicationId": "app-1",
            "executionRoleArn": "role-1",
            "name": "stream-crash-pre",
            "mode": "STREAMING",
            "jobDriver": {},
        },
        hard_cap_usd=1.0,
        max_compute_usd=5.0,
        deadline_at=deadline_iso,
        mode="STREAMING",
        session_id="crash-pre",
    )
    clk.advance(700)  # Past deadline
    rec = ledger.reconcile_active_jobs(
        scope="session:crash-pre", emr_client=emr, cancel_on_abort=False, now_utc=clk()
    )
    assert emr.start_calls == []
    assert rec["active"] == []
    assert ledger.get_scope_summary("session:crash-pre")["reserved_or_spent_usd"] == 0.0


def test_stream_controller_lost_response_discovers_and_cancels_without_resubmit(tmp_path):
    clk = _FakeClock()
    s3 = _FakeS3()
    sched = _FakeScheduler()
    emr = _FakeEMR(drop_start_response=True)
    ledger_path = tmp_path / "ledger.json"
    sessions_dir = tmp_path / "sessions"

    with pytest.raises(TimeoutError, match="lost network response"):
        start_streaming_session(
            session_id="sess-lost",
            checkpoint_name="ckpt-lost",
            topic="wiki.pageviews.raw",
            bootstrap_servers="10.0.1.5:19092",
            deadline_minutes=15,
            max_compute_usd=5.0,
            bucket="test-bkt",
            app_id="app-stream-1",
            execution_role_arn="role-1",
            ledger_path=ledger_path,
            sessions_dir=sessions_dir,
            s3_client=s3,
            emr_client=emr,
            scheduler_client=sched,
            clock=clk,
        )

    # Now stop/reconcile after deadline must discover jr-1 via list_job_runs and cancel WITHOUT re-submitting!
    emr.drop_start_response = False
    clk.advance(16 * 60)
    results = reconcile_sessions(
        ledger_path=ledger_path,
        sessions_dir=sessions_dir,
        emr_client=emr,
        scheduler_client=sched,
        clock=clk,
        sleep_fn=lambda _s: None,
    )
    assert len(emr.start_calls) == 1  # Never re-submitted!
    assert emr.cancel_calls == ["jr-1"]
    assert results[0]["status"] == "STOPPED"


def test_stream_controller_cancel_error_preserves_failure_and_reservation(tmp_path):
    clk = _FakeClock()
    s3 = _FakeS3()
    sched = _FakeScheduler()
    emr = _FakeEMR(cancel_raises=True)
    ledger_path = tmp_path / "ledger.json"
    sessions_dir = tmp_path / "sessions"

    start_streaming_session(
        session_id="sess-err",
        checkpoint_name="ckpt-err",
        topic="wiki.pageviews.raw",
        bootstrap_servers="10.0.1.5:19092",
        deadline_minutes=15,
        max_compute_usd=5.0,
        bucket="test-bkt",
        app_id="app-stream-1",
        execution_role_arn="role-1",
        ledger_path=ledger_path,
        sessions_dir=sessions_dir,
        s3_client=s3,
        emr_client=emr,
        scheduler_client=sched,
        clock=clk,
    )

    with pytest.raises(SessionControlError, match="cancel_error"):
        stop_streaming_session(
            session_id="sess-err",
            wait_seconds=0,
            ledger_path=ledger_path,
            sessions_dir=sessions_dir,
            emr_client=emr,
            scheduler_client=sched,
            clock=clk,
            sleep_fn=lambda _s: None,
        )

    summary = BudgetLedger(ledger_path).get_scope_summary("session:sess-err")
    assert summary["usage_status"] == "unknown"
    assert summary["reserved_or_spent_usd"] > 0.0


def test_watchdog_lambda_cancels_known_and_discovered_runs_without_submitting():
    emr = _FakeEMR()
    emr.runs["jr-99"] = {
        "id": "jr-99",
        "name": "stream-wd-1",
        "tags": {"session_id": "wd-1", "client_token": "tok-99"},
        "state": "RUNNING",
    }
    res = cancel_matching_runs(emr, {"application_id": "app-1", "session_id": "wd-1"})
    assert res["cancelled"] == ["jr-99"]
    assert emr.runs["jr-99"]["state"] == "CANCELLED"
    assert emr.start_calls == []


def test_lost_lease_blocks_publication_in_orchestrator(tmp_path):
    from scripts import hourly_orchestrator as orch

    calls: list[str] = []

    class _FakeLeaseMgr:
        def __init__(self, *a, **kw):
            self.renew_calls = 0

        def acquire(self, **_kw):
            return {"fence_token": 7}

        def renew(self, **_kw):
            self.renew_calls += 1
            # Fail on the 2nd renewal (immediately before serving_load)
            if self.renew_calls >= 2:
                raise orch.LeaseLostError("lease stolen before serving_load")

        def release(self, **_kw):
            pass

    def _runner(cmd, stage):
        calls.append(stage)
        return "generation_id=gen-1"

    orig_mgr = orch.S3LeaseManager
    orch.S3LeaseManager = _FakeLeaseMgr  # type: ignore[assignment]
    try:
        rc, summary = orch.orchestrate(
            bucket="bkt",
            region="ap-southeast-2",
            execution_backend="local_spark",
            catalog_type="hadoop",
            warehouse_prefix="wh",
            target_hour_str="2026-12-11T10",
            run_id="run-lease-test",
            out_dir=tmp_path / "out",
            journal_path=tmp_path / "journal.json",
            lease_ttl_seconds=60,
            s3_client=types.SimpleNamespace(
                list_objects_v2=lambda **_kw: {"Contents": []},
                get_object=lambda **_kw: {"Body": types.SimpleNamespace(read=lambda: b'{"coverage_status": "complete", "publication_status": "final"}')},
                put_object=lambda **_kw: None,
            ),
            command_runner=_runner,
            skip_job_upload=True,
        )
    finally:
        orch.S3LeaseManager = orig_mgr  # type: ignore[assignment]

    assert rc == 1
    assert summary["failed_stage"] == "lease_lost"
    assert "gold" in calls
    assert "serving_load" not in calls


def test_offline_preflight_and_experiment_plan_budget_rules():
    pre = run_offline_preflight(Path(__file__).resolve().parents[1])
    assert pre["passed"] is True, pre

    ok_plan = build_experiment_plan(
        budget_usd=50.0,
        bucket="test-bucket",
        start_date="2026-11-01",
        end_date="2026-11-07",
    )
    assert ok_plan["approved_to_run"] is True
    assert ok_plan["reserve_usd_20pct"] == 10.0
    assert ok_plan["planned_ceiling_usd_80pct"] == 40.0
    assert ok_plan["estimated_total_upper_usd"] <= 40.0

    # Too-small budget must fail quota check
    tight_plan = build_experiment_plan(
        budget_usd=2.0,
        bucket="test-bucket",
        start_date="2026-11-01",
        end_date="2026-11-07",
    )
    assert tight_plan["approved_to_run"] is False
    assert tight_plan["within_planned_ceiling"] is False
