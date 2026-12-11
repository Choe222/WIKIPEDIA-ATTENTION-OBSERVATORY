#!/usr/bin/env python3
"""Lifecycle, deadline watchdog, and budget controller for EMR Serverless streaming sessions."""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import time
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.cost_ledger import (  # noqa: E402
    ACTIVE_JOB_STATES,
    ARM_MEM_USD,
    ARM_VCPU_USD,
    TERMINAL_JOB_STATES,
    BudgetLedger,
    find_matching_job_runs,
)
from scripts.emr_artifacts import (  # noqa: E402
    PINNED_EMR_RELEASE,
    artifact_root,
    build_artifacts,
    build_streaming_spark_submit_params,
    upload_artifacts,
)

DEFAULT_SESSIONS_DIR = Path("results/sessions")
ACTIVE_SESSION_STATUSES = {"RESERVING", "ACTIVE", "CANCELLING"}


class DuplicateSessionError(RuntimeError):
    """Raised when starting a session ID that already has an active/pending run."""


class SessionControlError(RuntimeError):
    """Raised when stop/cancel/watchdog encounters a non-terminal job or API failure."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_utc(value: str | None) -> datetime | None:
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def compute_streaming_cap_usd(
    executors: int, deadline_minutes: int, grace_minutes: int = 5
) -> float:
    """Compute conservative upper-bound USD reservation for a bounded streaming session."""
    if executors < 1:
        raise ValueError("executors must be >= 1")
    if deadline_minutes < 1:
        raise ValueError("deadline_minutes must be >= 1")
    workers = executors + 1
    hourly_rate = (workers * 4) * ARM_VCPU_USD + (workers * 16) * ARM_MEM_USD
    return round(hourly_rate * ((deadline_minutes + max(0, grace_minutes)) / 60.0), 4)


def _session_path(sessions_dir: Path, session_id: str) -> Path:
    safe_id = session_id.replace("/", "_")
    return sessions_dir / f"{safe_id}.json"


def _read_session(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _write_session_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _schedule_name_for_session(session_id: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in session_id)
    return f"wiki-obs-stream-wd-{cleaned}"[:64]


def _default_clients(region: str, profile: str | None = None):
    import boto3

    kwargs: dict[str, Any] = {"region_name": region}
    if profile:
        kwargs["profile_name"] = profile
    sess = boto3.Session(**kwargs)
    return (
        sess.client("s3", region_name=region),
        sess.client("emr-serverless", region_name=region),
        sess.client("scheduler", region_name=region),
    )


def _create_watchdog_schedule(
    scheduler_client,
    schedule_name: str,
    deadline_dt: datetime,
    lambda_arn: str,
    scheduler_role_arn: str,
    payload: dict[str, Any],
) -> str:
    at_expr = f"at({deadline_dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')})"
    scheduler_client.create_schedule(
        Name=schedule_name,
        ScheduleExpression=at_expr,
        ScheduleExpressionTimezone="UTC",
        FlexibleTimeWindow={"Mode": "OFF"},
        ActionAfterCompletion="DELETE",
        Target={
            "Arn": lambda_arn,
            "RoleArn": scheduler_role_arn,
            "Input": json.dumps(payload),
        },
    )
    return schedule_name


def _delete_watchdog_schedule(scheduler_client, schedule_name: str | None) -> None:
    if not scheduler_client or not schedule_name:
        return
    try:
        scheduler_client.delete_schedule(Name=schedule_name)
    except Exception as exc:
        if "ResourceNotFound" in type(exc).__name__ or "ResourceNotFound" in str(exc):
            return
        raise


def start_streaming_session(
    *,
    session_id: str,
    checkpoint_name: str,
    topic: str,
    bootstrap_servers: str,
    deadline_minutes: int,
    max_compute_usd: float,
    bucket: str,
    app_id: str,
    execution_role_arn: str,
    region: str = "ap-southeast-2",
    profile: str = "",
    catalog_type: str = "glue",
    warehouse_prefix: str = "iceberg-warehouse-glue",
    jars_s3_prefix: str = "",
    executors: int = 2,
    shuffle_partitions: int = 16,
    trigger_seconds: int = 10,
    watermark_hours: int = 2,
    overall_budget_scope: str = "",
    overall_budget_usd: float | None = None,
    watchdog_lambda_arn: str = "",
    scheduler_role_arn: str = "",
    owner: str = "wiki-obs",
    dry_run: bool = False,
    ledger_path: str | Path | None = None,
    sessions_dir: Path = DEFAULT_SESSIONS_DIR,
    repo_root: Path = REPO_ROOT,
    s3_client=None,
    emr_client=None,
    scheduler_client=None,
    clock: Callable[[], datetime] = _utc_now,
) -> dict[str, Any]:
    """Reserve budget, arm independent deadline watchdog, and submit STREAMING EMR job."""
    if not session_id or not checkpoint_name or not topic or not bootstrap_servers:
        raise ValueError("session_id, checkpoint_name, topic, and bootstrap_servers are required")
    if not bucket or not app_id or not execution_role_arn:
        raise ValueError("bucket, app_id, and execution_role_arn are required")

    sess_file = _session_path(sessions_dir, session_id)
    existing = _read_session(sess_file)
    if existing and existing.get("status") in ACTIVE_SESSION_STATUSES:
        raise DuplicateSessionError(
            f"Session '{session_id}' already exists in status={existing.get('status')} "
            f"(job_run_id={existing.get('job_run_id')})"
        )

    now = clock().astimezone(timezone.utc)
    deadline_dt = now + timedelta(minutes=int(deadline_minutes))
    deadline_iso = _format_utc(deadline_dt)
    cap_usd = compute_streaming_cap_usd(executors=executors, deadline_minutes=deadline_minutes)
    session_scope = f"session:{session_id}"
    daily_scope = f"daily:{now.strftime('%Y-%m-%d')}"
    scopes = [session_scope, daily_scope]
    if overall_budget_scope:
        scopes.append(overall_budget_scope)

    jars_prefix = jars_s3_prefix or f"s3://{bucket}/jobs/jars/{PINNED_EMR_RELEASE}"
    job_name = f"stream-{session_id}"

    if dry_run:
        digest, _ = build_artifacts(repo_root)
        art_root = artifact_root(bucket, digest)
        ledger = BudgetLedger(ledger_path)
        ledger.check_budget(scopes=[session_scope, daily_scope], hard_cap_usd=cap_usd, max_compute_usd=max_compute_usd, job_name=job_name)
        if overall_budget_scope and overall_budget_usd is not None:
            ledger.check_budget(scopes=[overall_budget_scope], hard_cap_usd=cap_usd, max_compute_usd=overall_budget_usd, job_name=job_name)
        return {
            "dry_run": True,
            "session_id": session_id,
            "app_id": app_id,
            "job_name": job_name,
            "artifact_root": art_root,
            "jars_s3_prefix": jars_prefix,
            "cap_usd": cap_usd,
            "deadline_at": deadline_iso,
            "scopes": scopes,
        }

    if s3_client is None or emr_client is None:
        d_s3, d_emr, d_sched = _default_clients(region=region, profile=profile or None)
        s3_client = s3_client or d_s3
        emr_client = emr_client or d_emr
        scheduler_client = scheduler_client or d_sched

    ledger = BudgetLedger(ledger_path)
    # Reconcile prior active/pending runs before any new submission.
    prior_rec = ledger.reconcile_active_jobs(
        scope=daily_scope,
        emr_client=emr_client,
        app_id_override=app_id,
        cancel_on_abort=False,
        now_utc=now,
    )
    if prior_rec.get("active"):
        raise SessionControlError(
            f"Refusing new streaming session while active/orphan runs remain: {prior_rec['active']}"
        )

    if overall_budget_scope and overall_budget_usd is not None:
        ledger.check_budget(
            scopes=[overall_budget_scope],
            hard_cap_usd=cap_usd,
            max_compute_usd=overall_budget_usd,
            job_name=job_name,
        )

    art_root = upload_artifacts(s3_client, bucket, repo_root)
    spark_params = build_streaming_spark_submit_params(
        artifact_root_uri=art_root,
        jars_s3_prefix=jars_prefix,
        executors=executors,
        shuffle_partitions=shuffle_partitions,
    )
    entry_args = [
        "--bucket", bucket,
        "--region", region,
        "--bootstrap-servers", bootstrap_servers,
        "--topic", topic,
        "--checkpoint-name", checkpoint_name,
        "--trigger-seconds", str(trigger_seconds),
        "--shuffle-partitions", str(shuffle_partitions),
        "--watermark-hours", str(watermark_hours),
        "--catalog-type", catalog_type,
        "--warehouse-prefix", warehouse_prefix,
    ]
    base_tags = {
        "project": "wiki-obs",
        "run_id": session_id,
        "session_id": session_id,
        "owner": owner,
        "expires_at": deadline_iso,
    }
    request = {
        "applicationId": app_id,
        "executionRoleArn": execution_role_arn,
        "name": job_name,
        "mode": "STREAMING",
        "jobDriver": {
            "sparkSubmit": {
                "entryPoint": f"{art_root}/stream_pageviews.py",
                "entryPointArguments": entry_args,
                "sparkSubmitParameters": spark_params,
            }
        },
        "tags": dict(base_tags),
    }

    token = ledger.reserve_submission(
        scopes=scopes,
        request=request,
        hard_cap_usd=cap_usd,
        max_compute_usd=max_compute_usd,
        deadline_at=deadline_iso,
        mode="STREAMING",
        session_id=session_id,
    )
    # Persist client_token inside the EMR request tags for tag-based orphan discovery.
    with ledger._locked(shared=False):
        data = ledger._read_unlocked()
        for sc in set(scopes):
            req = data["scopes"][sc]["jobs"][token].get("submission_request")
            if isinstance(req, dict):
                req.setdefault("tags", {})["client_token"] = token
        ledger._write_unlocked(data)

    schedule_name = ""
    session_doc: dict[str, Any] = {
        "session_id": session_id,
        "app_id": app_id,
        "execution_role_arn": execution_role_arn,
        "job_name": job_name,
        "job_run_id": None,
        "client_token": token,
        "status": "RESERVING",
        "scopes": scopes,
        "cap_usd": cap_usd,
        "checkpoint_name": checkpoint_name,
        "topic": topic,
        "bootstrap_servers": bootstrap_servers,
        "created_at": _format_utc(now),
        "deadline_at": deadline_iso,
        "schedule_name": "",
        "region": region,
    }
    _write_session_atomic(sess_file, session_doc)

    if watchdog_lambda_arn and scheduler_role_arn and scheduler_client is not None:
        schedule_name = _schedule_name_for_session(session_id)
        _create_watchdog_schedule(
            scheduler_client=scheduler_client,
            schedule_name=schedule_name,
            deadline_dt=deadline_dt,
            lambda_arn=watchdog_lambda_arn,
            scheduler_role_arn=scheduler_role_arn,
            payload={
                "application_id": app_id,
                "job_name": job_name,
                "session_id": session_id,
                "client_token": token,
                "region": region,
            },
        )
        session_doc["schedule_name"] = schedule_name
        _write_session_atomic(sess_file, session_doc)

    job_run_id = ledger.submit_reserved(token, emr_client)
    session_doc["job_run_id"] = job_run_id
    session_doc["status"] = "ACTIVE"
    _write_session_atomic(sess_file, session_doc)
    return session_doc


def get_streaming_session_status(
    *,
    session_id: str,
    region: str = "ap-southeast-2",
    profile: str = "",
    ledger_path: str | Path | None = None,
    sessions_dir: Path = DEFAULT_SESSIONS_DIR,
    emr_client=None,
    clock: Callable[[], datetime] = _utc_now,
) -> dict[str, Any]:
    """Return remote EMR state, remaining deadline, and ledger reservation for a session."""
    sess_file = _session_path(sessions_dir, session_id)
    doc = _read_session(sess_file)
    if doc is None:
        raise FileNotFoundError(f"Unknown session '{session_id}' (missing {sess_file})")

    if emr_client is None:
        _, emr_client, _ = _default_clients(region=doc.get("region", region), profile=profile or None)

    app_id = doc["app_id"]
    job_run_id = doc.get("job_run_id")
    if not job_run_id:
        matches = find_matching_job_runs(
            emr_client,
            app_id=app_id,
            job_name=doc.get("job_name"),
            client_token=doc.get("client_token"),
            session_id=session_id,
        )
        if matches:
            job_run_id = str(matches[0]["id"])
            doc["job_run_id"] = job_run_id
            _write_session_atomic(sess_file, doc)

    remote_state = "UNKNOWN"
    state_details = ""
    if job_run_id:
        resp = emr_client.get_job_run(applicationId=app_id, jobRunId=job_run_id)
        jr = resp.get("jobRun", {})
        remote_state = str(jr.get("state", "UNKNOWN")).upper()
        state_details = str(jr.get("stateDetails", ""))

    now = clock().astimezone(timezone.utc)
    deadline_dt = _parse_utc(doc.get("deadline_at"))
    remaining_sec = int((deadline_dt - now).total_seconds()) if deadline_dt else None
    ledger = BudgetLedger(ledger_path)
    budget_summary = ledger.get_scope_summary(f"session:{session_id}")

    return {
        "session_id": session_id,
        "app_id": app_id,
        "job_run_id": job_run_id,
        "session_status": doc.get("status"),
        "remote_state": remote_state,
        "state_details": state_details,
        "deadline_at": doc.get("deadline_at"),
        "remaining_deadline_seconds": remaining_sec,
        "schedule_name": doc.get("schedule_name") or None,
        "budget": budget_summary,
    }


def stop_streaming_session(
    *,
    session_id: str,
    region: str = "ap-southeast-2",
    profile: str = "",
    wait_seconds: int = 120,
    poll_interval_seconds: float = 5.0,
    stop_app: bool = False,
    ledger_path: str | Path | None = None,
    sessions_dir: Path = DEFAULT_SESSIONS_DIR,
    emr_client=None,
    scheduler_client=None,
    clock: Callable[[], datetime] = _utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Idempotently cancel an EMR streaming session, wait for terminal state, and reconcile spend."""
    sess_file = _session_path(sessions_dir, session_id)
    doc = _read_session(sess_file)
    if doc is None:
        raise FileNotFoundError(f"Unknown session '{session_id}' (missing {sess_file})")

    if emr_client is None:
        _, d_emr, d_sched = _default_clients(region=doc.get("region", region), profile=profile or None)
        emr_client = d_emr
        scheduler_client = scheduler_client or d_sched

    app_id = doc["app_id"]
    ledger = BudgetLedger(ledger_path)
    now = clock().astimezone(timezone.utc)
    errors: list[str] = []

    job_run_id = doc.get("job_run_id")
    if not job_run_id:
        try:
            matches = find_matching_job_runs(
                emr_client,
                app_id=app_id,
                job_name=doc.get("job_name"),
                client_token=doc.get("client_token"),
                session_id=session_id,
            )
            if matches:
                job_run_id = str(matches[0]["id"])
                doc["job_run_id"] = job_run_id
                _write_session_atomic(sess_file, doc)
        except Exception as exc:
            errors.append(f"discover_error:{exc}")

    remote_state = "UNKNOWN"
    job_run: dict[str, Any] = {}
    if job_run_id:
        try:
            jr_resp = emr_client.get_job_run(applicationId=app_id, jobRunId=job_run_id)
            job_run = jr_resp.get("jobRun", {})
            remote_state = str(job_run.get("state", "UNKNOWN")).upper()
        except Exception as exc:
            errors.append(f"get_job_run_error:{exc}")

        if remote_state in ACTIVE_JOB_STATES or remote_state == "UNKNOWN":
            try:
                emr_client.cancel_job_run(applicationId=app_id, jobRunId=job_run_id)
                doc["status"] = "CANCELLING"
                _write_session_atomic(sess_file, doc)
            except Exception as exc:
                errors.append(f"cancel_error:{exc}")

        deadline_wait = clock().astimezone(timezone.utc) + timedelta(seconds=max(0, int(wait_seconds)))
        while remote_state not in TERMINAL_JOB_STATES:
            try:
                jr_resp = emr_client.get_job_run(applicationId=app_id, jobRunId=job_run_id)
                job_run = jr_resp.get("jobRun", {})
                remote_state = str(job_run.get("state", "UNKNOWN")).upper()
                if remote_state in TERMINAL_JOB_STATES:
                    break
            except Exception as exc:
                errors.append(f"poll_error:{exc}")
                break
            if clock().astimezone(timezone.utc) >= deadline_wait:
                errors.append(f"wait_timeout:state={remote_state}")
                break
            sleep_fn(poll_interval_seconds)

        if remote_state in TERMINAL_JOB_STATES:
            total_util = job_run.get("totalResourceUtilization")
            billed_util = job_run.get("billedResourceUtilization")
            for sc in doc.get("scopes") or [f"session:{session_id}"]:
                ledger.record_completion(
                    scope=sc,
                    job_run_id=job_run_id,
                    state=remote_state,
                    elapsed_sec=0,
                    total_util=total_util,
                    billed_util=billed_util,
                    hard_cap_usd=float(doc.get("cap_usd") or 0.0),
                )
    else:
        # Never got a job_run_id; reconcile via ledger without ever re-submitting.
        for sc in doc.get("scopes") or [f"session:{session_id}"]:
            rec = ledger.reconcile_active_jobs(
                scope=sc,
                emr_client=emr_client,
                app_id_override=app_id,
                cancel_on_abort=True,
                now_utc=now,
            )
            if rec.get("active"):
                errors.append(f"active_after_reconcile:{rec['active']}")

    if scheduler_client is not None and doc.get("schedule_name"):
        try:
            _delete_watchdog_schedule(scheduler_client, doc["schedule_name"])
        except Exception as exc:
            errors.append(f"watchdog_delete_error:{exc}")

    if stop_app and not errors and hasattr(emr_client, "stop_application"):
        try:
            emr_client.stop_application(applicationId=app_id)
        except Exception as exc:
            errors.append(f"stop_application_error:{exc}")

    final_ok = (len(errors) == 0) and (
        remote_state in TERMINAL_JOB_STATES or (job_run_id is None and not errors)
    )
    doc["status"] = "STOPPED" if final_ok else "STOP_FAILED"
    doc["remote_state"] = remote_state
    doc["stopped_at"] = _format_utc(clock().astimezone(timezone.utc))
    if errors:
        doc["stop_errors"] = errors
    _write_session_atomic(sess_file, doc)

    summary = ledger.get_scope_summary(f"session:{session_id}")
    result = {
        "session_id": session_id,
        "status": doc["status"],
        "remote_state": remote_state,
        "job_run_id": job_run_id,
        "errors": errors,
        "budget": summary,
    }
    if not final_ok:
        raise SessionControlError(f"Failed stopping streaming session '{session_id}': {errors}")
    return result


def reconcile_sessions(
    *,
    region: str = "ap-southeast-2",
    profile: str = "",
    cancel_expired: bool = True,
    ledger_path: str | Path | None = None,
    sessions_dir: Path = DEFAULT_SESSIONS_DIR,
    emr_client=None,
    scheduler_client=None,
    clock: Callable[[], datetime] = _utc_now,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Reconcile all persisted sessions on coordinator restart or local watchdog tick."""
    if not sessions_dir.exists():
        return []
    now = clock().astimezone(timezone.utc)
    results: list[dict[str, Any]] = []
    for path in sorted(sessions_dir.glob("*.json")):
        doc = _read_session(path)
        if not doc or doc.get("status") not in ACTIVE_SESSION_STATUSES:
            continue
        deadline_dt = _parse_utc(doc.get("deadline_at"))
        if cancel_expired and deadline_dt is not None and now >= deadline_dt:
            try:
                res = stop_streaming_session(
                    session_id=doc["session_id"],
                    region=region,
                    profile=profile,
                    ledger_path=ledger_path,
                    sessions_dir=sessions_dir,
                    emr_client=emr_client,
                    scheduler_client=scheduler_client,
                    clock=clock,
                    sleep_fn=sleep_fn,
                )
                results.append(res)
            except SessionControlError as exc:
                results.append({"session_id": doc["session_id"], "status": "STOP_FAILED", "error": str(exc)})
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger-path", default=os.getenv("BUDGET_LEDGER_PATH", "results/budget_ledger.json"))
    parser.add_argument("--sessions-dir", type=Path, default=DEFAULT_SESSIONS_DIR)
    sub = parser.add_subparsers(dest="command", required=True)

    p_start = sub.add_parser("start", help="Submit a deadline-bounded STREAMING EMR job")
    p_start.add_argument("--session-id", required=True)
    p_start.add_argument("--checkpoint-name", required=True)
    p_start.add_argument("--topic", required=True)
    p_start.add_argument("--bootstrap-servers", required=True)
    p_start.add_argument("--deadline-minutes", type=int, required=True)
    p_start.add_argument("--max-compute-usd", type=float, required=True)
    p_start.add_argument("--bucket", required=True)
    p_start.add_argument("--app-id", required=True)
    p_start.add_argument("--execution-role-arn", required=True)
    p_start.add_argument("--region", default="ap-southeast-2")
    p_start.add_argument("--profile", default="")
    p_start.add_argument("--catalog-type", choices=["glue", "hadoop"], default="glue")
    p_start.add_argument("--warehouse-prefix", default="iceberg-warehouse-glue")
    p_start.add_argument("--jars-s3-prefix", default="")
    p_start.add_argument("--executors", type=int, default=2)
    p_start.add_argument("--shuffle-partitions", type=int, default=16)
    p_start.add_argument("--trigger-seconds", type=int, default=10)
    p_start.add_argument("--watermark-hours", type=int, default=2)
    p_start.add_argument("--overall-budget-scope", default="")
    p_start.add_argument("--overall-budget-usd", type=float, default=None)
    p_start.add_argument("--watchdog-lambda-arn", default="")
    p_start.add_argument("--scheduler-role-arn", default="")
    p_start.add_argument("--owner", default="wiki-obs")
    p_start.add_argument("--dry-run", action="store_true")

    p_status = sub.add_parser("status", help="Inspect streaming session state, deadline, and budget")
    p_status.add_argument("--session-id", required=True)
    p_status.add_argument("--region", default="ap-southeast-2")
    p_status.add_argument("--profile", default="")

    p_stop = sub.add_parser("stop", help="Idempotently cancel streaming session and reconcile usage")
    p_stop.add_argument("--session-id", required=True)
    p_stop.add_argument("--region", default="ap-southeast-2")
    p_stop.add_argument("--profile", default="")
    p_stop.add_argument("--wait-seconds", type=int, default=120)
    p_stop.add_argument("--stop-app", action="store_true")

    p_rec = sub.add_parser("reconcile", help="Reconcile expired or pending streaming sessions")
    p_rec.add_argument("--region", default="ap-southeast-2")
    p_rec.add_argument("--profile", default="")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "start":
        res = start_streaming_session(
            session_id=args.session_id,
            checkpoint_name=args.checkpoint_name,
            topic=args.topic,
            bootstrap_servers=args.bootstrap_servers,
            deadline_minutes=args.deadline_minutes,
            max_compute_usd=args.max_compute_usd,
            bucket=args.bucket,
            app_id=args.app_id,
            execution_role_arn=args.execution_role_arn,
            region=args.region,
            profile=args.profile,
            catalog_type=args.catalog_type,
            warehouse_prefix=args.warehouse_prefix,
            jars_s3_prefix=args.jars_s3_prefix,
            executors=args.executors,
            shuffle_partitions=args.shuffle_partitions,
            trigger_seconds=args.trigger_seconds,
            watermark_hours=args.watermark_hours,
            overall_budget_scope=args.overall_budget_scope,
            overall_budget_usd=args.overall_budget_usd,
            watchdog_lambda_arn=args.watchdog_lambda_arn,
            scheduler_role_arn=args.scheduler_role_arn,
            owner=args.owner,
            dry_run=args.dry_run,
            ledger_path=args.ledger_path,
            sessions_dir=args.sessions_dir,
        )
        print(json.dumps(res, indent=2, sort_keys=True))
        return 0

    if args.command == "status":
        res = get_streaming_session_status(
            session_id=args.session_id,
            region=args.region,
            profile=args.profile,
            ledger_path=args.ledger_path,
            sessions_dir=args.sessions_dir,
        )
        print(json.dumps(res, indent=2, sort_keys=True))
        return 0

    if args.command == "stop":
        res = stop_streaming_session(
            session_id=args.session_id,
            region=args.region,
            profile=args.profile,
            wait_seconds=args.wait_seconds,
            stop_app=args.stop_app,
            ledger_path=args.ledger_path,
            sessions_dir=args.sessions_dir,
        )
        print(json.dumps(res, indent=2, sort_keys=True))
        return 0

    if args.command == "reconcile":
        res = reconcile_sessions(
            region=args.region,
            profile=args.profile,
            ledger_path=args.ledger_path,
            sessions_dir=args.sessions_dir,
        )
        print(json.dumps(res, indent=2, sort_keys=True))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
