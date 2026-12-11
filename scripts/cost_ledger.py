#!/usr/bin/env python3
"""Persistent, file-locked budget and cost ledger for EMR Serverless runs (C1-C4).

Tracks pre-credit estimated cost (`totalResourceUtilization`), AWS billed
resource utilization (`billedResourceUtilization`), conservative hard-cap
reservations for in-flight or unknown-utilization jobs, and unit economics
(`published_days`, `usd_per_published_day`, `rows_written`).
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import math
import uuid
import os
from pathlib import Path
import sys
from typing import Any, Iterator

# Official AWS ap-southeast-2 (Sydney) EMR Serverless ARM64 (Graviton) pricing
ARM_VCPU_USD = 0.050505
ARM_MEM_USD = 0.005538
STORAGE_USD = 0.000133

ACTIVE_JOB_STATES = {"SUBMITTED", "PENDING", "SCHEDULED", "RUNNING", "CANCELLING"}
TERMINAL_JOB_STATES = {"SUCCESS", "FAILED", "CANCELLED"}
DEFAULT_LEDGER_PATH = "results/budget_ledger.json"


class BudgetExceededError(RuntimeError):
    """Raised when reserving a job hard cap would exceed MAX_COMPUTE_USD."""


class ActiveRemoteJobsError(RuntimeError):
    """Raised when active/orphan remote EMR jobs are still running."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_utc_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def find_matching_job_runs(
    emr_client,
    app_id: str,
    job_name: str | None = None,
    client_token: str | None = None,
    session_id: str | None = None,
    states: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Discover active/pending EMR Serverless job runs matching name or tags without submitting."""
    if not app_id or not hasattr(emr_client, "list_job_runs"):
        return []
    target_states = states or ["SUBMITTED", "PENDING", "SCHEDULED", "RUNNING", "CANCELLING"]
    matches: list[dict[str, Any]] = []
    next_token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"applicationId": app_id, "states": target_states}
        if next_token:
            kwargs["nextToken"] = next_token
        resp = emr_client.list_job_runs(**kwargs)
        for summary in resp.get("jobRuns", []):
            tags = summary.get("tags") or {}
            if (
                (job_name and summary.get("name") == job_name)
                or (client_token and tags.get("client_token") == client_token)
                or (session_id and tags.get("session_id") == session_id)
            ):
                matches.append(summary)
        next_token = resp.get("nextToken")
        if not next_token:
            break
    return matches


def _parse_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or stripped.lower() in {"none", "null", "unknown", "nan"}:
            return None
        try:
            return float(stripped)
        except ValueError:
            return None
    return None


def parse_utilization(util: dict[str, Any] | None) -> tuple[float, float, float] | None:
    """Parse EMR Serverless resource utilization dict into (vcpu_hr, mem_gb_hr, stor_gb_hr).

    Returns None when the utilization block is missing, empty, or lacks numeric values
    so callers never silently coerce missing telemetry into $0.00.
    """
    if not isinstance(util, dict) or not util:
        return None
    raw_v = util.get("vCPUHour")
    raw_m = util.get("memoryGBHour")
    raw_s = util.get("storageGBHour")
    v = _parse_float(raw_v)
    m = _parse_float(raw_m)
    s = _parse_float(raw_s)
    if v is None and m is None and s is None:
        return None
    if v is None or m is None:
        # Incomplete core compute telemetry -> treat as unknown rather than understating cost
        return None
    return (v, m, s if s is not None else 0.0)


def compute_usd_from_util(
    util_tuple: tuple[float, float, float] | None,
    vcpu_rate: float = ARM_VCPU_USD,
    mem_rate: float = ARM_MEM_USD,
    storage_rate: float = STORAGE_USD,
) -> float | str:
    """Compute pre-credit USD from utilization tuple or return 'unknown'."""
    if util_tuple is None:
        return "unknown"
    vcpu_hr, mem_gb_hr, stor_gb_hr = util_tuple
    usd = vcpu_hr * vcpu_rate + mem_gb_hr * mem_rate + stor_gb_hr * storage_rate
    return round(usd, 4)


def compute_job_cost_record(
    total_util: dict[str, Any] | None,
    billed_util: dict[str, Any] | None,
    hard_cap_usd: float,
    published_days: int | None = None,
    rows_written: int | None = None,
) -> dict[str, Any]:
    """Build honest cost & unit-economics fields from EMR Serverless utilization payloads."""
    parsed_total = parse_utilization(total_util)
    parsed_billed = parse_utilization(billed_util)

    estimated_usd = compute_usd_from_util(parsed_total)
    billed_usd = compute_usd_from_util(parsed_billed)

    if parsed_total is None:
        usage_status = "unknown"
        pre_credit_estimated_usd: float | str = "unknown"
        reserved_or_spent_usd = round(float(hard_cap_usd), 4)
        util_vcpu_hr: float | str = "unknown"
        util_mem_gb_hr: float | str = "unknown"
        util_stor_gb_hr: float | str = "unknown"
    else:
        usage_status = "known"
        pre_credit_estimated_usd = estimated_usd
        reserved_or_spent_usd = float(estimated_usd)
        util_vcpu_hr = round(parsed_total[0], 4)
        util_mem_gb_hr = round(parsed_total[1], 4)
        util_stor_gb_hr = round(parsed_total[2], 4)

    if parsed_billed is None:
        billed_vcpu_hr: float | str = "unknown"
        billed_mem_gb_hr: float | str = "unknown"
        billed_stor_gb_hr: float | str = "unknown"
    else:
        billed_vcpu_hr = round(parsed_billed[0], 4)
        billed_mem_gb_hr = round(parsed_billed[1], 4)
        billed_stor_gb_hr = round(parsed_billed[2], 4)

    usd_per_published_day: float | str = "unknown"
    if (
        usage_status == "known"
        and isinstance(estimated_usd, (int, float))
        and published_days is not None
        and published_days > 0
    ):
        usd_per_published_day = round(float(estimated_usd) / float(published_days), 4)

    return {
        "usage_status": usage_status,
        "util_vcpu_hr": util_vcpu_hr,
        "util_mem_gb_hr": util_mem_gb_hr,
        "util_stor_gb_hr": util_stor_gb_hr,
        "billed_vcpu_hr": billed_vcpu_hr,
        "billed_mem_gb_hr": billed_mem_gb_hr,
        "billed_stor_gb_hr": billed_stor_gb_hr,
        "estimated_usd": estimated_usd,
        "pre_credit_estimated_usd": pre_credit_estimated_usd,
        "billed_usd": billed_usd,
        "actual_aws_invoice": None,
        "reserved_or_spent_usd": round(reserved_or_spent_usd, 4),
        "published_days": published_days,
        "usd_per_published_day": usd_per_published_day,
        "rows_written": rows_written,
    }


def _empty_ledger() -> dict[str, Any]:
    return {
        "schema_version": 1,
        "updated_at": _utc_now_iso(),
        "scopes": {},
    }


def _default_emr_client(region: str, profile: str | None = None):
    import boto3

    kwargs: dict[str, Any] = {"region_name": region}
    if profile:
        kwargs["profile_name"] = profile
    session = boto3.Session(**kwargs)
    return session.client("emr-serverless", region_name=region)


class BudgetLedger:
    """File-locked JSON budget ledger supporting multi-process safety and orphan reconciliation."""

    def __init__(self, path: str | Path | None = None) -> None:
        resolved = path or os.getenv("BUDGET_LEDGER_PATH") or DEFAULT_LEDGER_PATH
        self.path = Path(resolved)
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")

    @contextmanager
    def _locked(self, shared: bool = False) -> Iterator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        with open(self.lock_path, "a+", encoding="utf-8") as lock_fh:
            fcntl.flock(lock_fh.fileno(), mode)
            try:
                yield
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def _read_unlocked(self) -> dict[str, Any]:
        if not self.path.exists():
            return _empty_ledger()
        raw = self.path.read_text(encoding="utf-8").strip()
        if not raw:
            return _empty_ledger()
        data = json.loads(raw)
        if "scopes" not in data or not isinstance(data["scopes"], dict):
            data["scopes"] = {}
        return data

    def _write_unlocked(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data["updated_at"] = _utc_now_iso()
        tmp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        tmp_path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp_path, self.path)

    def read(self) -> dict[str, Any]:
        """Read current ledger snapshot under a shared file lock."""
        if not self.path.exists():
            return _empty_ledger()
        with self._locked(shared=True):
            return self._read_unlocked()

    @staticmethod
    def _job_budget_charge(job: dict[str, Any]) -> float:
        state = str(job.get("state", "SUBMITTED")).upper()
        cap = float(job.get("reserved_cap_usd", job.get("hard_cap_usd", 0.0)) or 0.0)
        if state in ACTIVE_JOB_STATES:
            return cap
        if job.get("usage_status") == "known" and isinstance(job.get("estimated_usd"), (int, float)):
            return float(job["estimated_usd"])
        # Unknown utilization or missing telemetry conservatively retains hard_cap_usd
        return float(job.get("reserved_or_spent_usd", cap))

    @classmethod
    def scope_committed_usd_from_data(cls, data: dict[str, Any], scope: str) -> float:
        scope_obj = data.get("scopes", {}).get(scope, {})
        jobs = scope_obj.get("jobs", {})
        return round(sum(cls._job_budget_charge(j) for j in jobs.values()), 4)

    def check_budget(
        self,
        scopes: list[str] | str,
        hard_cap_usd: float,
        max_compute_usd: float,
        planned_usd: float = 0.0,
        job_name: str = "job",
    ) -> dict[str, Any]:
        """Verify that adding hard_cap_usd (+ planned_usd) stays within max_compute_usd.

        Strictly read-only so DRY_RUN=true never mutates the ledger file.
        """
        scope_list = [scopes] if isinstance(scopes, str) else list(scopes)
        data = self.read()
        scope_totals: dict[str, float] = {}
        for scope in scope_list:
            committed = self.scope_committed_usd_from_data(data, scope)
            projected = round(committed + float(planned_usd) + float(hard_cap_usd), 4)
            scope_totals[scope] = committed
            if projected > float(max_compute_usd) + 1e-6:
                raise BudgetExceededError(
                    f"BUDGET GUARD BLOCKED {job_name} in scope '{scope}': "
                    f"committed=${committed:.4f} + planned=${planned_usd:.4f} + "
                    f"cap=${hard_cap_usd:.4f} = ${projected:.4f} > MAX_COMPUTE_USD=${max_compute_usd:.2f}"
                )
        return {
            "allowed": True,
            "scope_committed_usd": scope_totals,
            "hard_cap_usd": round(float(hard_cap_usd), 4),
            "max_compute_usd": round(float(max_compute_usd), 4),
        }

    def reserve_submission(
        self,
        scopes: list[str],
        request: dict[str, Any],
        hard_cap_usd: float,
        max_compute_usd: float,
        deadline_at: str | None = None,
        mode: str = "BATCH",
        session_id: str | None = None,
    ) -> str:
        """Reserve all scopes before any network call; retain the request across crashes."""
        if not scopes or not all(math.isfinite(v) and v > 0 for v in (hard_cap_usd, max_compute_usd)):
            raise ValueError("Scopes and finite positive budget/cap are required")
        token = uuid.uuid4().hex
        request = {**request, "clientToken": token}
        with self._locked():
            data = self._read_unlocked()
            for scope in set(scopes):
                if self.scope_committed_usd_from_data(data, scope) + hard_cap_usd > max_compute_usd:
                    raise BudgetExceededError(f"Budget exhausted in {scope}; no job submitted")
            for scope in set(scopes):
                jobs = data["scopes"].setdefault(scope, {"jobs": {}})["jobs"]
                entry: dict[str, Any] = {
                    "job_run_id": token,
                    "client_token": token,
                    "job_name": request["name"],
                    "app_id": request["applicationId"],
                    "mode": mode,
                    "state": "SUBMITTED",
                    "hard_cap_usd": hard_cap_usd,
                    "reserved_cap_usd": hard_cap_usd,
                    "reserved_or_spent_usd": hard_cap_usd,
                    "usage_status": "unknown",
                    "submission_request": request,
                    "submitted_at": _utc_now_iso(),
                }
                if deadline_at:
                    entry["deadline_at"] = deadline_at
                if session_id:
                    entry["session_id"] = session_id
                jobs[token] = entry
            self._write_unlocked(data)
        return token

    def submit_reserved(self, token: str, emr_client) -> str:
        data = self.read()
        entries = [obj["jobs"][token] for obj in data["scopes"].values() if token in obj["jobs"]]
        if not entries:
            raise ValueError(f"Unknown submission reservation {token}")
        request = entries[0]["submission_request"]
        # A lost response is retried with exactly the same EMR idempotency token.
        job_id = emr_client.start_job_run(**request)["jobRunId"]
        with self._locked():
            data = self._read_unlocked()
            for obj in data["scopes"].values():
                entry = obj["jobs"].pop(token, None)
                if entry is not None:
                    entry.pop("submission_request", None)
                    entry["job_run_id"] = job_id
                    obj["jobs"][job_id] = entry
            self._write_unlocked(data)
        return job_id

    def record_submitted(
        self,
        scope: str,
        job_run_id: str,
        job_name: str,
        app_id: str,
        hard_cap_usd: float,
        executors: int = 0,
        total_vcpus: int = 0,
        timeout_min: int = 0,
        max_compute_usd: float | None = None,
    ) -> dict[str, Any]:
        """Atomically persist a SUBMITTED job reservation immediately after start-job-run."""
        with self._locked(shared=False):
            data = self._read_unlocked()
            if max_compute_usd is not None:
                committed = self.scope_committed_usd_from_data(data, scope)
                existing_job = data.get("scopes", {}).get(scope, {}).get("jobs", {}).get(job_run_id)
                existing_charge = self._job_budget_charge(existing_job) if existing_job else 0.0
                projected = committed - existing_charge + float(hard_cap_usd)
                if projected > float(max_compute_usd) + 1e-6:
                    raise BudgetExceededError(
                        f"BUDGET GUARD BLOCKED {job_name} in scope '{scope}': "
                        f"committed=${committed:.4f} + cap=${hard_cap_usd:.4f} > "
                        f"MAX_COMPUTE_USD=${max_compute_usd:.2f}"
                    )

            scope_obj = data["scopes"].setdefault(scope, {"jobs": {}})
            now_iso = _utc_now_iso()
            entry = {
                "job_run_id": job_run_id,
                "job_name": job_name,
                "app_id": app_id,
                "executors": int(executors),
                "total_vcpus": int(total_vcpus),
                "timeout_min": int(timeout_min),
                "hard_cap_usd": round(float(hard_cap_usd), 4),
                "reserved_cap_usd": round(float(hard_cap_usd), 4),
                "reserved_or_spent_usd": round(float(hard_cap_usd), 4),
                "elapsed_sec": 0,
                "util_vcpu_hr": "unknown",
                "util_mem_gb_hr": "unknown",
                "util_stor_gb_hr": "unknown",
                "billed_vcpu_hr": "unknown",
                "billed_mem_gb_hr": "unknown",
                "billed_stor_gb_hr": "unknown",
                "estimated_usd": "unknown",
                "pre_credit_estimated_usd": "unknown",
                "billed_usd": "unknown",
                "actual_aws_invoice": None,
                "usage_status": "unknown",
                "published_days": None,
                "usd_per_published_day": "unknown",
                "rows_written": None,
                "state": "SUBMITTED",
                "submitted_at": now_iso,
                "updated_at": now_iso,
            }
            scope_obj["jobs"][job_run_id] = entry
            self._write_unlocked(data)
            return entry

    def record_completion(
        self,
        scope: str,
        job_run_id: str,
        state: str,
        elapsed_sec: int | float = 0,
        total_util: dict[str, Any] | None = None,
        billed_util: dict[str, Any] | None = None,
        hard_cap_usd: float | None = None,
        published_days: int | None = None,
        rows_written: int | None = None,
    ) -> dict[str, Any]:
        """Update an existing (or newly seen) job entry with final utilization and cost."""
        with self._locked(shared=False):
            data = self._read_unlocked()
            scope_obj = data["scopes"].setdefault(scope, {"jobs": {}})
            existing = scope_obj["jobs"].get(job_run_id, {})
            cap = (
                float(hard_cap_usd)
                if hard_cap_usd is not None
                else float(existing.get("hard_cap_usd", existing.get("reserved_cap_usd", 0.0)))
            )
            cost_fields = compute_job_cost_record(
                total_util=total_util,
                billed_util=billed_util,
                hard_cap_usd=cap,
                published_days=published_days if published_days is not None else existing.get("published_days"),
                rows_written=rows_written if rows_written is not None else existing.get("rows_written"),
            )
            updated = {
                **existing,
                **cost_fields,
                "job_run_id": job_run_id,
                "hard_cap_usd": round(cap, 4),
                "reserved_cap_usd": round(cap, 4),
                "elapsed_sec": int(elapsed_sec),
                "state": str(state).upper(),
                "updated_at": _utc_now_iso(),
            }
            scope_obj["jobs"][job_run_id] = updated
            self._write_unlocked(data)
            return updated

    def reconcile_active_jobs(
        self,
        scope: str | None = None,
        emr_client=None,
        region: str = "ap-southeast-2",
        profile: str | None = None,
        app_id_override: str | None = None,
        cancel_on_abort: bool = False,
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Inspect persisted SUBMITTED/RUNNING jobs via EMR get-job-run and reconcile state.

        Never re-submits a pending request after its deadline or during abort cleanup; instead
        discovers any matching active job runs via `list_job_runs` and cancels them.
        """
        now = now_utc or datetime.now(timezone.utc)
        client = emr_client
        pending = self.read()
        pending_scopes = [scope] if scope else list(pending.get("scopes", {}))
        pending_entries: dict[str, dict[str, Any]] = {}
        for sc in pending_scopes:
            for key, job in pending.get("scopes", {}).get(sc, {}).get("jobs", {}).items():
                if "submission_request" in job and key not in pending_entries:
                    pending_entries[key] = job

        if pending_entries:
            client = client or _default_emr_client(region=region, profile=profile)

        discovery_errors: list[dict[str, Any]] = []
        for token, job in pending_entries.items():
            deadline_dt = _parse_utc_iso(job.get("deadline_at"))
            past_deadline = deadline_dt is not None and now >= deadline_dt
            if cancel_on_abort or past_deadline:
                a_id = app_id_override or job.get("app_id") or ""
                try:
                    matched = find_matching_job_runs(
                        client,
                        app_id=a_id,
                        job_name=job.get("job_name"),
                        client_token=job.get("client_token") or token,
                        session_id=job.get("session_id"),
                    )
                except Exception as exc:
                    discovery_errors.append(
                        {"job_run_id": token, "app_id": a_id, "state": "UNKNOWN", "discover_error": str(exc)}
                    )
                    continue
                if matched:
                    # Promote the discovered remote job_run_id into the ledger so normal cancel/poll handles it.
                    discovered_id = str(matched[0]["id"])
                    with self._locked(shared=False):
                        data = self._read_unlocked()
                        for obj in data["scopes"].values():
                            entry = obj["jobs"].pop(token, None)
                            if entry is not None:
                                entry.pop("submission_request", None)
                                entry["job_run_id"] = discovered_id
                                obj["jobs"][discovered_id] = entry
                        self._write_unlocked(data)
                else:
                    # Confirmed via list_job_runs that no active remote job was started.
                    with self._locked(shared=False):
                        data = self._read_unlocked()
                        for obj in data["scopes"].values():
                            entry = obj["jobs"].get(token)
                            if entry is not None:
                                entry.pop("submission_request", None)
                                entry["state"] = "CANCELLED"
                                entry["usage_status"] = "known"
                                entry["estimated_usd"] = 0.0
                                entry["pre_credit_estimated_usd"] = 0.0
                                entry["billed_usd"] = 0.0
                                entry["reserved_or_spent_usd"] = 0.0
                                entry["updated_at"] = _utc_now_iso()
                        self._write_unlocked(data)
            else:
                self.submit_reserved(token, client)

        with self._locked(shared=False):
            data = self._read_unlocked()
            target_scopes = [scope] if scope else list(data.get("scopes", {}).keys())
            candidates: list[tuple[str, dict[str, Any]]] = []
            for sc in target_scopes:
                jobs = data.get("scopes", {}).get(sc, {}).get("jobs", {})
                for job in jobs.values():
                    if "submission_request" in job:
                        continue
                    if str(job.get("state", "")).upper() in ACTIVE_JOB_STATES:
                        candidates.append((sc, dict(job)))

        if not candidates:
            return {
                "checked": len(discovery_errors),
                "reconciled": [],
                "active": discovery_errors,
                "cancelled": [],
            }

        client = client or _default_emr_client(region=region, profile=profile)
        reconciled: list[dict[str, Any]] = []
        active: list[dict[str, Any]] = list(discovery_errors)
        cancelled: list[dict[str, Any]] = []

        for sc, job in candidates:
            j_id = job["job_run_id"]
            a_id = app_id_override or job.get("app_id") or ""
            if not a_id:
                active.append({"scope": sc, "job_run_id": j_id, "state": job.get("state"), "reason": "missing_app_id"})
                continue

            resp = client.get_job_run(applicationId=a_id, jobRunId=j_id)
            job_run = resp.get("jobRun", {}) if isinstance(resp, dict) else {}
            remote_state = str(job_run.get("state", job.get("state", "SUBMITTED"))).upper()
            deadline_dt = _parse_utc_iso(job.get("deadline_at"))
            should_cancel = cancel_on_abort or (deadline_dt is not None and now >= deadline_dt)

            if remote_state in ACTIVE_JOB_STATES and should_cancel:
                try:
                    client.cancel_job_run(applicationId=a_id, jobRunId=j_id)
                    cancelled.append({"scope": sc, "job_run_id": j_id, "app_id": a_id})
                    resp_after = client.get_job_run(applicationId=a_id, jobRunId=j_id)
                    job_run = resp_after.get("jobRun", {}) if isinstance(resp_after, dict) else job_run
                    remote_state = str(job_run.get("state", "CANCELLING")).upper()
                except Exception as exc:
                    active.append({
                        "scope": sc,
                        "job_run_id": j_id,
                        "app_id": a_id,
                        "state": remote_state,
                        "cancel_error": str(exc),
                    })
                    continue

            if remote_state in TERMINAL_JOB_STATES:
                total_util = job_run.get("totalResourceUtilization")
                billed_util = job_run.get("billedResourceUtilization")
                elapsed = int(job.get("elapsed_sec") or 0)
                created_at = job_run.get("createdAt")
                updated_at = job_run.get("updatedAt")
                if isinstance(created_at, datetime) and isinstance(updated_at, datetime):
                    elapsed = max(0, int((updated_at - created_at).total_seconds()))
                updated_entry = self.record_completion(
                    scope=sc,
                    job_run_id=j_id,
                    state=remote_state,
                    elapsed_sec=elapsed,
                    total_util=total_util,
                    billed_util=billed_util,
                    hard_cap_usd=float(job.get("hard_cap_usd", 0.0)),
                )
                reconciled.append({"scope": sc, **updated_entry})
            else:
                # Update state (e.g. SUBMITTED -> RUNNING or CANCELLING) in ledger while preserving cap
                with self._locked(shared=False):
                    data = self._read_unlocked()
                    target = data.get("scopes", {}).get(sc, {}).get("jobs", {}).get(j_id)
                    if target is not None:
                        target["state"] = remote_state
                        target["updated_at"] = _utc_now_iso()
                        self._write_unlocked(data)
                active.append({"scope": sc, "job_run_id": j_id, "app_id": a_id, "state": remote_state})

        return {
            "checked": len(candidates),
            "reconciled": reconciled,
            "active": active,
            "cancelled": cancelled,
        }

    def get_scope_summary(self, scope: str) -> dict[str, Any]:
        """Aggregate estimated, billed, reserved, and unit-economics metrics for a scope."""
        data = self.read()
        jobs = list(data.get("scopes", {}).get(scope, {}).get("jobs", {}).values())
        active_jobs = [j["job_run_id"] for j in jobs if str(j.get("state", "")).upper() in ACTIVE_JOB_STATES]
        unknown_jobs = [j["job_run_id"] for j in jobs if j.get("usage_status") != "known"]

        known_estimated = [
            float(j["estimated_usd"])
            for j in jobs
            if j.get("usage_status") == "known" and isinstance(j.get("estimated_usd"), (int, float))
        ]
        known_billed = [
            float(j["billed_usd"])
            for j in jobs
            if isinstance(j.get("billed_usd"), (int, float))
        ]
        total_published_days = sum(
            int(j["published_days"])
            for j in jobs
            if isinstance(j.get("published_days"), int) and j["published_days"] > 0
        )
        total_rows_written = sum(
            int(j["rows_written"])
            for j in jobs
            if isinstance(j.get("rows_written"), int) and j["rows_written"] >= 0
        )
        has_rows_written = any(j.get("rows_written") is not None for j in jobs)

        if not jobs:
            agg_estimated: float | str = 0.0
            agg_pre_credit: float | str = 0.0
            agg_billed: float | str = 0.0
            agg_usage_status = "known"
        elif unknown_jobs:
            agg_estimated = "unknown"
            agg_pre_credit = "unknown"
            agg_billed = round(sum(known_billed), 4) if len(known_billed) == len(jobs) else "unknown"
            agg_usage_status = "unknown"
        else:
            agg_estimated = round(sum(known_estimated), 4)
            agg_pre_credit = agg_estimated
            agg_billed = round(sum(known_billed), 4) if len(known_billed) == len(jobs) else "unknown"
            agg_usage_status = "known"

        if isinstance(agg_estimated, (int, float)) and total_published_days > 0:
            usd_per_day: float | str = round(agg_estimated / total_published_days, 4)
        else:
            usd_per_day = "unknown"

        return {
            "scope": scope,
            "job_count": len(jobs),
            "active_jobs": active_jobs,
            "unknown_usage_jobs": unknown_jobs,
            "usage_status": agg_usage_status,
            "estimated_usd": agg_estimated,
            "pre_credit_estimated_usd": agg_pre_credit,
            "billed_usd": agg_billed,
            "actual_aws_invoice": None,
            "reserved_or_spent_usd": self.scope_committed_usd_from_data(data, scope),
            "published_days": total_published_days,
            "usd_per_published_day": usd_per_day,
            "rows_written": total_rows_written if has_rows_written else None,
        }


def _parse_json_arg(raw: str | None) -> dict[str, Any] | None:
    if not raw or raw.strip().lower() in {"", "none", "null"}:
        return None
    val = json.loads(raw)
    return val if isinstance(val, dict) else None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Persistent EMR Serverless budget & cost ledger.")
    parser.add_argument(
        "--ledger-path",
        default=os.getenv("BUDGET_LEDGER_PATH", DEFAULT_LEDGER_PATH),
        help="Path to persistent JSON budget ledger",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_submit = sub.add_parser("submit-job", help="Reserve budget atomically then submit an idempotent EMR request")
    p_submit.add_argument("--scope", action="append", required=True)
    p_submit.add_argument("--request-json", required=True)
    p_submit.add_argument("--cap-usd", type=float, required=True)
    p_submit.add_argument("--max-compute-usd", type=float, required=True)
    p_submit.add_argument("--region", default="ap-southeast-2")
    p_submit.add_argument("--profile", default="")

    p_check = sub.add_parser("check-budget", help="Check budget cap across one or more scopes (read-only)")
    p_check.add_argument("--scope", action="append", required=True)
    p_check.add_argument("--cap-usd", type=float, required=True)
    p_check.add_argument("--max-compute-usd", type=float, required=True)
    p_check.add_argument("--planned-usd", type=float, default=0.0)
    p_check.add_argument("--job-name", default="job")
    p_check.add_argument("--dry-run", action="store_true")

    p_sub = sub.add_parser("record-submitted", help="Persist SUBMITTED job reservation immediately after start-job-run")
    p_sub.add_argument("--scope", action="append", required=True)
    p_sub.add_argument("--job-run-id", required=True)
    p_sub.add_argument("--job-name", required=True)
    p_sub.add_argument("--app-id", default="")
    p_sub.add_argument("--cap-usd", type=float, required=True)
    p_sub.add_argument("--executors", type=int, default=0)
    p_sub.add_argument("--total-vcpus", type=int, default=0)
    p_sub.add_argument("--timeout-min", type=int, default=0)
    p_sub.add_argument("--max-compute-usd", type=float, default=None)

    p_fin = sub.add_parser("record-finished", help="Update job entry with total + billed utilization")
    p_fin.add_argument("--scope", action="append", required=True)
    p_fin.add_argument("--job-run-id", required=True)
    p_fin.add_argument("--state", required=True)
    p_fin.add_argument("--elapsed-sec", type=int, default=0)
    p_fin.add_argument("--total-util-json", default="")
    p_fin.add_argument("--billed-util-json", default="")
    p_fin.add_argument("--cap-usd", type=float, default=None)
    p_fin.add_argument("--published-days", type=int, default=None)
    p_fin.add_argument("--rows-written", type=int, default=None)

    p_rec = sub.add_parser("reconcile", help="Reconcile SUBMITTED/RUNNING orphan jobs with EMR Serverless")
    p_rec.add_argument("--scope", default="")
    p_rec.add_argument("--app-id", default="")
    p_rec.add_argument("--region", default="ap-southeast-2")
    p_rec.add_argument("--profile", default="")
    p_rec.add_argument("--cancel-on-abort", action="store_true")
    p_rec.add_argument("--fail-if-active", action="store_true")

    p_sum = sub.add_parser("summary", help="Print JSON summary for a ledger scope")
    p_sum.add_argument("--scope", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    ledger = BudgetLedger(args.ledger_path)

    if args.command == "submit-job":
        token = ledger.reserve_submission(args.scope, json.loads(args.request_json),
                                          args.cap_usd, args.max_compute_usd)
        client = _default_emr_client(region=args.region, profile=args.profile)
        print(ledger.submit_reserved(token, client))
        return 0

    if args.command == "check-budget":
        try:
            res = ledger.check_budget(
                scopes=args.scope,
                hard_cap_usd=args.cap_usd,
                max_compute_usd=args.max_compute_usd,
                planned_usd=args.planned_usd,
                job_name=args.job_name,
            )
            print(json.dumps(res, sort_keys=True))
            return 0
        except BudgetExceededError as exc:
            print(str(exc), file=sys.stderr)
            return 3

    if args.command == "record-submitted":
        entries = []
        try:
            for sc in args.scope:
                entries.append(
                    ledger.record_submitted(
                        scope=sc,
                        job_run_id=args.job_run_id,
                        job_name=args.job_name,
                        app_id=args.app_id,
                        hard_cap_usd=args.cap_usd,
                        executors=args.executors,
                        total_vcpus=args.total_vcpus,
                        timeout_min=args.timeout_min,
                        max_compute_usd=args.max_compute_usd,
                    )
                )
        except BudgetExceededError as exc:
            print(str(exc), file=sys.stderr)
            return 3
        print(json.dumps(entries[-1], sort_keys=True))
        return 0

    if args.command == "record-finished":
        total_util = _parse_json_arg(args.total_util_json)
        billed_util = _parse_json_arg(args.billed_util_json)
        entries = []
        for sc in args.scope:
            entries.append(
                ledger.record_completion(
                    scope=sc,
                    job_run_id=args.job_run_id,
                    state=args.state,
                    elapsed_sec=args.elapsed_sec,
                    total_util=total_util,
                    billed_util=billed_util,
                    hard_cap_usd=args.cap_usd,
                    published_days=args.published_days,
                    rows_written=args.rows_written,
                )
            )
        print(json.dumps(entries[-1], sort_keys=True))
        return 0

    if args.command == "reconcile":
        result = ledger.reconcile_active_jobs(
            scope=args.scope or None,
            region=args.region,
            profile=args.profile or None,
            app_id_override=args.app_id or None,
            cancel_on_abort=args.cancel_on_abort,
        )
        print(json.dumps(result, sort_keys=True))
        if args.fail_if_active and result["active"]:
            return 4
        return 0

    if args.command == "summary":
        print(json.dumps(ledger.get_scope_summary(args.scope), sort_keys=True))
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
