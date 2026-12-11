#!/usr/bin/env python3
"""Distributed & local hourly production pipeline orchestrator (I1, I2, T4).

Features:
- Explicit execution backend separation (`emr_serverless` vs `local_spark`) with
  fail-fast validation on EMR Serverless (never falls back to Spark local).
- Distributed coordinator lease & monotonic fencing (`S3LeaseManager`) stored at
  `{warehouse_prefix}/locks/publisher.lock.json`.
- Persistent file-locked `RecoveryJournal` (with optional S3 mirror) tracking
  per-hour status, catch-up horizon scanning, and idempotent stage retries.
- Immutable per-run Gold manifest URI (`--manifest-uri ... --require-manifest`)
  and `--fence-token` handoff to Gold & ClickHouse loader.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import fcntl
import json
import logging
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
import threading
from typing import Any, Callable, Iterator
import uuid

try:
    from scripts.cost_ledger import BudgetLedger, ARM_VCPU_USD, ARM_MEM_USD
    from scripts.emr_artifacts import build_artifacts, artifact_root, upload_artifacts
except ModuleNotFoundError:
    from cost_ledger import BudgetLedger, ARM_VCPU_USD, ARM_MEM_USD
    from emr_artifacts import build_artifacts, artifact_root, upload_artifacts

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ICEBERG_JAR = "/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar"
DEFAULT_CATCHUP_HORIZON_HOURS = 48
DEFAULT_LEASE_TTL_SECONDS = 1800
VALID_JOURNAL_STATUSES = {
    "pending",
    "ingested",
    "silver_done",
    "gold_done",
    "served",
    "missing_upstream",
    "failed",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


class BackendConfigurationError(ValueError):
    """Raised when required backend configuration (e.g., EMR APP_ID/Glue) is missing."""


class LeaseContentionError(RuntimeError):
    """Raised when another active coordinator holds the S3 publisher lease."""


class LeaseLostError(RuntimeError):
    """Raised when a previously acquired lease was stolen or expired before renewal/release."""


class StageExecutionError(RuntimeError):
    """Raised when a pipeline stage fails."""

    def __init__(self, stage: str, message: str) -> None:
        super().__init__(message)
        self.stage = stage


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def format_utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc_hour(value: str) -> datetime:
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1]
    for fmt in ("%Y-%m-%dT%H", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
        try:
            return datetime.strptime(cleaned, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(
        f"Invalid UTC hour '{value}'. Expected YYYY-MM-DDTHH (e.g. 2026-11-16T16)."
    )


def normalize_backend(value: str) -> str:
    normalized = value.strip().lower().replace("-", "_")
    if normalized not in {"emr_serverless", "local_spark"}:
        raise BackendConfigurationError(
            f"Unsupported execution backend '{value}'. Expected 'emr_serverless' or 'local_spark'."
        )
    return normalized


def validate_backend_config(
    execution_backend: str,
    catalog_type: str,
    app_id: str,
    execution_role_arn: str,
    dry_run: bool,
) -> str:
    """Validate backend configuration strictly. Never falls back from EMR to local Spark."""
    backend = normalize_backend(execution_backend)
    if backend == "emr_serverless" and not dry_run:
        missing = []
        if not app_id.strip():
            missing.append("APP_ID (--app-id)")
        if not execution_role_arn.strip():
            missing.append("EXECUTION_ROLE_ARN (--execution-role-arn)")
        if missing:
            raise BackendConfigurationError(
                f"EXECUTION_BACKEND=emr_serverless requires {', '.join(missing)} when DRY_RUN=false "
                "(refusing to fall back to local Spark)."
            )
        if catalog_type != "glue":
            raise BackendConfigurationError(
                f"EXECUTION_BACKEND=emr_serverless requires CATALOG_TYPE=glue (got '{catalog_type}'); "
                "refusing to fall back to local Spark."
            )
    return backend


def _is_not_found_error(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, dict):
        return False
    status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
    code = str(resp.get("Error", {}).get("Code", ""))
    return status == 404 or code in {"404", "NoSuchKey", "NotFound"}


def _is_precondition_error(exc: Exception) -> bool:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, dict):
        return False
    status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
    code = str(resp.get("Error", {}).get("Code", ""))
    return status in {409, 412} or code in {
        "PreconditionFailed",
        "ConditionalRequestConflict",
        "412",
        "409",
    }


def _default_boto_client(service: str, region: str):
    import boto3

    return boto3.Session(region_name=region).client(service, region_name=region)


class S3LeaseManager:
    """Distributed coordinator lease & monotonic fence token in S3 (§2.13).

    Lease object path: `{warehouse_prefix}/locks/{lock_name}.lock.json`
    Uses S3 conditional `put_object` (`IfNoneMatch='*'` or `IfMatch=etag`)
    to prevent concurrent cross-host publication races.
    """

    def __init__(
        self,
        s3_client,
        bucket: str,
        warehouse_prefix: str = "iceberg-warehouse-glue",
        lock_name: str = "publisher",
    ) -> None:
        self.s3_client = s3_client
        self.bucket = bucket
        self.warehouse_prefix = warehouse_prefix.strip("/")
        self.lock_name = lock_name
        self.key = f"{self.warehouse_prefix}/locks/{self.lock_name}.lock.json"
        self._etag: str | None = None
        self._lease: dict[str, Any] | None = None

    def read_lease(self) -> tuple[dict[str, Any] | None, str | None]:
        try:
            resp = self.s3_client.get_object(Bucket=self.bucket, Key=self.key)
        except Exception as exc:
            if _is_not_found_error(exc):
                return None, None
            raise
        body = resp["Body"].read()
        if isinstance(body, bytes):
            body = body.decode("utf-8")
        data = json.loads(body)
        return data, resp.get("ETag")

    @staticmethod
    def _parse_iso(ts: str) -> datetime:
        cleaned = ts.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        return datetime.fromisoformat(cleaned).astimezone(timezone.utc)

    def acquire(
        self,
        owner_id: str,
        ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        now_dt = (now or utc_now()).astimezone(timezone.utc)
        now_iso = format_utc_iso(now_dt)
        expires_iso = format_utc_iso(now_dt + timedelta(seconds=ttl_seconds))

        existing, etag = self.read_lease()
        if existing is None:
            payload = {
                "schema_version": 1,
                "lock_name": self.lock_name,
                "owner_id": owner_id,
                "fence_token": 1,
                "status": "HELD",
                "acquired_at": now_iso,
                "expires_at": expires_iso,
                "updated_at": now_iso,
            }
            try:
                put_resp = self.s3_client.put_object(
                    Bucket=self.bucket,
                    Key=self.key,
                    Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
                    ContentType="application/json",
                    IfNoneMatch="*",
                )
            except Exception as exc:
                if _is_precondition_error(exc):
                    raise LeaseContentionError(
                        f"Concurrent coordinator created lease s3://{self.bucket}/{self.key}"
                    ) from exc
                raise
            self._etag = put_resp.get("ETag")
            self._lease = payload
            return dict(payload)

        current_status = str(existing.get("status", "HELD")).upper()
        expires_at = self._parse_iso(str(existing.get("expires_at", now_iso)))
        if current_status == "HELD" and expires_at > now_dt:
            raise LeaseContentionError(
                f"Lease s3://{self.bucket}/{self.key} is HELD by '{existing.get('owner_id')}' "
                f"(fence_token={existing.get('fence_token')}) until {existing.get('expires_at')}"
            )

        if not etag:
            raise LeaseContentionError(
                f"Existing lease s3://{self.bucket}/{self.key} missing ETag for conditional update"
            )

        next_fence = int(existing.get("fence_token", 0)) + 1
        payload = {
            "schema_version": 1,
            "lock_name": self.lock_name,
            "owner_id": owner_id,
            "fence_token": next_fence,
            "status": "HELD",
            "acquired_at": now_iso,
            "expires_at": expires_iso,
            "updated_at": now_iso,
        }
        try:
            put_resp = self.s3_client.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
                ContentType="application/json",
                IfMatch=etag,
            )
        except Exception as exc:
            if _is_precondition_error(exc):
                raise LeaseContentionError(
                    f"Lease s3://{self.bucket}/{self.key} modified concurrently during acquire"
                ) from exc
            raise
        self._etag = put_resp.get("ETag")
        self._lease = payload
        return dict(payload)

    def renew(
        self,
        owner_id: str,
        fence_token: int,
        ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        if not self._etag or not self._lease:
            raise LeaseLostError("Cannot renew lease that is not currently held locally.")
        if self._lease.get("owner_id") != owner_id or int(self._lease.get("fence_token", -1)) != int(fence_token):
            raise LeaseLostError("Local lease owner_id/fence_token mismatch on renew.")

        now_dt = (now or utc_now()).astimezone(timezone.utc)
        if self._lease.get("status") != "HELD" or self._parse_iso(self._lease["expires_at"]) <= now_dt:
            raise LeaseLostError("Expired or released lease must be acquired again with a new fence token.")
        payload = {
            **self._lease,
            "status": "HELD",
            "expires_at": format_utc_iso(now_dt + timedelta(seconds=ttl_seconds)),
            "updated_at": format_utc_iso(now_dt),
        }
        try:
            put_resp = self.s3_client.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
                ContentType="application/json",
                IfMatch=self._etag,
            )
        except Exception as exc:
            if _is_precondition_error(exc):
                raise LeaseLostError(
                    f"Lease s3://{self.bucket}/{self.key} lost during renewal (etag changed)"
                ) from exc
            raise
        self._etag = put_resp.get("ETag")
        self._lease = payload
        return dict(payload)

    def release(
        self,
        owner_id: str,
        fence_token: int,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        if not self._etag or not self._lease:
            raise LeaseLostError("Cannot release lease that is not currently held locally.")
        if self._lease.get("owner_id") != owner_id or int(self._lease.get("fence_token", -1)) != int(fence_token):
            raise LeaseLostError("Local lease owner_id/fence_token mismatch on release.")

        now_dt = (now or utc_now()).astimezone(timezone.utc)
        now_iso = format_utc_iso(now_dt)
        payload = {
            **self._lease,
            "status": "RELEASED",
            "fence_token": int(fence_token),
            "expires_at": now_iso,
            "updated_at": now_iso,
        }
        try:
            put_resp = self.s3_client.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
                ContentType="application/json",
                IfMatch=self._etag,
            )
        except Exception as exc:
            if _is_precondition_error(exc):
                raise LeaseLostError(
                    f"Lease s3://{self.bucket}/{self.key} lost before release (etag changed)"
                ) from exc
            raise
        self._etag = put_resp.get("ETag")
        self._lease = payload
        return dict(payload)


class RecoveryJournal:
    """Persistent per-hour and per-run recovery journal with optional S3 mirror."""

    def __init__(
        self,
        path: str | Path,
        s3_client=None,
        bucket: str = "",
        warehouse_prefix: str = "",
    ) -> None:
        self.path = Path(path)
        self.lock_path = self.path.with_suffix(self.path.suffix + ".lock")
        self.s3_client = s3_client
        self.bucket = bucket
        self.s3_key = (
            f"{warehouse_prefix.strip('/')}/manifests/orchestrator/journal.json"
            if warehouse_prefix
            else "manifests/orchestrator/journal.json"
        )

    @staticmethod
    def _empty() -> dict[str, Any]:
        return {
            "schema_version": 1,
            "updated_at": format_utc_iso(utc_now()),
            "hours": {},
            "runs": {},
        }

    @contextmanager
    def _locked(self, shared: bool = False) -> Iterator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        with open(self.lock_path, "a+", encoding="utf-8") as fh:
            fcntl.flock(fh.fileno(), mode)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    def _read_unlocked(self) -> dict[str, Any]:
        if not self.path.exists():
            if self.s3_client is not None and self.bucket:
                try:
                    resp = self.s3_client.get_object(Bucket=self.bucket, Key=self.s3_key)
                    body = resp["Body"].read()
                    if isinstance(body, bytes):
                        body = body.decode("utf-8")
                    data = json.loads(body)
                    data.setdefault("hours", {})
                    data.setdefault("runs", {})
                    return data
                except Exception as exc:
                    if not _is_not_found_error(exc):
                        logger.warning("Failed to load S3 journal mirror: %s", exc)
            return self._empty()

        raw = self.path.read_text(encoding="utf-8").strip()
        if not raw:
            return self._empty()
        data = json.loads(raw)
        data.setdefault("hours", {})
        data.setdefault("runs", {})
        return data

    def _write_unlocked(self, data: dict[str, Any], sync_s3: bool = True) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        data["updated_at"] = format_utc_iso(utc_now())
        payload = json.dumps(data, indent=2, sort_keys=True) + "\n"
        tmp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        tmp_path.write_text(payload, encoding="utf-8")
        os.replace(tmp_path, self.path)
        if sync_s3 and self.s3_client is not None and self.bucket:
            try:
                self.s3_client.put_object(
                    Bucket=self.bucket,
                    Key=self.s3_key,
                    Body=payload.encode("utf-8"),
                    ContentType="application/json",
                )
            except Exception as exc:
                logger.warning("Failed to mirror recovery journal to S3: %s", exc)

    def load(self) -> dict[str, Any]:
        with self._locked(shared=True):
            return self._read_unlocked()

    def record_hour(
        self,
        hour_str: str,
        status: str,
        run_id: str,
        manifest_uri: str | None = None,
        error: str | None = None,
        increment_attempt: bool = False,
        sync_s3: bool = True,
    ) -> dict[str, Any]:
        if status not in VALID_JOURNAL_STATUSES:
            raise ValueError(f"Invalid journal status '{status}'")
        with self._locked(shared=False):
            data = self._read_unlocked()
            prev = data["hours"].get(hour_str, {})
            attempts = int(prev.get("attempts", 0)) + (1 if increment_attempt else 0)
            entry = {
                "hour": hour_str,
                "status": status,
                "attempts": attempts,
                "last_run_id": run_id,
                "manifest_uri": manifest_uri if manifest_uri is not None else prev.get("manifest_uri"),
                "updated_at": format_utc_iso(utc_now()),
                "error": error,
            }
            data["hours"][hour_str] = entry
            self._write_unlocked(data, sync_s3=sync_s3)
            return entry

    def get_run_state(self, run_id: str) -> dict[str, Any]:
        data = self.load()
        return dict(data.get("runs", {}).get(run_id, {}))

    def update_run_state(
        self,
        run_id: str,
        updates: dict[str, Any],
        completed_stage: str | None = None,
        sync_s3: bool = True,
    ) -> dict[str, Any]:
        with self._locked(shared=False):
            data = self._read_unlocked()
            run_entry = dict(data["runs"].get(run_id, {"run_id": run_id, "completed_stages": []}))
            completed = list(run_entry.get("completed_stages", []))
            if completed_stage and completed_stage not in completed:
                completed.append(completed_stage)
            run_entry.update(updates)
            run_entry["completed_stages"] = completed
            run_entry["updated_at"] = format_utc_iso(utc_now())
            data["runs"][run_id] = run_entry
            self._write_unlocked(data, sync_s3=sync_s3)
            return run_entry

    def scan_catchup_hours(
        self,
        target_hour: datetime,
        now: datetime | None = None,
        catchup_horizon_hours: int = DEFAULT_CATCHUP_HORIZON_HOURS,
        silver_covered_hours: set[str] | None = None,
        probe_gaps: bool = False,
    ) -> list[str]:
        """Return sorted YYYY-MM-DDTHH hours in [horizon_start, target_hour] needing work."""
        target_str = target_hour.strftime("%Y-%m-%dT%H")
        anchor = (now or target_hour).astimezone(timezone.utc)
        horizon_start = anchor - timedelta(hours=catchup_horizon_hours)
        if horizon_start > target_hour:
            horizon_start = target_hour - timedelta(hours=catchup_horizon_hours)

        horizon_hours: list[str] = []
        cur = horizon_start.replace(minute=0, second=0, microsecond=0)
        end_hr = target_hour.replace(minute=0, second=0, microsecond=0)
        while cur <= end_hr:
            horizon_hours.append(cur.strftime("%Y-%m-%dT%H"))
            cur += timedelta(hours=1)
        horizon_set = set(horizon_hours)

        data = self.load()
        needed: set[str] = {target_str}
        for hr, info in data.get("hours", {}).items():
            if hr in horizon_set and info.get("status") != "served":
                needed.add(hr)

        if probe_gaps and silver_covered_hours is not None:
            for hr in horizon_hours:
                if hr not in silver_covered_hours:
                    needed.add(hr)

        return sorted(needed)


def list_silver_covered_hours(
    s3_client,
    bucket: str,
    warehouse_prefix: str,
) -> set[str]:
    """List `{warehouse_prefix}/manifests/silver/hourly_coverage/{YYYY-MM-DDTHH}.json`."""
    prefix = f"{warehouse_prefix.strip('/')}/manifests/silver/hourly_coverage/"
    covered: set[str] = set()
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            name = Path(obj["Key"]).stem
            if len(name) == 13 and name[10] == "T":
                covered.add(name)
    return covered


def upload_emr_jobs(
    s3_client,
    bucket: str,
    repo_root: Path = REPO_ROOT,
) -> list[str]:
    root = upload_artifacts(s3_client, bucket, repo_root)
    return [f"{root}/silver_pageviews.py", f"{root}/gold_attention_metrics.py"]


def build_emr_spark_submit_driver(
    script_s3: str,
    entry_args: list[str],
    executors: int = 3,
    shuffle_partitions: int = 16,
    iceberg_jar: str = DEFAULT_ICEBERG_JAR,
) -> dict[str, Any]:
    params = " ".join(
        [
            f"--conf spark.jars={iceberg_jar}",
            f"--py-files {script_s3.rsplit('/', 1)[0]}/common.zip",
            "--conf spark.driver.cores=4",
            "--conf spark.driver.memory=12g",
            "--conf spark.driver.memoryOverhead=4g",
            "--conf spark.executor.cores=4",
            "--conf spark.executor.memory=12g",
            "--conf spark.executor.memoryOverhead=4g",
            f"--conf spark.executor.instances={executors}",
            "--conf spark.dynamicAllocation.enabled=false",
            f"--conf spark.sql.shuffle.partitions={shuffle_partitions}",
        ]
    )
    return {
        "sparkSubmit": {
            "entryPoint": script_s3,
            "entryPointArguments": entry_args,
            "sparkSubmitParameters": params,
        }
    }


class LeaseHeartbeat:
    """Renew one acquired lease; foreground work must check failures before side effects."""

    def __init__(self, manager, owner_id, fence_token, ttl_seconds, clock=utc_now):
        self.manager = manager
        self.clock = clock
        self.owner_id = owner_id
        self.fence_token = fence_token
        self.ttl_seconds = ttl_seconds
        self.interval = min(60.0, ttl_seconds / 3.0)
        if self.interval <= 0:
            raise ValueError("Lease TTL must be positive")
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._error = None
        self._thread = threading.Thread(target=self._run, daemon=True, name="lease-heartbeat")

    def check(self):
        if self._error is not None:
            raise LeaseLostError("Lease heartbeat failed; refusing further work") from self._error

    def renew(self):
        with self._lock:
            self.check()
            try:
                self.manager.renew(owner_id=self.owner_id, fence_token=self.fence_token,
                                   ttl_seconds=self.ttl_seconds, now=self.clock())
            except Exception as exc:
                self._error = exc
                raise

    def _run(self):
        while not self._stop.wait(self.interval):
            try:
                self.renew()
            except Exception:
                return

    def start(self):
        self._thread.start()

    def close(self):
        self._stop.set()
        self._thread.join()


def submit_and_poll_emr_job(
    emr_client,
    app_id: str,
    execution_role_arn: str,
    job_name: str,
    script_s3: str,
    entry_args: list[str],
    timeout_minutes: int = 20,
    executors: int = 3,
    shuffle_partitions: int = 16,
    poll_interval_seconds: float = 10.0,
    check_lease: Callable[[], None] | None = None,
) -> str:
    driver = build_emr_spark_submit_driver(
        script_s3=script_s3,
        entry_args=entry_args,
        executors=executors,
        shuffle_partitions=shuffle_partitions,
    )
    if check_lease:
        check_lease()
    ledger = BudgetLedger()
    scope = "daily:" + utc_now().strftime("%Y-%m-%d")
    cap = (executors + 1) * (4 * ARM_VCPU_USD + 16 * ARM_MEM_USD) * timeout_minutes / 60
    token = ledger.reserve_submission(
        [scope],
        dict(applicationId=app_id, executionRoleArn=execution_role_arn, name=job_name,
             executionTimeoutMinutes=timeout_minutes, jobDriver=driver),
        cap, float(os.getenv("MAX_COMPUTE_USD", "25")),
    )
    job_run_id = ledger.submit_reserved(token, emr_client)
    logger.info("Submitted EMR Serverless %s -> job_run_id=%s", job_name, job_run_id)
    try:
        while True:
            if check_lease:
                check_lease()
            get_resp = emr_client.get_job_run(applicationId=app_id, jobRunId=job_run_id)
            job_run = get_resp.get("jobRun", {})
            state = str(job_run.get("state", "UNKNOWN")).upper()
            if state in {"SUCCESS", "FAILED", "CANCELLED"}:
                ledger.record_completion(
                    scope=scope, job_run_id=job_run_id, state=state,
                    elapsed_sec=0, total_util=job_run.get("totalResourceUtilization"),
                    billed_util=job_run.get("billedResourceUtilization"),
                )
                if state == "SUCCESS":
                    return job_run_id
                raise StageExecutionError(job_name, f"EMR job {job_run_id}: {state}: {job_run.get('stateDetails', '')}")
            time.sleep(poll_interval_seconds)
    except BaseException:
        # Keep the reservation until remote termination and usage have been confirmed.
        emr_client.cancel_job_run(applicationId=app_id, jobRunId=job_run_id)
        raise


def _run_subprocess(cmd: list[str], stage: str) -> str:
    logger.info("Running stage=%s: %s", stage, " ".join(cmd))
    res = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, check=False)
    if res.stdout:
        print(res.stdout, end="")
    if res.stderr:
        print(res.stderr, end="", file=sys.stderr)
    if res.returncode != 0:
        raise StageExecutionError(stage, f"Command exited with {res.returncode}: {' '.join(cmd)}")
    return res.stdout


def _read_s3_json_if_exists(s3_client, uri: str) -> dict[str, Any] | None:
    if not s3_client or not uri.startswith("s3://"):
        return None
    stripped = uri[len("s3://") :]
    bkt, _, key = stripped.partition("/")
    try:
        resp = s3_client.get_object(Bucket=bkt, Key=key)
    except Exception as exc:
        if _is_not_found_error(exc):
            return None
        raise
    body = resp["Body"].read()
    if isinstance(body, bytes):
        body = body.decode("utf-8")
    return json.loads(body)


def _extract_generation_id_from_output(output: str) -> str | None:
    for line in reversed(output.splitlines()):
        if "generation_id=" in line:
            for token in line.split():
                if token.startswith("generation_id="):
                    return token.split("=", 1)[1].strip(",;")
    return None


def _write_run_summary(summary_path: Path, payload: dict[str, Any]) -> None:
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(payload))


def _group_contiguous_hours(hours: list[str]) -> list[tuple[str, str]]:
    if not hours:
        return []
    parsed = sorted(parse_utc_hour(h) for h in hours)
    ranges: list[tuple[str, str]] = []
    start = parsed[0]
    prev = parsed[0]
    for cur in parsed[1:]:
        if cur - prev == timedelta(hours=1):
            prev = cur
        else:
            ranges.append((start.strftime("%Y-%m-%dT%H"), prev.strftime("%Y-%m-%dT%H")))
            start = cur
            prev = cur
    ranges.append((start.strftime("%Y-%m-%dT%H"), prev.strftime("%Y-%m-%dT%H")))
    return ranges


def orchestrate(
    *,
    bucket: str,
    region: str,
    execution_backend: str,
    catalog_type: str,
    warehouse_prefix: str,
    target_hour_str: str,
    run_id: str,
    out_dir: str | Path,
    journal_path: str | Path,
    app_id: str = "",
    execution_role_arn: str = "",
    dry_run: bool = False,
    skip_job_upload: bool = False,
    use_s3_lease: bool = True,
    lease_ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
    catchup_horizon_hours: int = DEFAULT_CATCHUP_HORIZON_HOURS,
    probe_s3_gaps: bool = False,
    resume: bool = False,
    cutoff_hour: str = "",
    emr_executors: int = 3,
    emr_shuffle_partitions: int = 16,
    poll_interval_seconds: float = 10.0,
    s3_client=None,
    emr_client=None,
    command_runner: Callable[[list[str], str], str] | None = None,
    now: datetime | None = None,
) -> tuple[int, dict[str, Any]]:
    started_epoch = time.monotonic()
    started_iso = format_utc_iso(now or utc_now())
    target_dt = parse_utc_hour(target_hour_str)
    target_hour = target_dt.strftime("%Y-%m-%dT%H")
    target_date = target_hour.split("T", 1)[0]
    summary_path = Path(out_dir) / "run_summary.json"

    backend = validate_backend_config(
        execution_backend=execution_backend,
        catalog_type=catalog_type,
        app_id=app_id,
        execution_role_arn=execution_role_arn,
        dry_run=dry_run,
    )

    manifest_uri = f"s3://{bucket}/{warehouse_prefix.strip('/')}/manifests/gold/{run_id}.json"
    summary: dict[str, Any] = {
        "run_id": run_id,
        "target_hour": target_hour,
        "target_date": target_date,
        "execution_backend": backend,
        "catalog_type": catalog_type,
        "warehouse_prefix": warehouse_prefix,
        "silver_job_run_id": None,
        "gold_job_run_id": None,
        "manifest_uri": manifest_uri,
        "generation_id": None,
        "fence_token": None,
        "coverage_status": None,
        "publication_status": None,
        "catchup_hours": [target_hour],
        "affected_dates": [target_date],
        "started_at": started_iso,
        "elapsed_seconds": 0,
        "status": "RUNNING",
        "failed_stage": None,
    }

    runner = command_runner or _run_subprocess

    if dry_run:
        journal = RecoveryJournal(journal_path)
        catchup_hours = journal.scan_catchup_hours(
            target_dt,
            now=now,
            catchup_horizon_hours=catchup_horizon_hours,
            probe_gaps=False,
        )
        affected_dates = sorted({h.split("T", 1)[0] for h in catchup_hours})
        summary["catchup_hours"] = catchup_hours
        summary["affected_dates"] = affected_dates
        for stage in ("ingest", "silver", "gold", "serving_load"):
            logger.info("[DRY-RUN] [%s] stage=%s backend=%s target=%s", run_id, stage, backend, target_hour)
        summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
        summary["status"] = "SUCCEEDED"
        _write_run_summary(summary_path, summary)
        return 0, summary

    s3 = s3_client or _default_boto_client("s3", region)
    emr = emr_client or (_default_boto_client("emr-serverless", region) if backend == "emr_serverless" else None)

    journal = RecoveryJournal(
        journal_path,
        s3_client=s3,
        bucket=bucket,
        warehouse_prefix=warehouse_prefix,
    )
    prior_run = journal.get_run_state(run_id) if resume else {}
    completed_stages = set(prior_run.get("completed_stages", []))
    if prior_run.get("silver_job_run_id"):
        summary["silver_job_run_id"] = prior_run["silver_job_run_id"]
    if prior_run.get("gold_job_run_id"):
        summary["gold_job_run_id"] = prior_run["gold_job_run_id"]
    if prior_run.get("generation_id"):
        summary["generation_id"] = prior_run["generation_id"]

    silver_covered = (
        list_silver_covered_hours(s3, bucket, warehouse_prefix)
        if probe_s3_gaps
        else None
    )
    catchup_hours = journal.scan_catchup_hours(
        target_dt,
        now=now,
        catchup_horizon_hours=catchup_horizon_hours,
        silver_covered_hours=silver_covered,
        probe_gaps=probe_s3_gaps,
    )
    affected_dates = sorted({h.split("T", 1)[0] for h in catchup_hours})
    summary["catchup_hours"] = catchup_hours
    summary["affected_dates"] = affected_dates

    lease_mgr: S3LeaseManager | None = None
    owner_id = f"{socket.gethostname()}:pid{os.getpid()}:{run_id}"
    fence_token: int | None = prior_run.get("fence_token")

    if use_s3_lease:
        lease_mgr = S3LeaseManager(s3_client=s3, bucket=bucket, warehouse_prefix=warehouse_prefix)
        try:
            lease = lease_mgr.acquire(owner_id=owner_id, ttl_seconds=lease_ttl_seconds, now=now)
            fence_token = int(lease["fence_token"])
            summary["fence_token"] = fence_token
            journal.update_run_state(run_id, {"fence_token": fence_token})
        except LeaseContentionError as exc:
            logger.error("Lease contention for %s: %s", run_id, exc)
            summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
            summary["status"] = "SKIPPED_LOCKED"
            summary["failed_stage"] = "lease"
            _write_run_summary(summary_path, summary)
            return 10, summary

    job_root = artifact_root(bucket, build_artifacts(REPO_ROOT)[0])
    heartbeat = None
    if lease_mgr is not None and fence_token is not None:
        lease_clock_start = time.monotonic()
        lease_clock = (lambda: now + timedelta(seconds=time.monotonic() - lease_clock_start)) if now else utc_now
        heartbeat = LeaseHeartbeat(lease_mgr, owner_id, fence_token, lease_ttl_seconds, clock=lease_clock)
        heartbeat.start()
    original_runner = runner

    def runner(cmd, stage):
        if heartbeat:
            heartbeat.check()
        result = original_runner(cmd, stage)
        if heartbeat:
            heartbeat.check()
        return result

    try:
        # 1. Ingestion (target + any catch-up hours)
        if "ingest" not in completed_stages:
            for c_start, c_end in _group_contiguous_hours(catchup_hours):
                runner(
                    [
                        "make",
                        "ingest-run",
                        f"BUCKET={bucket}",
                        f"AWS_REGION={region}",
                        f"START={c_start}",
                        f"END={c_end}",
                        f"EXTRA_ARGS=--run-id {run_id}-ingest --allow-missing",
                    ],
                    "ingest",
                )
            for hr in catchup_hours:
                journal.record_hour(hr, "ingested", run_id=run_id, increment_attempt=True)
            journal.update_run_state(run_id, {}, completed_stage="ingest")

        # 2. Silver atomic hourly replacement
        if "silver" not in completed_stages:
            if backend == "emr_serverless":
                if not skip_job_upload:
                    upload_emr_jobs(s3, bucket)
                silver_ids: list[str] = []
                for idx, (c_start, c_end) in enumerate(_group_contiguous_hours(catchup_hours)):
                    silver_args = [
                        "--bucket", bucket,
                        "--region", region,
                        "--catalog-type", "glue",
                        "--warehouse-prefix", warehouse_prefix,
                        "--start", c_start,
                        "--end", c_end,
                        "--allow-partial",
                    ]
                    j_id = submit_and_poll_emr_job(
                        emr_client=emr,
                        app_id=app_id,
                        execution_role_arn=execution_role_arn,
                        job_name=f"hourly-silver-{run_id}-{idx}",
                        script_s3=f"{job_root}/silver_pageviews.py",
                        entry_args=silver_args,
                        executors=emr_executors,
                        shuffle_partitions=emr_shuffle_partitions,
                        poll_interval_seconds=poll_interval_seconds,
                        check_lease=heartbeat.check if heartbeat else None,
                    )
                    silver_ids.append(j_id)
                summary["silver_job_run_id"] = silver_ids[-1] if silver_ids else None
            else:
                for c_start, c_end in _group_contiguous_hours(catchup_hours):
                    runner(
                        [
                            "make",
                            "spark-silver",
                            f"BUCKET={bucket}",
                            f"AWS_REGION={region}",
                            f"CATALOG_TYPE={catalog_type}",
                            f"WAREHOUSE_PREFIX={warehouse_prefix}",
                            f"START={c_start}",
                            f"END={c_end}",
                            "EXTRA_ARGS=--allow-partial",
                        ],
                        "silver",
                    )
            for hr in catchup_hours:
                journal.record_hour(hr, "silver_done", run_id=run_id)
            journal.update_run_state(
                run_id,
                {"silver_job_run_id": summary["silver_job_run_id"]},
                completed_stage="silver",
            )

        if heartbeat:
            heartbeat.check()
            heartbeat.renew()

        # 3. Gold rebuild across affected dates (target_date + catch-up dates)
        g_start = affected_dates[0]
        g_end = affected_dates[-1]
        if "gold" not in completed_stages:
            gold_extra = ["--run-id", run_id]
            if fence_token is not None:
                gold_extra.extend(["--fence-token", str(fence_token)])
            if cutoff_hour:
                gold_extra.extend(["--cutoff-hour", cutoff_hour])

            if backend == "emr_serverless":
                gold_args = [
                    "--bucket", bucket,
                    "--region", region,
                    "--catalog-type", "glue",
                    "--warehouse-prefix", warehouse_prefix,
                    "--start-date", g_start,
                    "--end-date", g_end,
                    *gold_extra,
                ]
                gold_job_id = submit_and_poll_emr_job(
                    emr_client=emr,
                    app_id=app_id,
                    execution_role_arn=execution_role_arn,
                    job_name=f"hourly-gold-{run_id}",
                    script_s3=f"{job_root}/gold_attention_metrics.py",
                    entry_args=gold_args,
                    executors=emr_executors,
                    shuffle_partitions=emr_shuffle_partitions,
                    poll_interval_seconds=poll_interval_seconds,
                    check_lease=heartbeat.check if heartbeat else None,
                )
                summary["gold_job_run_id"] = gold_job_id
            else:
                runner(
                    [
                        "make",
                        "spark-gold",
                        f"BUCKET={bucket}",
                        f"AWS_REGION={region}",
                        f"CATALOG_TYPE={catalog_type}",
                        f"WAREHOUSE_PREFIX={warehouse_prefix}",
                        f"START_DATE={g_start}",
                        f"END_DATE={g_end}",
                        f"EXTRA_ARGS={' '.join(gold_extra)}",
                    ],
                    "gold",
                )
            for hr in catchup_hours:
                journal.record_hour(hr, "gold_done", run_id=run_id, manifest_uri=manifest_uri)
            journal.update_run_state(
                run_id,
                {"gold_job_run_id": summary["gold_job_run_id"], "manifest_uri": manifest_uri},
                completed_stage="gold",
            )

        manifest_doc = _read_s3_json_if_exists(s3, manifest_uri)
        missing_hour_keys: set[str] = set()
        if manifest_doc:
            summary["coverage_status"] = manifest_doc.get("coverage_status")
            summary["publication_status"] = manifest_doc.get("publication_status")
            for raw_mh in manifest_doc.get("missing_hours", []) or []:
                try:
                    missing_hour_keys.add(parse_utc_hour(str(raw_mh)).strftime("%Y-%m-%dT%H"))
                except Exception:
                    missing_hour_keys.add(str(raw_mh)[:13])

        if heartbeat:
            heartbeat.check()
            heartbeat.renew()

        # 4. Atomic ClickHouse load pinned strictly to the immutable per-run Gold manifest
        if "serving_load" not in completed_stages:
            loader_extra = [f"--manifest-uri {manifest_uri}", "--require-manifest"]
            if fence_token is not None:
                loader_extra.append(f"--fence-token {fence_token}")
            load_out = runner(
                [
                    "make",
                    "serving-load",
                    f"BUCKET={bucket}",
                    f"AWS_REGION={region}",
                    f"CATALOG_TYPE={catalog_type}",
                    f"WAREHOUSE_PREFIX={warehouse_prefix}",
                    f"START_DATE={g_start}",
                    f"END_DATE={g_end}",
                    f"EXTRA_ARGS={' '.join(loader_extra)}",
                ],
                "serving_load",
            )
            gen_id = _extract_generation_id_from_output(load_out or "")
            if gen_id:
                summary["generation_id"] = gen_id
            for hr in catchup_hours:
                if hr in missing_hour_keys:
                    journal.record_hour(hr, "missing_upstream", run_id=run_id, manifest_uri=manifest_uri)
                else:
                    journal.record_hour(hr, "served", run_id=run_id, manifest_uri=manifest_uri)
            journal.update_run_state(
                run_id,
                {"generation_id": summary["generation_id"]},
                completed_stage="serving_load",
            )

        summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
        summary["status"] = "SUCCEEDED"
        _write_run_summary(summary_path, summary)
        return 0, summary

    except LeaseLostError as exc:
        logger.error("Orchestrator lost lease fencing token: %s", exc)
        summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
        summary["status"] = "FAILED"
        summary["failed_stage"] = "lease_lost"
        _write_run_summary(summary_path, summary)
        return 1, summary

    except StageExecutionError as exc:
        logger.error("Stage %s failed: %s", exc.stage, exc)
        for hr in catchup_hours:
            if hr in journal.load().get("hours", {}) and journal.load()["hours"][hr].get("status") != "served":
                journal.record_hour(hr, "failed", run_id=run_id, error=str(exc))
        summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
        summary["status"] = "FAILED"
        summary["failed_stage"] = exc.stage
        _write_run_summary(summary_path, summary)
        return 1, summary

    except Exception as exc:
        logger.exception("Orchestrator failed unexpectedly: %s", exc)
        summary["elapsed_seconds"] = int(time.monotonic() - started_epoch)
        summary["status"] = "FAILED"
        summary["failed_stage"] = summary.get("failed_stage") or "orchestrator"
        _write_run_summary(summary_path, summary)
        return 1, summary

    finally:
        if heartbeat:
            heartbeat.close()
        if lease_mgr is not None and fence_token is not None:
            try:
                lease_mgr.release(owner_id=owner_id, fence_token=fence_token)
            except LeaseLostError as exc:
                logger.warning("Lease already lost/expired before release: %s", exc)
            except Exception as exc:
                logger.warning("Failed releasing S3 lease: %s", exc)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Hourly Wikipedia Attention Observatory orchestrator.")
    parser.add_argument("--bucket", default=os.getenv("BUCKET", ""), help="S3 lakehouse bucket")
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "ap-southeast-2"), help="AWS region")
    parser.add_argument(
        "--backend",
        "--execution-backend",
        dest="execution_backend",
        default=os.getenv("EXECUTION_BACKEND", "local_spark"),
        help="Execution backend: emr_serverless | local_spark",
    )
    parser.add_argument(
        "--catalog-type",
        default=os.getenv("CATALOG_TYPE", "hadoop"),
        choices=["hadoop", "glue"],
        help="Iceberg catalog type",
    )
    parser.add_argument(
        "--warehouse-prefix",
        default=os.getenv("WAREHOUSE_PREFIX", "iceberg-warehouse"),
        help="Iceberg warehouse prefix in S3",
    )
    parser.add_argument(
        "--target-hour",
        default=os.getenv("TARGET_HOUR", ""),
        help="Target UTC hour YYYY-MM-DDTHH",
    )
    parser.add_argument("--run-id", default=os.getenv("RUN_ID", ""), help="Pipeline run identifier")
    parser.add_argument("--out-dir", default=os.getenv("OUT_DIR", ""), help="Output directory for run_summary.json")
    parser.add_argument(
        "--journal-path",
        default=os.getenv("JOURNAL_PATH", "results/hourly_journal.json"),
        help="Local recovery journal JSON path",
    )
    parser.add_argument("--app-id", default=os.getenv("APP_ID", ""), help="EMR Serverless application ID")
    parser.add_argument(
        "--execution-role-arn",
        default=os.getenv("EXECUTION_ROLE_ARN", ""),
        help="EMR Serverless execution IAM role ARN",
    )
    parser.add_argument("--dry-run", action="store_true", help="Plan without mutating AWS/ClickHouse")
    parser.add_argument("--skip-job-upload", action="store_true", help="Skip uploading Spark jobs to s3://bucket/jobs/")
    parser.add_argument("--no-s3-lease", action="store_true", help="Disable distributed S3 publisher lease")
    parser.add_argument("--lease-ttl-seconds", type=int, default=DEFAULT_LEASE_TTL_SECONDS)
    parser.add_argument("--catchup-horizon-hours", type=int, default=DEFAULT_CATCHUP_HORIZON_HOURS)
    parser.add_argument("--probe-s3-gaps", action="store_true", help="Scan Silver coverage markers for missed hours")
    parser.add_argument("--resume", action="store_true", help="Resume an existing run_id idempotently")
    parser.add_argument("--cutoff-hour", default="", help="Optional explicit UTC cutoff hour")
    parser.add_argument("--emr-executors", type=int, default=3)
    parser.add_argument("--emr-shuffle-partitions", type=int, default=16)
    parser.add_argument("--poll-interval-seconds", type=float, default=10.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if not args.bucket:
        logger.error("--bucket / BUCKET is required")
        return 2

    target_hour = args.target_hour
    if not target_hour:
        target_hour = (utc_now() - timedelta(hours=2)).strftime("%Y-%m-%dT%H")
    run_id = args.run_id or f"hourly-{target_hour.replace(':', '-')}-{utc_now().strftime('%Y%m%dT%H%M%SZ')}"
    out_dir = args.out_dir or f"results/hourly-runs/{run_id}"
    dry_run = args.dry_run or os.getenv("DRY_RUN", "false").lower() == "true"

    try:
        exit_code, _ = orchestrate(
            bucket=args.bucket,
            region=args.region,
            execution_backend=args.execution_backend,
            catalog_type=args.catalog_type,
            warehouse_prefix=args.warehouse_prefix,
            target_hour_str=target_hour,
            run_id=run_id,
            out_dir=out_dir,
            journal_path=args.journal_path,
            app_id=args.app_id,
            execution_role_arn=args.execution_role_arn,
            dry_run=dry_run,
            skip_job_upload=args.skip_job_upload,
            use_s3_lease=not args.no_s3_lease,
            lease_ttl_seconds=args.lease_ttl_seconds,
            catchup_horizon_hours=args.catchup_horizon_hours,
            probe_s3_gaps=args.probe_s3_gaps,
            resume=args.resume,
            cutoff_hour=args.cutoff_hour,
            emr_executors=args.emr_executors,
            emr_shuffle_partitions=args.emr_shuffle_partitions,
            poll_interval_seconds=args.poll_interval_seconds,
        )
        return exit_code
    except BackendConfigurationError as exc:
        logger.error("CONFIGURATION ERROR: %s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
