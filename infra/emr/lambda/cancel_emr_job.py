"""Independent AWS Lambda deadline watchdog that cancels active EMR Serverless streaming jobs.

Triggered by EventBridge Scheduler at the session deadline. This function NEVER calls
start_job_run; it only inspects and cancels active runs matching the scheduled job or tags.
"""
from __future__ import annotations

import os
from typing import Any

import boto3

ACTIVE_STATES = ("SUBMITTED", "PENDING", "SCHEDULED", "RUNNING")


def _matches_run(run_summary: dict[str, Any], event: dict[str, Any]) -> bool:
    target_name = str(event.get("job_name") or "").strip()
    session_id = str(event.get("session_id") or "").strip()
    client_token = str(event.get("client_token") or "").strip()
    tags = run_summary.get("tags") or {}

    if target_name and run_summary.get("name") == target_name:
        return True
    if session_id and tags.get("session_id") == session_id:
        return True
    if client_token and tags.get("client_token") == client_token:
        return True
    return False


def cancel_matching_runs(emr_client, event: dict[str, Any]) -> dict[str, Any]:
    app_id = str(event.get("application_id") or os.environ.get("EMR_APPLICATION_ID") or "").strip()
    if not app_id:
        raise ValueError("application_id is required")

    job_run_id = str(event.get("job_run_id") or "").strip()
    cancelled: list[str] = []
    inspected: list[str] = []

    if job_run_id:
        resp = emr_client.get_job_run(applicationId=app_id, jobRunId=job_run_id)
        job_run = resp.get("jobRun", {})
        state = str(job_run.get("state", "")).upper()
        inspected.append(job_run_id)
        if state in ACTIVE_STATES:
            emr_client.cancel_job_run(applicationId=app_id, jobRunId=job_run_id)
            cancelled.append(job_run_id)
        return {"application_id": app_id, "inspected": inspected, "cancelled": cancelled}

    next_token: str | None = None
    while True:
        kwargs: dict[str, Any] = {
            "applicationId": app_id,
            "states": list(ACTIVE_STATES),
        }
        if next_token:
            kwargs["nextToken"] = next_token
        resp = emr_client.list_job_runs(**kwargs)
        for summary in resp.get("jobRuns", []):
            run_id = str(summary.get("id") or "")
            if not run_id:
                continue
            inspected.append(run_id)
            if _matches_run(summary, event):
                emr_client.cancel_job_run(applicationId=app_id, jobRunId=run_id)
                cancelled.append(run_id)
        next_token = resp.get("nextToken")
        if not next_token:
            break

    return {"application_id": app_id, "inspected": inspected, "cancelled": cancelled}


def lambda_handler(event: dict[str, Any], _context: Any = None) -> dict[str, Any]:
    region = str(event.get("region") or os.environ.get("AWS_REGION") or "ap-southeast-2")
    client = boto3.client("emr-serverless", region_name=region)
    return cancel_matching_runs(client, event)
