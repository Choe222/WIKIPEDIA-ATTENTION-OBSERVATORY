#!/usr/bin/env python3
"""Config, IAM, network, artifact, and pinning preflight checks (offline + optional read-only AWS)."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.emr_artifacts import (  # noqa: E402
    PINNED_EMR_RELEASE,
    PINNED_SPARK_VERSION,
    PINNED_STREAMING_JARS,
    build_artifacts,
)


def run_offline_preflight(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Run local config, pinning, private Kafka, IAM, and repository hygiene checks."""
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail})

    # 1. Deterministic EMR artifact bundle
    digest, files = build_artifacts(repo_root)
    add("emr_artifact_bundle", bool(digest and "common.zip" in files), f"digest={digest[:12]} entries={len(files)}")

    # 2. Pinned EMR / Spark / Iceberg / Kafka compatibility
    emr_main = (repo_root / "infra/emr/main.tf").read_text(encoding="utf-8")
    spark_df = (repo_root / "processing/spark/Dockerfile").read_text(encoding="utf-8")
    release_ok = PINNED_EMR_RELEASE in emr_main
    spark_ok = (
        f"SPARK_VERSION={PINNED_SPARK_VERSION}" in spark_df
        and "KAFKA_CLIENTS_VERSION=3.4.1" in spark_df
        and "COMMONS_POOL2_VERSION=2.11.1" in spark_df
    )
    jars_ok = all(
        (
            j.replace(PINNED_SPARK_VERSION, "${SPARK_VERSION}")
            .replace("3.4.1", "${KAFKA_CLIENTS_VERSION}")
            .replace("2.11.1", "${COMMONS_POOL2_VERSION}")
            in spark_df
        )
        or (j in spark_df)
        for j in PINNED_STREAMING_JARS
    )
    add("pinned_versions", release_ok and spark_ok and jars_ok, f"release={PINNED_EMR_RELEASE} spark={PINNED_SPARK_VERSION}")

    # 3. Separate batch & streaming EMR applications with no pre-initialized workers
    emr_stream = (repo_root / "infra/emr/streaming.tf").read_text(encoding="utf-8")
    apps_ok = (
        'resource "aws_emrserverless_application" "spark"' in emr_main
        and 'resource "aws_emrserverless_application" "streaming"' in emr_stream
        and "initial_capacity" not in emr_main
        and "initial_capacity" not in emr_stream
        and "auto_stop_configuration" in emr_main
        and "auto_stop_configuration" in emr_stream
    )
    add("emr_apps_and_capacity", apps_ok, "separate batch/stream apps, no initial_capacity, auto_stop enabled")

    # 4. Private Kafka cloud compose & SG boundaries
    kafka_cloud = (repo_root / "streaming/docker-compose.cloud.yml").read_text(encoding="utf-8")
    kafka_ok = (
        "KAFKA_PRIVATE_IP" in kafka_cloud
        and "PRIVATE://${KAFKA_PRIVATE_IP" in kafka_cloud
        and "KAFKA_DATA_DIR" in kafka_cloud
        and "0.0.0.0:19092" not in kafka_cloud.split("KAFKA_ADVERTISED_LISTENERS")[1]
    )
    sg_ok = (
        "aws_vpc_security_group_egress_rule" in emr_stream
        and "aws_vpc_security_group_ingress_rule" in emr_stream
        and "kafka_private_port" in emr_stream
    )
    add("private_kafka_connectivity", kafka_ok and sg_ok, "private advertised listener and SG port rules")

    # 5. Watchdog & IAM policy docs
    wd_py = repo_root / "infra/emr/lambda/cancel_emr_job.py"
    wd_tf = repo_root / "infra/emr/watchdog.tf"
    iam_md = (repo_root / "infra/iam/least_privilege_policies.md").read_text(encoding="utf-8")
    iam_ok = (
        wd_py.exists()
        and wd_tf.exists()
        and "wiki-obs-emr-stream-execution-role" in iam_md
        and "wiki-obs-coordinator-role" in iam_md
        and "Dependency Matrix" in iam_md
    )
    add("watchdog_and_iam_policies", iam_ok, "watchdog lambda/tf and scoped IAM templates present")

    # 6. Tracked (or exported non-Git archive) files contain no secrets/state/excluded temporary artifacts
    is_git = subprocess.run(
        ["git", "rev-parse", "--is-inside-work-tree"],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
    )
    if is_git.returncode == 0 and is_git.stdout.strip() == "true":
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=str(repo_root), capture_output=True, text=True, check=True
        ).stdout.splitlines()
    else:
        skip_dirs = {".venv", "__pycache__", ".pytest_cache", ".ruff_cache"}
        tracked = [
            p.relative_to(repo_root).as_posix()
            for p in repo_root.rglob("*")
            if p.is_file() and not any(part in skip_dirs for part in p.relative_to(repo_root).parts)
        ]
    excluded_files = {
        ".env",
        "FINAL_HANDOFF.md",
        "task.md",
        "diff.md",
        "reports/presentation/SPEAKER_NOTES.md",
        "docs/cloud-final/cost_ledger.json",
        "agent_prompt.md",
        "BDSP_6_Project_Topics_2026.pdf",
    }
    bad_tracked = [
        p for p in tracked
        if p in excluded_files
        or p.endswith((".tfstate", ".pem", ".key", ".tfvars"))
        or p.startswith(("results/", ".agent/", ".agents/", ".local/"))
    ]
    add("git_hygiene", len(bad_tracked) == 0, f"forbidden_tracked={bad_tracked}")

    passed = all(c["passed"] for c in checks)
    return {"mode": "offline", "passed": passed, "checks": checks}


def run_live_aws_checks(
    *,
    bucket: str,
    region: str,
    profile: str = "",
    batch_app_id: str = "",
    stream_app_id: str = "",
) -> dict[str, Any]:
    """Read-only AWS prerequisite checks (never submits jobs)."""
    import boto3

    kwargs: dict[str, Any] = {"region_name": region}
    if profile:
        kwargs["profile_name"] = profile
    sess = boto3.Session(**kwargs)
    checks: list[dict[str, Any]] = []

    ident = sess.client("sts", region_name=region).get_caller_identity()
    checks.append({"check": "sts_identity", "passed": True, "detail": ident.get("Arn", "")})

    if bucket:
        sess.client("s3", region_name=region).head_bucket(Bucket=bucket)
        checks.append({"check": "s3_head_bucket", "passed": True, "detail": bucket})

    dbs = {
        d["Name"]
        for d in sess.client("glue", region_name=region).get_databases().get("DatabaseList", [])
    }
    checks.append({
        "check": "glue_databases",
        "passed": {"silver", "gold", "streaming"}.issubset(dbs),
        "detail": f"found={sorted(dbs & {'silver', 'gold', 'streaming'})}",
    })

    emr = sess.client("emr-serverless", region_name=region)
    for label, a_id in (("batch_app", batch_app_id), ("stream_app", stream_app_id)):
        if a_id:
            app = emr.get_application(applicationId=a_id)["application"]
            checks.append({
                "check": f"emr_{label}",
                "passed": app.get("releaseLabel") == PINNED_EMR_RELEASE and app.get("architecture") == "ARM64",
                "detail": f"id={a_id} release={app.get('releaseLabel')} state={app.get('state')}",
            })

    return {"mode": "live_aws_readonly", "passed": all(c["passed"] for c in checks), "checks": checks}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--live-aws", action="store_true", help="Also perform read-only AWS checks")
    parser.add_argument("--bucket", default="")
    parser.add_argument("--region", default="ap-southeast-2")
    parser.add_argument("--profile", default="")
    parser.add_argument("--batch-app-id", default="")
    parser.add_argument("--stream-app-id", default="")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    offline = run_offline_preflight(args.repo_root)
    out: dict[str, Any] = {"offline": offline}
    ok = offline["passed"]
    if args.live_aws:
        live = run_live_aws_checks(
            bucket=args.bucket,
            region=args.region,
            profile=args.profile,
            batch_app_id=args.batch_app_id,
            stream_app_id=args.stream_app_id,
        )
        out["live_aws"] = live
        ok = ok and live["passed"]
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
