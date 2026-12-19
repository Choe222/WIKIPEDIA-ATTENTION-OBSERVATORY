#!/usr/bin/env python3
"""Standalone checkpoint-resume recovery retest for P08 trials without replaying Kafka producers.

Preserves original failed trial JSONs (`trials/P08_2h_b*.json`), resumes only the Spark
Structured Streaming consumer against preserved S3 checkpoints/warehouse and Kafka topic,
waits for pending final commits, and verifies `verify_streaming_recovery.py` + hour parity + manifests.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import scripts.run_cloud_verification as rcv  # noqa: E402


def _read_s3_json(s3: Any, bucket: str, key: str) -> dict[str, Any] | None:
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        return json.loads(raw)
    except Exception:
        return None


def checkpoint_caught_up(pre_kafka, post_kafka, post_ckpt, expected_offsets):
    return (
        set(pre_kafka) == {str(i) for i in range(12)}
        and sum(pre_kafka.values()) == expected_offsets
        and pre_kafka == post_kafka == post_ckpt.get("end_vec")
        and bool(post_ckpt.get("valid_vector"))
        and not post_ckpt.get("uncommitted_tail_ids")
    )


def retest_p08_trial(orch: rcv.CloudOrchestrator, tid: str) -> dict[str, Any]:
    results_dir = orch.results_dir
    orig_path = results_dir / "trials" / f"{tid}.json"
    if not orig_path.exists():
        return {"trial_id": tid, "passed": False, "error": f"missing original trial artifact {orig_path}"}

    orig = json.loads(orig_path.read_text(encoding="utf-8"))
    tag = tid.lower().split("_")[-1]
    out_path = results_dir / f"p08_{tag}_checkpoint_recovery_retest.json"

    if orig.get("status") == "verified_pass" and orig.get("checkpoint_parity_rc") == 0:
        doc = {
            "trial_id": tid,
            "original_status": orig.get("status"),
            "original_checkpoint_parity_rc": orig.get("checkpoint_parity_rc"),
            "retest_needed": False,
            "replayed_producer": False,
            "passed": True,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        out_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        return doc

    if int(orig.get("cleaned_scratch_objects", 0) or 0) != 0:
        doc = {
            "trial_id": tid,
            "retest_needed": True,
            "replayed_producer": False,
            "passed": False,
            "error": "original S3 scratch already cleaned; cannot resume checkpoint without replay",
            "cleaned_scratch_objects": orig.get("cleaned_scratch_objects"),
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        out_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        return doc

    wh_prefix = orig["warehouse_prefix"]
    sess_id = orig["session_id"]
    ckpt_root = f"scratch/{orch.run_id}/{tid}/checkpoints"
    topic = f"wiki.stream.{orch.run_id}.{tid}".lower()
    expected_offsets = sum(int(h["delivered_events"]) + 1 for h in orig["hours"].values())

    orch._guard_budget(f"{tid}_checkpoint_retest", est_minutes=12)
    pre_kafka = rcv.kafka_end_offsets_vector(topic)
    pre_ckpt = rcv.read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)
    if (sum(pre_kafka.values()) != expected_offsets or not pre_ckpt["valid_vector"]
            or set(pre_kafka) != {str(i) for i in range(12)}):
        doc = {
            "trial_id": tid,
            "retest_needed": True,
            "replayed_producer": False,
            "passed": False,
            "error": "Incomplete checkpoint or unexpected Kafka partition offsets before resume",
            "pre_resume_kafka_sum": sum(pre_kafka.values()),
            "expected_offsets": expected_offsets,
            "pre_resume_ckpt": pre_ckpt,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        out_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        return doc

    print(f"=== [P08 RECOVERY RETEST {tid}] pre_ckpt offsets={pre_ckpt.get('offset_ids', [])[-5:]} commits={pre_ckpt.get('commit_ids', [])[-5:]} ===", flush=True)
    before = results_dir / f"p08_{tag}_before_recovery.json"
    if not before.exists():
        before.write_text(json.dumps({"kafka": pre_kafka, "checkpoint": pre_ckpt}, indent=2) + "\n",
                          encoding="utf-8")
    placement = rcv.ensure_cluster_mode("streaming", spark_workers=3)
    rcv.wait_no_active_spark_apps(30)
    ctrl_ip = rcv.get_ctrl_ip()

    tdir = results_dir / "trials" / f"{tid}_retest_work"
    tdir.mkdir(parents=True, exist_ok=True)
    ev_dir = results_dir / "spark-event-logs" / f"{tid}_retest"
    ev_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(ev_dir, 0o777)

    cname = f"wiki-obs-stream-retest-{tid}"
    orch._cleanup_container(cname)
    slog_path = tdir / "stream_resume.log"
    spark_cmd = orch._build_stream_spark_cmd(
        cname=cname,
        ctrl_ip=ctrl_ip,
        ev_dir=ev_dir,
        tdir=tdir,
        wh_prefix=wh_prefix,
        topic=topic,
        ckpt_root=ckpt_root,
        sess_id=sess_id,
        trigger_seconds=10,
        max_offsets_per_trigger=200000,
    )
    slog_fh = slog_path.open("w", encoding="utf-8")
    sp_proc = subprocess.Popen(spark_cmd, stdout=slog_fh, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(45):
            if slog_path.exists() and "STREAM STARTED" in slog_path.read_text(errors="replace"):
                break
            time.sleep(2)
        final_commit = rcv.wait_p08_final_commit(ckpt_root, sess_id, topic, expected_offsets, sp_proc, timeout=300)
    finally:
        rcv.sh(["docker", "stop", "-t", "15", cname], check=False)
        orch._cleanup_container(cname)
        try:
            sp_proc.wait(timeout=30)
        except Exception:
            sp_proc.kill()
        slog_fh.close()
        rcv.wait_no_active_spark_apps(30)

    post_kafka = rcv.kafka_end_offsets_vector(topic)
    post_ckpt = rcv.read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)

    rcv.ensure_cluster_mode("streaming", spark_workers=3)
    ckpt_rc, _, _, ckpt_log = rcv.run_spark_job(
        env_file=orch.env_file,
        event_log_dir=results_dir / "spark-event-logs" / f"{tid}_retest_ckpt",
        out_dir=tdir,
        workers=3,
        driver_mem="1536m",
        exec_mem="6g",
        exec_cores=4,
        shuffle_parts=12,
        job_script="verify_streaming_recovery.py",
        job_args=[
            "--bucket", rcv.BUCKET,
            "--region", rcv.REGION,
            "--catalog-type", "hadoop",
            "--warehouse-prefix", wh_prefix,
            "--checkpoint-root", ckpt_root,
            "--checkpoint-name", sess_id,
            "--expected-distinct-hours", "2",
            "--events-table", "lakehouse.streaming.pageview_events",
            "--completions-table", "lakehouse.streaming.source_completions",
        ],
    )
    (tdir / "ckpt_verify_retest.log").write_text(ckpt_log, encoding="utf-8")

    par_results: dict[str, Any] = {}
    all_hr_ok = True
    for hr in ("2026-11-01T00", "2026-11-01T01"):
        p_out = tdir / f"parity_{hr.replace(':', '')}.json"
        p_out.unlink(missing_ok=True)
        p_rc, _, _, parity_log = rcv.run_spark_job(
            env_file=orch.env_file,
            event_log_dir=results_dir / "spark-event-logs" / f"{tid}_retest_par_{hr[-2:]}",
            out_dir=tdir,
            workers=3,
            driver_mem="2048m",
            exec_mem="6g",
            exec_cores=4,
            shuffle_parts=32,
            job_script="verify_boundary_and_parity.py",
            job_args=[
                "--mode", "parity",
                "--bucket", rcv.BUCKET,
                "--region", rcv.REGION,
                "--warehouse-prefix", rcv.REF_WAREHOUSE_PREFIX,
                "--stream-warehouse-prefix", wh_prefix,
                "--stream-table", "lakehouse.streaming.pageviews_hourly",
                "--target-hour", hr,
                "--output-json", str(p_out),
            ],
        )
        p_out.with_suffix(".log").write_text(parity_log, encoding="utf-8")
        pd = json.loads(p_out.read_text(encoding="utf-8")) if p_out.exists() else {}
        par_results[hr] = pd
        all_hr_ok = (
            all_hr_ok
            and (p_rc == 0)
            and bool(pd.get("exact_parity"))
            and int(pd.get("duplicate_stream_keys", -1)) == 0
        )

    s3 = rcv._s3_client()
    man_a_key = f"{wh_prefix}/manifests/stream/{sess_id}/manifest_A_00.json"
    man_b_key = f"{wh_prefix}/manifests/stream/{sess_id}/manifest_B_01.json"
    man_a_doc = _read_s3_json(s3, rcv.BUCKET, man_a_key)
    man_b_doc = _read_s3_json(s3, rcv.BUCKET, man_b_key)
    snap_a = ((man_a_doc or {}).get("tables") or {}).get("hourly_traffic_summary", {}).get("snapshot_id")
    snap_b = ((man_b_doc or {}).get("tables") or {}).get("hourly_traffic_summary", {}).get("snapshot_id")
    counts = {f"{hr}:00:00Z": int(h["delivered_events"]) for hr, h in orig["hours"].items()}
    manifests_ok = (
        man_a_doc is not None
        and man_b_doc is not None
        and rcv.p08_manifest_ready(man_a_doc, sess_id, {min(counts): counts[min(counts)]})
        and rcv.p08_manifest_ready(man_b_doc, sess_id, counts)
        and man_a_doc.get("status") == "COMMITTED"
        and man_b_doc.get("status") == "COMMITTED"
        and man_a_doc.get("cutoff_hour") == "2026-11-01T00:00:00Z"
        and man_b_doc.get("cutoff_hour") == "2026-11-01T01:00:00Z"
        and snap_a is not None
        and snap_b is not None
        and snap_a != snap_b
        and man_a_doc.get("tables") == orig.get("manifest_a_snapshots")
        and man_b_doc.get("tables") == orig.get("manifest_b_snapshots")
    )

    passed = (
        bool(final_commit.get("matched"))
        and checkpoint_caught_up(pre_kafka, post_kafka, post_ckpt, expected_offsets)
        and ckpt_rc == 0
        and all_hr_ok
        and manifests_ok
    )
    doc = {
        "trial_id": tid,
        "original_status": orig.get("status"),
        "original_checkpoint_parity_rc": orig.get("checkpoint_parity_rc"),
        "retest_needed": True,
        "replayed_producer": False,
        "expected_offsets": expected_offsets,
        "pre_resume_kafka_sum": sum(pre_kafka.values()),
        "pre_resume_ckpt": pre_ckpt,
        "final_commit": final_commit,
        "post_resume_kafka_sum": sum(post_kafka.values()),
        "post_resume_kafka_offsets": post_kafka,
        "post_resume_ckpt": post_ckpt,
        "checkpoint_parity_rc": ckpt_rc,
        "parity": par_results,
        "all_hours_exact_parity": all_hr_ok,
        "manifests_valid_and_distinct": manifests_ok,
        "passed": passed,
        "placement": placement,
        "code_hashes": rcv.compute_code_hashes(),
        "cleaned_scratch_objects": 0,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    out_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    print(f"    -> RETEST {tid}: passed={passed} ckpt_rc={ckpt_rc} all_hr_ok={all_hr_ok} manifests_ok={manifests_ok} matched={final_commit.get('matched')}", flush=True)
    return doc


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="verify-2026-cloud")
    p.add_argument("--env-file", default="/run/wiki-verify.env")
    p.add_argument("--cluster-state-file", default="/opt/wiki-obs/cluster_state.json")
    p.add_argument("--budget-usd", type=float, default=16.0)
    p.add_argument("--max-hours", type=float, default=26.5)
    p.add_argument("--trials", nargs="*", default=["P08_2h_b1", "P08_2h_b2", "P08_2h_b3"])
    args = p.parse_args()

    orch = rcv.CloudOrchestrator(args)
    results = [retest_p08_trial(orch, tid) for tid in args.trials]
    summary = {
        "run_id": args.run_id,
        "replayed_producer": False,
        "all_passed": all(r.get("passed") for r in results),
        "results": {r["trial_id"]: {"passed": r.get("passed"), "retest_needed": r.get("retest_needed"), "checkpoint_parity_rc": r.get("checkpoint_parity_rc")} for r in results},
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    (orch.results_dir / "p08_checkpoint_recovery_retests.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return 0 if summary["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
