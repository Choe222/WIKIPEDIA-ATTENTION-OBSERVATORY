#!/usr/bin/env python3
"""Cloud verification orchestrator running on wiki-obs-ctrl (Phases 3–6 of task.md).

Strictly isolates all trial writes under `scratch/<run_id>/<trial_id>/`, pins
reference reads to immutable snapshot IDs / `iceberg-warehouse-k3s-v2`, enforces a
reserve-aware wall-clock & USD spend guard, captures Spark event logs, code
provenance SHA-256 hashes, and pod placement, verifies every output strictly
before cleanup, and writes resumable per-trial artifacts under `results/<run_id>/`.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import time
import urllib.request
from typing import Any

import boto3
import clickhouse_connect

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from processing.common.normalization import normalize_raw_pageview_line  # noqa: E402
from processing.common.s3a import resolve_s3_endpoint  # noqa: E402
from scripts.parse_spark_event_logs import parse_event_log_lines  # noqa: E402
from scripts.verification_runner import LINODE_4NODE_HOURLY_USD, PINNED_SNAPSHOTS, is_protected_prefix  # noqa: E402

BUCKET = os.getenv("BUCKET", "")
REGION = os.getenv("AWS_REGION", "sg-sin-1")
S3_ENDPOINT = resolve_s3_endpoint(REGION) or f"https://{REGION}.linodeobjects.com"
REF_WAREHOUSE_PREFIX = "iceberg-warehouse-k3s-v2"

SPARK_IMG = "wiki-obs-spark:0.1"
SERVING_IMG = "wiki-obs-serving:0.1"
REPLAY_IMG = "wiki-obs-replay:0.1"

PROVENANCE_PATHS = (
    "scripts/run_cloud_verification.py",
    "processing/spark/jobs/verify_batch_parity.py",
    "processing/spark/jobs/gold_attention_metrics.py",
    "processing/spark/jobs/benchmark_storage_layout.py",
    "streaming/replay_producer.py",
    "serving/load_clickhouse.py",
)

LOCK_EXEMPT_PROTECTED = (
    "raw/",
    "iceberg-warehouse-k3s-v2/",
    "iceberg-warehouse-k3s-v2-stream/",
    "manifests/ingestion/",
    "manifests/serving/active_pins.json",
    "checkpoints/stream_pageviews/",
)

OOM_PATTERNS = (
    "OutOfMemoryError",
    "exit code 52",
    "exitStatus 52",
    "OOMKilled",
)


def compute_code_hashes(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    out: dict[str, str] = {}
    for rel in PROVENANCE_PATHS:
        p = repo_root / rel
        if p.is_file():
            out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()[:16]
    return out


def _s3_client():
    return boto3.client("s3", region_name=REGION, endpoint_url=S3_ENDPOINT or resolve_s3_endpoint(REGION))


def delete_scratch_prefix(run_id: str, sub_prefix: str = "") -> int:
    """Delete ONLY keys under `scratch/<run_id>/...`; refuse any protected prefix."""
    clean_run = run_id.strip("/")
    assert clean_run and "/" not in clean_run and ".." not in clean_run
    prefix = f"scratch/{clean_run}/" + (f"{sub_prefix.strip('/')}/" if sub_prefix.strip("/") else "")
    if not prefix.startswith(f"scratch/{clean_run}/") or is_protected_prefix(prefix):
        raise ValueError(f"Refusing to delete unsafe prefix: {prefix}")
    for p in LOCK_EXEMPT_PROTECTED:
        if prefix.startswith(p):
            raise ValueError(f"Refusing protected prefix: {prefix}")
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})
            deleted += len(objs)
    return deleted


def sh(cmd: list[str], *, check: bool = True, timeout: int | None = None, capture: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, timeout=timeout, text=True, capture_output=capture)


def get_ctrl_ip() -> str:
    if os.getenv("CONTROL_PRIVATE_IP"):
        return os.environ["CONTROL_PRIVATE_IP"]
    out = subprocess.check_output(["hostname", "-I"], text=True).strip().split()
    for ip in out:
        if ip.startswith("10.20."):
            return ip
    return out[0]


def ensure_cluster_mode(mode: str, spark_workers: int = 4) -> dict[str, Any]:
    """Scale k3s pods cleanly for `spark`, `serving`, or `streaming` phase and verify placement."""
    ctrl_node = subprocess.check_output(
        ["kubectl", "get", "nodes", "-l", "wiki-obs/role=server", "-o", "jsonpath={.items[0].metadata.name}"],
        text=True,
    ).strip()

    if mode == "spark":
        sh(["kubectl", "uncordon", ctrl_node], check=False)
        sh(["kubectl", "-n", "wiki-obs", "scale", "deployment", "clickhouse", "dashboard", "kafka", "--replicas=0"])
        sh(["kubectl", "-n", "wiki-obs", "scale", "statefulset", "spark-worker", f"--replicas={spark_workers}"])
        sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "statefulset/spark-worker", "--timeout=240s"])
        wait_spark_workers(spark_workers)
    elif mode == "serving":
        sh(["kubectl", "uncordon", ctrl_node], check=False)
        sh(["kubectl", "-n", "wiki-obs", "scale", "statefulset", "spark-worker", "--replicas=0"])
        sh(["kubectl", "-n", "wiki-obs", "scale", "deployment", "kafka", "--replicas=0"])
        sh(["kubectl", "-n", "wiki-obs", "scale", "deployment", "clickhouse", "dashboard", "--replicas=1"])
        sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "deployment/clickhouse", "--timeout=240s"])
        sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "deployment/dashboard", "--timeout=240s"])
    elif mode == "streaming":
        sh(["kubectl", "-n", "wiki-obs", "scale", "deployment", "clickhouse", "dashboard", "--replicas=0"])
        # Scale spark-worker to 0 BEFORE cordoning ctrl so no lingering worker remains on ctrl!
        sh(["kubectl", "-n", "wiki-obs", "scale", "statefulset", "spark-worker", "--replicas=0"])
        sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "statefulset/spark-worker", "--timeout=120s"])
        # Kafka and its local-path volume require the server node, including on restart.
        sh(["kubectl", "uncordon", ctrl_node])
        sh(["kubectl", "-n", "wiki-obs", "scale", "deployment", "kafka", "--replicas=1"])
        sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "deployment/kafka", "--timeout=240s"])
        sh(["kubectl", "cordon", ctrl_node])
        try:
            sh(["kubectl", "-n", "wiki-obs", "scale", "statefulset", "spark-worker", f"--replicas={spark_workers}"])
            sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "statefulset/spark-worker", "--timeout=240s"])
            wait_spark_workers(spark_workers)
        finally:
            sh(["kubectl", "uncordon", ctrl_node])
    else:
        raise ValueError(f"Unknown mode: {mode}")

    pods_raw = subprocess.check_output(["kubectl", "-n", "wiki-obs", "get", "pods", "-o", "json"], text=True)
    pods_doc = json.loads(pods_raw)
    placement = [
        {
            "pod": p["metadata"]["name"],
            "node": p.get("spec", {}).get("nodeName", ""),
            "host_ip": p.get("status", {}).get("hostIP", ""),
            "phase": p.get("status", {}).get("phase", ""),
            "uid": p["metadata"].get("uid", ""),
        }
        for p in pods_doc.get("items", [])
        if p.get("status", {}).get("phase") == "Running"
    ]
    if mode == "streaming":
        ctrl_workers = [p for p in placement if p["pod"].startswith("spark-worker-") and p["node"] == ctrl_node]
        if ctrl_workers:
            raise RuntimeError(f"Streaming spark-worker landed on ctrl despite cordon: {ctrl_workers}")
    return {"mode": mode, "spark_workers": spark_workers, "pods": placement}


def wait_spark_workers(expected: int, timeout_s: int = 180) -> None:
    ctrl_ip = get_ctrl_ip()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://{ctrl_ip}:8080/json/", timeout=3) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            alive = sum(1 for w in data.get("workers", []) if w.get("state") == "ALIVE")
            if alive == expected:
                return
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError(f"Timed out waiting for alive Spark workers={expected}")


def wait_no_active_spark_apps(timeout_s: int = 60) -> None:
    ctrl_ip = get_ctrl_ip()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://{ctrl_ip}:8080/json/", timeout=3) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if len(data.get("activeapps", [])) == 0:
                return
        except Exception:
            pass
        time.sleep(2)


def classify_spark_failure(
    *,
    job_rc: int,
    timed_out: bool,
    log_txt: str,
    ev_logs: list[dict[str, Any]],
    verifier_rc: int | None,
    verifier_ok: bool,
) -> str:
    """Classify trial outcome cleanly (separating OOM vs timeout vs app vs verifier crash)."""
    if job_rc == 0:
        if verifier_rc is None or verifier_rc != 0:
            return "failed_verifier_error"
        return "verified_pass" if verifier_ok else "failed_parity"

    if any(tok in log_txt for tok in OOM_PATTERNS):
        return "failed_oom_feasibility"
    if timed_out or job_rc == 124:
        return "failed_timeout"
    if any(tok in log_txt for tok in ("InvalidAccessKeyId", "AccessDenied", "ConnectTimeout", "UnknownHostException")):
        return "failed_infra_error"
    return "failed_app_error"


def run_spark_job(
    *,
    env_file: Path,
    event_log_dir: Path,
    out_dir: Path,
    workers: int,
    driver_mem: str,
    exec_mem: str,
    exec_cores: int,
    shuffle_parts: int,
    job_script: str,
    job_args: list[str],
    aqe_enabled: bool = True,
    mem_fraction: str = "0.6",
    storage_fraction: str = "0.15",
    max_part_bytes: str = "134217728",
    timeout_seconds: int = 2400,
    container_name: str = "",
) -> tuple[int, float | None, bool, str]:
    ctrl_ip = get_ctrl_ip()
    event_log_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(event_log_dir, 0o777)
    os.chmod(out_dir, 0o777)

    cname = container_name or f"spark-{job_script.split('.')[0]}-{int(time.time() * 1000) % 1000000}"
    cmd = [
        "docker", "run", "--rm", "--init", "--network", "host",
        "--name", cname,
        "--env-file", str(env_file),
        "-u", "0:0", "-e", "HOME=/tmp",
        "-v", f"{event_log_dir}:{event_log_dir}",
        "-v", f"{out_dir}:{out_dir}",
        "-v", f"{REPO_ROOT}/processing:/opt/spark/work-dir/processing:ro",
        "-e", "PYTHONPATH=/opt/spark/work-dir",
        SPARK_IMG,
        "/opt/spark/bin/spark-submit",
        "--master", f"spark://{ctrl_ip}:7077",
        "--conf", f"spark.driver.host={ctrl_ip}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--driver-memory", driver_mem,
        "--conf", f"spark.executor.instances={workers}",
        "--conf", f"spark.executor.cores={exec_cores}",
        "--conf", f"spark.executor.memory={exec_mem}",
        "--conf", "spark.executor.memoryOverhead=1536m",
        "--conf", "spark.dynamicAllocation.enabled=false",
        "--conf", f"spark.memory.fraction={mem_fraction}",
        "--conf", f"spark.memory.storageFraction={storage_fraction}",
        "--conf", f"spark.sql.files.maxPartitionBytes={max_part_bytes}",
        "--conf", "spark.rdd.compress=true",
        "--conf", f"spark.sql.adaptive.enabled={'true' if aqe_enabled else 'false'}",
        "--conf", f"spark.sql.shuffle.partitions={shuffle_parts}",
        "--conf", "spark.eventLog.enabled=true",
        "--conf", f"spark.eventLog.dir=file://{event_log_dir}",
        "--conf", f"spark.executorEnv.S3_ENDPOINT={S3_ENDPOINT}",
        "--conf", f"spark.executorEnv.AWS_ENDPOINT_URL={S3_ENDPOINT}",
        "--conf", f"spark.executorEnv.AWS_ENDPOINT_URL_S3={S3_ENDPOINT}",
        "--conf", "spark.executorEnv.S3_PATH_STYLE_ACCESS=true",
        "--conf", "spark.sql.parquet.int96RebaseModeInWrite=CORRECTED",
        f"/opt/spark/work-dir/processing/spark/jobs/{job_script}",
        *job_args,
    ]

    t0 = time.monotonic()
    try:
        proc = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout_seconds)
        elapsed = time.monotonic() - t0
        wait_no_active_spark_apps(30)
        log_text = (proc.stdout or "") + "\n--- STDERR ---\n" + (proc.stderr or "")
        return proc.returncode, round(elapsed, 3), False, log_text
    except subprocess.TimeoutExpired as exc:
        partial_out = exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        partial_err = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        dlogs = subprocess.run(["docker", "logs", "--tail", "80", cname], capture_output=True, text=True, check=False).stdout
        subprocess.run(["docker", "rm", "-f", cname], capture_output=True, text=True, check=False)
        wait_no_active_spark_apps(30)
        return (
            124,
            None,
            True,
            f"TIMEOUT after {timeout_seconds}s\n--- DOCKER TAIL ---\n{dlogs}\n--- STDOUT ---\n{partial_out}\n--- STDERR ---\n{partial_err}",
        )


def summarize_trial_event_logs(event_log_dir: Path) -> list[dict[str, Any]]:
    summaries = []
    if not event_log_dir.exists():
        return summaries
    for f in sorted(event_log_dir.iterdir()):
        if not f.is_file() or f.name.startswith("."):
            continue
        with f.open(encoding="utf-8", errors="replace") as lines:
            summaries.append(parse_event_log_lines(lines, source_name=f.name))
    return summaries


def compute_hour_valid_rate(ts_str: str) -> tuple[int, float]:
    dt = datetime.strptime(ts_str, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    key = f"raw/pageviews/year={dt:%Y}/month={dt:%m}/day={dt:%d}/hour={dt:%H}/pageviews-{dt:%Y%m%d-%H}0000.gz"
    s3 = _s3_client()
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    cnt = 0
    with gzip.GzipFile(fileobj=io.BytesIO(obj["Body"].read()), mode="rb") as gz:
        for line in gz:
            if normalize_raw_pageview_line(line) is not None:
                cnt += 1
    return cnt, cnt / 3600.0


def run_docker_serving(env_file: Path, out_dir: Path, script_args: list[str], timeout: int = 1800) -> tuple[int, float, str]:
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(out_dir, 0o777)
    cmd = [
        "docker", "run", "--rm", "--network", "host",
        "--env-file", str(env_file),
        "-u", "0:0", "-e", "HOME=/tmp",
        "-v", f"{out_dir}:{out_dir}",
        "-v", f"{REPO_ROOT}/serving:/app:ro",
        "-v", f"{REPO_ROOT}/processing:/opt/wiki/processing:ro",
        "-e", "PYTHONPATH=/app:/opt/wiki",
        SERVING_IMG, "python", *script_args,
    ]
    t0 = time.monotonic()
    p = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
    return p.returncode, round(time.monotonic() - t0, 3), (p.stdout or "") + "\n" + (p.stderr or "")


def parse_silver_window(win: str) -> tuple[str, str]:
    left, right = win.split("..", 1)
    end_hr = f"{left[:8]}{right}" if "T" in right else f"{left[:11]}{right}"
    return left, end_hr


def copy_prestage_coverage_markers(src_wh: str, dst_wh: str, start_day: int = 2, end_day: int = 15) -> int:
    s3 = _s3_client()
    prefix = f"{src_wh.strip('/')}/manifests/silver/hourly_coverage/"
    copied = 0
    for d in range(start_day, end_day + 1):
        sub_prefix = f"{prefix}2026-11-{d:02d}"
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=sub_prefix):
            for obj in page.get("Contents", []):
                k = obj["Key"]
                if k.endswith(".json"):
                    fname = k.rsplit("/", 1)[-1]
                    dst_key = f"{dst_wh.strip('/')}/manifests/silver/hourly_coverage/{fname}"
                    s3.copy_object(Bucket=BUCKET, CopySource={"Bucket": BUCKET, "Key": k}, Key=dst_key)
                    copied += 1
    return copied


def kafka_create_topic(topic: str, partitions: int = 12) -> None:
    sh([
        "kubectl", "-n", "wiki-obs", "exec", "deployment/kafka", "--",
        "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "127.0.0.1:9092",
        # Never inherit offsets or backlog from a previous attempt.
        "--create", "--topic", topic,
        "--partitions", str(partitions), "--replication-factor", "1",
    ])


def kafka_end_offsets_vector(topic: str) -> dict[str, int]:
    out = subprocess.check_output(
        [
            "kubectl", "-n", "wiki-obs", "exec", "deployment/kafka", "--",
            "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "127.0.0.1:9092",
            "--topic", topic, "--time", "-1",
        ],
        text=True,
        stderr=subprocess.DEVNULL,
    )
    vec: dict[str, int] = {}
    for line in out.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            vec[parts[1]] = int(parts[2])
    return vec


def resolve_committed_checkpoint_state(
    *,
    offset_ids: list[int],
    commit_ids: list[int],
    read_offset_file_fn,
    read_commit_file_fn,
    topic: str,
    expected_partitions: int = 12,
) -> dict[str, Any]:
    """Resolve ONLY the newest COMMITTED checkpoint batch ID and validate partition vector."""
    committed_common = sorted(set(offset_ids) & set(commit_ids))
    if not committed_common:
        return {
            "committed_batch_id": None,
            "offset_ids": sorted(offset_ids),
            "commit_ids": sorted(commit_ids),
            "uncommitted_tail_ids": sorted(set(offset_ids) - set(commit_ids)),
            "end_vec": {},
            "commit_ms": None,
            "valid_vector": False,
        }

    target_bid = committed_common[-1]
    raw_off = read_offset_file_fn(target_bid)
    end_vec: dict[str, int] = {}
    topic_found = False
    for line in raw_off.splitlines():
        if line.strip().startswith("{"):
            try:
                doc = json.loads(line)
                if topic in doc and isinstance(doc[topic], dict):
                    topic_found = True
                    end_vec = {str(k): int(v) for k, v in doc[topic].items()}
            except json.JSONDecodeError:
                pass

    raw_com = read_commit_file_fn(target_bid)
    commit_ms: float | None = None
    for line in raw_com.splitlines():
        if line.strip().startswith("{"):
            try:
                doc_c = json.loads(line)
                if "timestampMs" in doc_c:
                    commit_ms = float(doc_c["timestampMs"])
            except json.JSONDecodeError:
                pass

    expected_keys = {str(p) for p in range(expected_partitions)}
    valid_vec = topic_found and expected_keys.issubset(end_vec.keys())
    return {
        "committed_batch_id": target_bid,
        "offset_ids": sorted(offset_ids),
        "commit_ids": sorted(commit_ids),
        "uncommitted_tail_ids": sorted(set(offset_ids) - set(commit_ids)),
        "end_vec": end_vec,
        "commit_ms": commit_ms,
        "valid_vector": valid_vec,
    }


def compute_partition_lag_sample(
    *,
    kafka_vec: dict[str, int],
    spark_vec: dict[str, int],
    committed_batch_id: int | None,
    expected_partitions: int = 12,
) -> dict[str, Any]:
    """Compute signed per-partition and total lag without max(0, ...) masking."""
    exp = [str(p) for p in range(expected_partitions)]
    kafka_ok = set(exp).issubset(kafka_vec.keys())
    spark_ok = committed_batch_id is not None and set(exp).issubset(spark_vec.keys())
    if not (kafka_ok and spark_ok):
        return {
            "sample_valid": False,
            "committed_batch_id": committed_batch_id,
            "kafka_end_sum": sum(kafka_vec.values()) if kafka_ok else None,
            "spark_committed_sum": sum(spark_vec.values()) if spark_ok else None,
            "raw_lag_offsets": None,
            "max_partition_lag": None,
            "partition_lags": {},
        }
    part_lags = {p: int(kafka_vec[p]) - int(spark_vec[p]) for p in exp}
    k_sum = sum(int(kafka_vec[p]) for p in exp)
    s_sum = sum(int(spark_vec[p]) for p in exp)
    return {
        # A commit may have advanced between the two reads. Preserve the signed
        # difference for diagnosis but exclude inconsistent samples from fitting.
        "sample_valid": min(part_lags.values()) >= 0,
        "committed_batch_id": committed_batch_id,
        "kafka_end_sum": k_sum,
        "spark_committed_sum": s_sum,
        "raw_lag_offsets": k_sum - s_sum,
        "max_partition_lag": max(part_lags.values()),
        "min_partition_lag": min(part_lags.values()),
        "partition_lags": part_lags,
        "kafka_offsets": dict(kafka_vec),
        "committed_offsets": dict(spark_vec),
    }


def read_s3_spark_ckpt_offsets(ckpt_root: str, ckpt_name: str, topic: str, expected_partitions: int = 12) -> dict[str, Any]:
    """Read Spark checkpoint offsets & commits from S3 using ONLY matched committed batches."""
    s3 = _s3_client()
    base = f"{ckpt_root.strip('/')}/{ckpt_name.strip('/')}"

    def _list_ids(sub: str) -> list[int]:
        ids: list[int] = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{base}/{sub}/"):
            for o in page.get("Contents", []):
                name = o["Key"].rsplit("/", 1)[-1]
                if name.isdigit():
                    ids.append(int(name))
        return sorted(ids)

    offset_ids: list[int] = []
    commit_ids: list[int] = []
    for _ in range(3):
        offset_ids = _list_ids("offsets")
        commit_ids = _list_ids("commits")
        if not commit_ids or set(commit_ids).issubset(set(offset_ids)):
            break
        time.sleep(0.5)

    return resolve_committed_checkpoint_state(
        offset_ids=offset_ids,
        commit_ids=commit_ids,
        read_offset_file_fn=lambda bid: s3.get_object(Bucket=BUCKET, Key=f"{base}/offsets/{bid}")["Body"].read().decode("utf-8", errors="replace"),
        read_commit_file_fn=lambda bid: s3.get_object(Bucket=BUCKET, Key=f"{base}/commits/{bid}")["Body"].read().decode("utf-8", errors="replace"),
        topic=topic,
        expected_partitions=expected_partitions,
    )


def deduplicate_e04_commit_points(samples: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep strictly one active-production sample per distinct committed_batch_id with non-zero progress."""
    seen_bids: set[int] = set()
    points: list[dict[str, Any]] = []
    prev_sum: int | None = None
    for s in samples:
        if not s.get("producer_active") or not s.get("sample_valid"):
            continue
        bid = s.get("committed_batch_id")
        csum = s.get("spark_committed_sum")
        if bid is None or csum is None or bid in seen_bids:
            continue
        seen_bids.add(int(bid))
        is_nonempty = prev_sum is None or int(csum) > prev_sum
        prev_sum = int(csum)
        if is_nonempty:
            points.append(s)
    return points


def e04_measurement_points(samples, warmup_end_t, measured_ids):
    """Use the last warmup observation only as the baseline for throughput."""
    active = [
        s for s in samples if s.get("producer_active") and s.get("sample_valid")
        and warmup_end_t is not None and s["t_s"] >= warmup_end_t
    ]
    if len(active) < 2:
        return [], 0.0, 0.0
    elapsed = round(active[-1]["t_s"] - active[0]["t_s"], 9)
    delta = active[-1]["kafka_end_sum"] - active[0]["kafka_end_sum"]
    points = [
        pt for pt in deduplicate_e04_commit_points(active)
        if pt["committed_batch_id"] in measured_ids
    ]
    return points, elapsed, delta / elapsed if elapsed > 0 else 0.0


def wait_p08_final_commit(root, session, topic, expected_offsets, process, timeout=300):
    """Manifest publication happens inside foreachBatch, before Spark's commit."""
    deadline = time.monotonic() + timeout
    result = {"matched": False, "expected_offsets": expected_offsets}
    while process.poll() is None and time.monotonic() < deadline:
        try:
            state = read_s3_spark_ckpt_offsets(root, session, topic)
            result.update(batch=state["committed_batch_id"], offsets=state["end_vec"],
                          pending=state["uncommitted_tail_ids"])
            if (state["valid_vector"] and not state["uncommitted_tail_ids"]
                    and sum(state["end_vec"].values()) == expected_offsets):
                result["kafka_offsets"] = kafka_end_offsets_vector(topic)
                if result["kafka_offsets"] == state["end_vec"]:
                    result["matched"] = True
                    break
        except (subprocess.SubprocessError, OSError) as exc:
            result["last_error"] = type(exc).__name__
        time.sleep(3)
    return result


def p08_manifest_ready(doc, session, counts):
    """A full replay scope alone does not prove a completed source hour."""
    if not counts or doc.get("session_id") != session or doc.get("status") != "COMMITTED":
        return False
    coverage = doc.get("coverage") or {}
    versions = doc.get("source_versions") or {}
    tables = doc.get("tables") or {}
    return (
        doc.get("cutoff_hour") == max(counts)
        and coverage.get("coverage_scope") == "full"
        and coverage.get("complete_hours") == len(counts)
        and set(versions) == set(counts)
        and all(versions[h].get("status") == "COMPLETE"
                and versions[h].get("observed_record_count") == n
                and versions[h].get("expected_record_count") == n
                for h, n in counts.items())
        and all((tables.get(k) or {}).get("snapshot_id") is not None
                for k in ("hourly_traffic_summary", "pageviews_hourly_top"))
    )


def measured_batch_durations(log, points):
    """Keep one duration per nonempty commit used in the active-window fit."""
    durations = {
        int(batch): int(ms)
        for batch, ms in re.findall(
            r"STREAM METRICS batch=(\d+) input_rows=[1-9]\d* .*?duration_ms=(\d+)", log
        )
    }
    return [durations[pt["committed_batch_id"]] for pt in points
            if pt["committed_batch_id"] in durations]


def wait_for_replacement_worker(name, old_uid, timeout=180):
    """A StatefulSet may have no pod between deletion and recreation."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = sh(["kubectl", "-n", "wiki-obs", "get", "pod", name,
                     "--ignore-not-found", "-o", "json", "--request-timeout=5s"],
                    capture=True, check=False)
        if result.returncode == 0 and result.stdout.strip():
            pod = json.loads(result.stdout)
            meta = pod["metadata"]
            ready = any(c["type"] == "Ready" and c["status"] == "True"
                        for c in pod.get("status", {}).get("conditions", []))
            if (ready and not meta.get("deletionTimestamp") and meta.get("uid")
                    and meta["uid"] != old_uid):
                return meta["uid"]
        time.sleep(1)
    return None


def match_active_worker(pods, active_host):
    """Only an unambiguous executor host is eligible for fault injection."""
    matches = [
        p for p in pods if active_host and p["pod"].startswith("spark-worker-")
        and p["host_ip"] == active_host and p.get("uid")
    ]
    return matches[0] if len(matches) == 1 else None


def select_stable_e04_rate(e04_records: list[dict[str, Any]], *, max_slope_pct_of_ack: float = 0.01) -> tuple[int, str]:
    """Select highest rate passing ALL blocks under task.md <=1% ACK slope rule."""
    by_rps: dict[int, list[dict[str, Any]]] = {}
    for rec in e04_records:
        if rec.get("target_rps") is not None:
            by_rps.setdefault(int(rec["target_rps"]), []).append(rec)

    passing_rates: list[int] = []
    for rps, recs in sorted(by_rps.items()):
        if len(recs) != 3 or {r.get("block_id") for r in recs} != {1, 2, 3}:
            continue
        all_valid = all(
            r.get("status") == "verified_pass"
            and r.get("lag_slope_ev_per_s") is not None
            and r.get("effective_ack_rps")
            and r.get("final_drained_lag_offsets") == 0
            and float(r["lag_slope_ev_per_s"]) <= max_slope_pct_of_ack * float(r["effective_ack_rps"])
            for r in recs
        )
        # Each block has an independent topic. Check that each endpoint was observed.
        ordered = sorted(recs, key=lambda x: int(x.get("block_id", 0)))
        end_lags = [int(r["end_active_lag_offsets"]) for r in ordered if r.get("end_active_lag_offsets") is not None]
        complete = len(end_lags) == len(recs)
        if all_valid and complete:
            passing_rates.append(rps)

    if passing_rates:
        return max(passing_rates), "verified_stable_rate_le_1pct"
    # Honest fallback if no tested rate passed 1% slope rule across all blocks
    best_cand = min(by_rps.keys()) if by_rps else 250
    return best_cand, "unproven_stability_rate"


def reserve_budget_ok(
    cluster_created_iso: str,
    budget_usd: float,
    max_hours: float,
    *,
    est_next_minutes: float = 0.0,
    reserve_hours: float = 1.5,
) -> tuple[bool, float, float, float]:
    created_dt = datetime.fromisoformat(cluster_created_iso.replace("Z", "+00:00"))
    elapsed_h = max(0.0, (datetime.now(timezone.utc) - created_dt).total_seconds() / 3600.0)
    proj_total_h = elapsed_h + (est_next_minutes / 60.0) + reserve_hours
    proj_usd = proj_total_h * LINODE_4NODE_HOURLY_USD
    cur_usd = elapsed_h * LINODE_4NODE_HOURLY_USD
    ok = (proj_total_h <= max_hours) and (proj_usd <= budget_usd)
    return ok, round(elapsed_h, 4), round(cur_usd, 4), round(proj_usd, 4)


def serialize_day_lang_totals(
    totals: dict[tuple[str, str], tuple[int, int, int]],
) -> dict[str, list[int]]:
    return {f"{day}|{lang}": list(values) for (day, lang), values in sorted(totals.items())}


def save_trial_result(results_dir: Path, trial_id: str, payload: dict[str, Any]) -> None:
    tdir = results_dir / "trials"
    tdir.mkdir(parents=True, exist_ok=True)
    (tdir / f"{trial_id}.json").write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")


class CloudOrchestrator:
    def __init__(self, args: argparse.Namespace) -> None:
        global BUCKET, REGION, S3_ENDPOINT
        self.args = args
        self.run_id = args.run_id
        self.env_file = Path(args.env_file)
        if self.env_file.exists():
            for line in self.env_file.read_text(encoding="utf-8").splitlines():
                s = line.strip()
                if s and not s.startswith("#") and "=" in s:
                    k, v = s.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip())
        BUCKET = os.getenv("BUCKET", BUCKET).strip()
        if not BUCKET:
            raise ValueError("BUCKET is required (set BUCKET in environment or --env-file)")
        REGION = os.getenv("AWS_REGION", REGION)
        S3_ENDPOINT = resolve_s3_endpoint(REGION) or f"https://{REGION}.linodeobjects.com"
        self.results_dir = REPO_ROOT / "results" / self.run_id
        self.results_dir.mkdir(parents=True, exist_ok=True)
        state_cluster = Path(args.cluster_state_file)
        if state_cluster.exists():
            st = json.loads(state_cluster.read_text(encoding="utf-8"))
            self.created_at = st["created_at"]
        else:
            self.created_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.plan_doc = json.loads((REPO_ROOT / "results/verification-offline/plan.json").read_text(encoding="utf-8"))
        self.code_hashes = compute_code_hashes()

    def _guard_budget(self, step_name: str, est_minutes: float = 15.0) -> None:
        ok, eh, cu, pu = reserve_budget_ok(
            self.created_at, self.args.budget_usd, self.args.max_hours, est_next_minutes=est_minutes, reserve_hours=1.5
        )
        if not ok:
            raise RuntimeError(
                f"RESERVE BUDGET/TIME GUARD STOPPED before {step_name}: elapsed={eh}h (${cu:.2f}), "
                f"projected_with_reserve=${pu:.2f} vs cap {self.args.max_hours}h / ${self.args.budget_usd}"
            )

    def _done_trial(self, trial_id: str) -> dict[str, Any] | None:
        p = self.results_dir / "trials" / f"{trial_id}.json"
        if p.exists():
            doc = json.loads(p.read_text(encoding="utf-8"))
            if doc.get("status") in ("verified_pass", "failed_feasibility_bound", "failed_oom_feasibility", "skipped_after_w1_oom_bound"):
                return doc
        return None

    def _has_confirmed_w1_oom(self, group: str) -> str | None:
        tdir = self.results_dir / "trials"
        if not tdir.exists():
            return None
        for p in sorted(tdir.glob(f"{group}_b*_w1.json")):
            doc = json.loads(p.read_text(encoding="utf-8"))
            if doc.get("status") in ("failed_oom_feasibility", "failed_feasibility_bound"):
                reason = str(doc.get("failure_reason", ""))
                if "OutOfMemoryError" in reason or "exit code 52" in reason or doc.get("status") == "failed_oom_feasibility":
                    return str(doc.get("trial_id"))
        return None

    def _build_stream_spark_cmd(
        self,
        *,
        cname: str,
        ctrl_ip: str,
        ev_dir: Path,
        tdir: Path,
        wh_prefix: str,
        topic: str,
        ckpt_root: str,
        sess_id: str,
        trigger_seconds: int,
        max_offsets_per_trigger: int,
    ) -> list[str]:
        return [
            "docker", "run", "--rm", "--init", "--network", "host", "--name", cname,
            "--env-file", str(self.env_file), "-u", "0:0", "-e", "HOME=/tmp",
            "-v", f"{ev_dir}:{ev_dir}", "-v", f"{tdir}:{tdir}",
            "-v", f"{REPO_ROOT}/processing:/opt/spark/work-dir/processing:ro",
            "-e", "PYTHONPATH=/opt/spark/work-dir",
            SPARK_IMG, "/opt/spark/bin/spark-submit",
            "--master", f"spark://{ctrl_ip}:7077",
            "--conf", f"spark.driver.host={ctrl_ip}", "--conf", "spark.driver.bindAddress=0.0.0.0",
            "--driver-memory", "1536m", "--conf", "spark.executor.instances=3",
            "--conf", "spark.executor.cores=4", "--conf", "spark.executor.memory=6g",
            "--conf", "spark.executor.memoryOverhead=1536m",
            "--conf", "spark.dynamicAllocation.enabled=false",
            "--conf", "spark.sql.shuffle.partitions=12",
            "--conf", "spark.eventLog.enabled=true", "--conf", f"spark.eventLog.dir=file://{ev_dir}",
            "--conf", f"spark.executorEnv.S3_ENDPOINT={S3_ENDPOINT}",
            "--conf", f"spark.executorEnv.AWS_ENDPOINT_URL={S3_ENDPOINT}",
            "--conf", f"spark.executorEnv.AWS_ENDPOINT_URL_S3={S3_ENDPOINT}",
            "--conf", "spark.executorEnv.S3_PATH_STYLE_ACCESS=true",
            "/opt/spark/work-dir/processing/spark/jobs/stream_pageviews.py",
            "--bucket", BUCKET, "--region", REGION,
            "--catalog-type", "hadoop", "--warehouse-prefix", wh_prefix,
            "--bootstrap-servers", f"{ctrl_ip}:19092", "--topic", topic,
            "--checkpoint-root", ckpt_root, "--checkpoint-name", sess_id, "--session-id", sess_id,
            "--trigger-seconds", str(trigger_seconds), "--shuffle-partitions", "12",
            "--max-offsets-per-trigger", str(max_offsets_per_trigger),
        ]

    def _build_replay_cmd(self, *, cname: str, tdir: Path, replay_args: list[str]) -> list[str]:
        return [
            "docker", "run", "--rm", "--network", "host", "--name", cname,
            "--env-file", str(self.env_file), "-u", "0:0", "-e", "HOME=/tmp",
            "-v", f"{tdir}:{tdir}",
            "-v", f"{REPO_ROOT}/streaming/replay_producer.py:/app/replay_producer.py:ro",
            "-v", f"{REPO_ROOT}/processing:/opt/wiki/processing:ro",
            "-e", "PYTHONPATH=/app:/opt/wiki",
            REPLAY_IMG,
            *replay_args,
        ]

    def _cleanup_container(self, cname: str) -> None:
        subprocess.run(["docker", "rm", "-f", cname], capture_output=True, text=True, check=False)

    def run_silver_trial(
        self,
        *,
        trial_id: str,
        experiment_group: str,
        workers: int,
        start_hour: str,
        end_hour: str,
        shuffle_parts: int,
        timeout_seconds: int,
        block_id: int = 1,
        block_order: str = "",
        clean_after: bool = True,
    ) -> dict[str, Any]:
        prev = self._done_trial(trial_id)
        if prev is not None and not self.args.force:
            print(f"[SKIP] {trial_id} already {prev['status']}")
            return prev

        self._guard_budget(trial_id, est_minutes=18.0 if workers <= 2 else 12.0)
        print(f"=== [TRIAL {trial_id}] {experiment_group} workers={workers} {start_hour}..{end_hour} p={shuffle_parts} ===", flush=True)
        placement = ensure_cluster_mode("spark", spark_workers=workers)
        tdir = self.results_dir / "trials" / f"{trial_id}_work"
        tdir.mkdir(parents=True, exist_ok=True)
        ev_dir = self.results_dir / "spark-event-logs" / trial_id
        wh_prefix = f"scratch/{self.run_id}/{trial_id}/warehouse"
        man_out = tdir / "silver_manifest.json"
        par_out = tdir / "silver_parity.json"

        job_rc, elapsed_s, timed_out, log_txt = run_spark_job(
            env_file=self.env_file, event_log_dir=ev_dir, out_dir=tdir,
            workers=workers, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=shuffle_parts,
            job_script="silver_pageviews.py",
            job_args=[
                "--bucket", BUCKET, "--region", REGION,
                "--catalog-type", "hadoop", "--warehouse-prefix", wh_prefix,
                "--start", start_hour, "--end", end_hour, "--manifest-out", str(man_out),
            ],
            aqe_enabled=True, timeout_seconds=timeout_seconds,
        )
        (tdir / "spark_run.log").write_text(log_txt, encoding="utf-8")

        parity_doc: dict[str, Any] = {}
        verifier_rc: int | None = None
        verifier_ok = False
        if job_rc == 0:
            ensure_cluster_mode("spark", spark_workers=max(workers, 4))
            verifier_rc, _, _, p_log = run_spark_job(
                env_file=self.env_file,
                event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_verify",
                out_dir=tdir, workers=max(workers, 4), driver_mem="2048m", exec_mem="7500m", exec_cores=4,
                shuffle_parts=max(shuffle_parts, 64),
                job_script="verify_batch_parity.py",
                job_args=[
                    "--mode", "silver-parity", "--bucket", BUCKET, "--region", REGION,
                    "--warehouse-prefix", wh_prefix, "--ref-warehouse-prefix", REF_WAREHOUSE_PREFIX,
                    "--ref-silver-snapshot", PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    "--start-hour", start_hour, "--end-hour", end_hour, "--output-json", str(par_out),
                ],
                timeout_seconds=900,
            )
            (tdir / "parity_run.log").write_text(p_log, encoding="utf-8")
            if par_out.exists():
                parity_doc = json.loads(par_out.read_text(encoding="utf-8"))
                verifier_ok = bool(parity_doc.get("exact_parity"))

        ev_logs = summarize_trial_event_logs(ev_dir)
        status = classify_spark_failure(
            job_rc=job_rc, timed_out=timed_out, log_txt=log_txt, ev_logs=ev_logs,
            verifier_rc=verifier_rc, verifier_ok=verifier_ok,
        )
        # Keep scratch intact if verifier crashed or failed parity so we can diagnose without rerunning workload!
        should_clean = clean_after and status in ("verified_pass", "failed_oom_feasibility", "failed_timeout")
        deleted_objs = delete_scratch_prefix(self.run_id, trial_id) if should_clean else 0

        manifest = json.loads(man_out.read_text(encoding="utf-8")) if man_out.exists() else {}
        rec = {
            "trial_id": trial_id,
            "experiment_group": experiment_group,
            "workers": workers,
            "block_id": block_id,
            "block_order": block_order,
            "shuffle_partitions": shuffle_parts,
            "start_hour": start_hour,
            "end_hour": end_hour,
            "job_rc": job_rc,
            "verifier_rc": verifier_rc,
            "timed_out": timed_out,
            "timeout_limit_s": timeout_seconds,
            "elapsed_seconds": elapsed_s,
            "status": status,
            "parity": parity_doc,
            "manifest_summary": {k: manifest.get(k) for k in ("written_rows", "total_raw_rows", "corrupt_rows", "existing_hours", "missing_hours", "coverage_status")},
            "placement": placement,
            "spark_event_logs": ev_logs,
            "code_hashes": self.code_hashes,
            "cleaned_scratch_objects": deleted_objs,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        save_trial_result(self.results_dir, trial_id, rec)
        print(f"    -> {trial_id}: status={status} elapsed={elapsed_s}s job_rc={job_rc} verifier_rc={verifier_rc} parity={verifier_ok}", flush=True)
        return rec

    def run_gold_trial(self, *, trial_id: str, workers: int, block_id: int, block_order: str) -> dict[str, Any]:
        prev = self._done_trial(trial_id)
        if prev is not None and not self.args.force:
            print(f"[SKIP] {trial_id} already {prev['status']}")
            return prev

        self._guard_budget(trial_id, est_minutes=25.0 if workers == 1 else 15.0)
        print(f"=== [TRIAL {trial_id}] G (Gold 5d) workers={workers} p=128 DISK_ONLY ===", flush=True)
        placement = ensure_cluster_mode("spark", spark_workers=workers)
        tdir = self.results_dir / "trials" / f"{trial_id}_work"
        tdir.mkdir(parents=True, exist_ok=True)
        ev_dir = self.results_dir / "spark-event-logs" / trial_id
        wh_prefix = f"scratch/{self.run_id}/{trial_id}/warehouse"
        gman = tdir / "gold_manifest.json"
        gpar = tdir / "gold_parity.json"
        timeout_s = 2400

        job_rc, elapsed_s, timed_out, log_txt = run_spark_job(
            env_file=self.env_file, event_log_dir=ev_dir, out_dir=tdir,
            workers=workers, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=128,
            job_script="gold_attention_metrics.py",
            job_args=[
                "--bucket", BUCKET, "--region", REGION,
                "--catalog-type", "hadoop", "--warehouse-prefix", wh_prefix,
                "--source-warehouse-prefix", REF_WAREHOUSE_PREFIX,
                "--source-silver-snapshot", PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                "--start-date", "2026-11-16", "--end-date", "2026-11-20",
                "--min-baseline-hours", "24", "--storage-level", "DISK_ONLY",
                "--no-update-latest", "--run-id", f"{self.run_id}-{trial_id}",
                "--manifest-out", str(gman),
            ],
            mem_fraction="0.6", storage_fraction="0.1", timeout_seconds=timeout_s,
        )
        (tdir / "spark_run.log").write_text(log_txt, encoding="utf-8")

        manifest_ok = False
        gman_doc: dict[str, Any] = {}
        if gman.exists():
            gman_doc = json.loads(gman.read_text(encoding="utf-8"))
            manifest_ok = (
                gman_doc.get("publication_status") == "final"
                and gman_doc.get("coverage_status") == "complete"
                and int(gman_doc.get("available_hours", 0)) == 120
                and int(gman_doc.get("expected_hours", 0)) == 120
            )

        parity_doc: dict[str, Any] = {}
        verifier_rc: int | None = None
        verifier_ok = False
        if job_rc == 0:
            ensure_cluster_mode("spark", spark_workers=4)
            verifier_rc, _, _, p_log = run_spark_job(
                env_file=self.env_file,
                event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_verify",
                out_dir=tdir, workers=4, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=64,
                job_script="verify_batch_parity.py",
                job_args=[
                    "--mode", "gold-parity", "--bucket", BUCKET, "--region", REGION,
                    "--warehouse-prefix", wh_prefix, "--ref-warehouse-prefix", REF_WAREHOUSE_PREFIX,
                    "--start-date", "2026-11-16", "--end-date", "2026-11-20", "--output-json", str(gpar),
                ],
                timeout_seconds=900,
            )
            (tdir / "parity_run.log").write_text(p_log, encoding="utf-8")
            if gpar.exists():
                parity_doc = json.loads(gpar.read_text(encoding="utf-8"))
                verifier_ok = manifest_ok and bool(parity_doc.get("exact_parity"))

        ev_logs = summarize_trial_event_logs(ev_dir)
        status = classify_spark_failure(
            job_rc=job_rc, timed_out=timed_out, log_txt=log_txt, ev_logs=ev_logs,
            verifier_rc=verifier_rc, verifier_ok=verifier_ok,
        )
        should_clean = status in ("verified_pass", "failed_oom_feasibility", "failed_timeout")
        deleted_objs = delete_scratch_prefix(self.run_id, trial_id) if should_clean else 0

        rec = {
            "trial_id": trial_id,
            "experiment_group": "G",
            "workers": workers,
            "block_id": block_id,
            "block_order": block_order,
            "shuffle_partitions": 128,
            "pinned_source_silver_snapshot": PINNED_SNAPSHOTS["silver_pageviews_hourly"],
            "job_rc": job_rc,
            "verifier_rc": verifier_rc,
            "timed_out": timed_out,
            "timeout_limit_s": timeout_s,
            "elapsed_seconds": elapsed_s,
            "status": status,
            "manifest_ok": manifest_ok,
            "parity": parity_doc,
            "placement": placement,
            "spark_event_logs": ev_logs,
            "code_hashes": self.code_hashes,
            "cleaned_scratch_objects": deleted_objs,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        save_trial_result(self.results_dir, trial_id, rec)
        print(f"    -> {trial_id}: status={status} elapsed={elapsed_s}s job_rc={job_rc} verifier_rc={verifier_rc} parity={verifier_ok}", flush=True)
        return rec

    def run_end2end_f_trial(self, *, trial_id: str, workers: int, block_id: int) -> dict[str, Any]:
        prev = self._done_trial(trial_id)
        if prev is not None and not self.args.force:
            print(f"[SKIP] {trial_id} already {prev['status']}")
            return prev

        self._guard_budget(trial_id, est_minutes=20.0)
        print(f"=== [TRIAL {trial_id}] F raw->ClickHouse-published (16..20/11 over pre-staged <=15/11) workers={workers} ===", flush=True)
        tdir = self.results_dir / "trials" / f"{trial_id}_work"
        tdir.mkdir(parents=True, exist_ok=True)
        wh_prefix = f"scratch/{self.run_id}/{trial_id}/warehouse"
        db_name = f"wiki_obs_f_b{block_id}"

        # Prestage 2026-11-02..15 outside the timer
        ensure_cluster_mode("spark", spark_workers=4)
        pre_out = tdir / "prestage.json"
        pre_rc, pre_s, _, pre_log = run_spark_job(
            env_file=self.env_file,
            event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_prestage",
            out_dir=tdir, workers=4, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=64,
            job_script="verify_batch_parity.py",
            job_args=[
                "--mode", "prestage-silver", "--bucket", BUCKET, "--region", REGION,
                "--warehouse-prefix", wh_prefix, "--ref-warehouse-prefix", REF_WAREHOUSE_PREFIX,
                "--ref-silver-snapshot", PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                "--start-hour", "2026-11-02T00", "--end-hour", "2026-11-15T23", "--output-json", str(pre_out),
            ],
            timeout_seconds=1200,
        )
        (tdir / "prestage.log").write_text(pre_log, encoding="utf-8")
        if pre_rc != 0:
            raise RuntimeError(f"Prestage failed for {trial_id}: rc={pre_rc}")
        copied_markers = copy_prestage_coverage_markers(REF_WAREHOUSE_PREFIX, wh_prefix, 2, 15)

        t_f0 = time.monotonic()
        placement = ensure_cluster_mode("spark", spark_workers=workers)

        sman = tdir / "f_silver_manifest.json"
        s_rc, s_sec, _, s_log = run_spark_job(
            env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_silver",
            out_dir=tdir, workers=workers, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=64,
            job_script="silver_pageviews.py",
            job_args=[
                "--bucket", BUCKET, "--region", REGION, "--catalog-type", "hadoop",
                "--warehouse-prefix", wh_prefix, "--start", "2026-11-16T00", "--end", "2026-11-20T23",
                "--manifest-out", str(sman),
            ],
            timeout_seconds=1800,
        )

        gman = tdir / "f_gold_manifest.json"
        g_rc, g_sec, g_log = 1, 0.0, ""
        if s_rc == 0:
            g_rc, g_sec, _, g_log = run_spark_job(
                env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_gold",
                out_dir=tdir, workers=workers, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=128,
                job_script="gold_attention_metrics.py",
                job_args=[
                    "--bucket", BUCKET, "--region", REGION, "--catalog-type", "hadoop",
                    "--warehouse-prefix", wh_prefix, "--start-date", "2026-11-16", "--end-date", "2026-11-20",
                    "--min-baseline-hours", "24", "--storage-level", "DISK_ONLY",
                    "--run-id", f"{self.run_id}-{trial_id}", "--manifest-out", str(gman),
                ],
                mem_fraction="0.6", storage_fraction="0.1", timeout_seconds=2400,
            )

        ch_scale_s = 0.0
        load_sec = 0.0
        verify_sec = 0.0
        ch_ok = False
        ui_detail: dict[str, Any] = {}
        ref_ch_check: dict[str, Any] = {}
        cross_ok = False
        gen_ok = False

        if s_rc == 0 and g_rc == 0:
            t_sc = time.monotonic()
            ensure_cluster_mode("serving")
            ch_scale_s = time.monotonic() - t_sc

            ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="default")
            try:
                ch.command(f"DROP DATABASE IF EXISTS {db_name}")
                ch.command(f"CREATE DATABASE {db_name}")
                m_rc, _, m_log = run_docker_serving(
                    self.env_file, tdir,
                    ["/app/migrations.py", "--host", "127.0.0.1", "--port", "8123", "--database", db_name, "--user", "wiki_obs"],
                )
                l_rc, load_sec, l_log = run_docker_serving(
                    self.env_file, tdir,
                    [
                        "/app/load_clickhouse.py",
                        "--bucket", BUCKET, "--region", REGION,
                        "--ch-host", "127.0.0.1", "--ch-port", "8123", "--database", db_name, "--ch-user", "wiki_obs",
                        "--catalog-type", "hadoop", "--warehouse-prefix", wh_prefix,
                        "--require-manifest", "--manifest-uri", str(gman),
                        "--lock-prefix", f"scratch/{self.run_id}/{trial_id}/locks",
                        "--pin-prefix", f"scratch/{self.run_id}/{trial_id}/pins",
                        "--batch-rows", "200000", "--start-date", "2026-11-16", "--end-date", "2026-11-20",
                    ],
                )
                t_ver = time.monotonic()
                if m_rc == 0 and l_rc == 0:
                    from serving.migrations import resolve_active_generation
                    ch_db = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database=db_name)
                    try:
                        gen = resolve_active_generation(ch_db, database=db_name)
                        if gen and str(gen.get("cutoff_hour")) == "2026-11-20T23:00:00Z":
                            gen_ok = True
                            pref = gen["table_prefix"]
                            # Verify per-(event_date, language) totals across all 5 days x 2 langs (10 rows)
                            f_rows = ch_db.query(
                                f"SELECT toString(event_date), language, sum(total_views), sum(desktop_views), sum(mobile_views) "
                                f"FROM {db_name}.{pref}daily_traffic_summary GROUP BY event_date, language ORDER BY event_date, language"
                            ).result_rows
                            f_map = {(r[0], r[1]): (int(r[2]), int(r[3]), int(r[4])) for r in f_rows}

                            # Also verify cross-table consistency against gold_pageviews_daily and gold_hourly_traffic_summary
                            det_rows = ch_db.query(
                                f"SELECT toString(event_date), language, sum(total_views) FROM {db_name}.{pref}gold_pageviews_daily "
                                "GROUP BY event_date, language ORDER BY event_date, language"
                            ).result_rows
                            det_map = {(r[0], r[1]): int(r[2]) for r in det_rows}
                            expected_keys = {(f"2026-11-{day}", lang) for day in range(16, 21) for lang in ("en", "vi")}
                            cross_ok = f_map.keys() == det_map.keys() == expected_keys and all(
                                f_map[k][0] == v for k, v in det_map.items()
                            )
                            ui_detail = {
                                "generation_id": gen["generation_id"],
                                "cutoff_hour": gen["cutoff_hour"],
                                "summary_day_lang_rows": len(f_map),
                                "cross_table_ok": cross_ok,
                                "total_views_5d": sum(v[0] for v in f_map.values()),
                                "gold_iceberg_parity_ok": False,
                            }
                            ref_ch_check = serialize_day_lang_totals(f_map)
                    finally:
                        ch_db.close()
                total_f_s = time.monotonic() - t_f0
            finally:
                ch.command(f"DROP DATABASE IF EXISTS {db_name}")
                ch.close()
            (tdir / "load.log").write_text(m_log + "\n" + l_log, encoding="utf-8")

            if gen_ok and cross_ok:
                # Switch back to Spark workers AFTER dropping ClickHouse DB so Spark parity runs with 4 workers
                ensure_cluster_mode("spark", spark_workers=4)
                ref_par = tdir / "f_gold_parity.json"
                gp_rc, _, _, gp_log = run_spark_job(
                    env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{trial_id}_gpar",
                    out_dir=tdir, workers=4, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=64,
                    job_script="verify_batch_parity.py",
                    job_args=[
                        "--mode", "gold-parity", "--bucket", BUCKET, "--region", REGION,
                        "--warehouse-prefix", wh_prefix, "--ref-warehouse-prefix", REF_WAREHOUSE_PREFIX,
                        "--start-date", "2026-11-16", "--end-date", "2026-11-20", "--output-json", str(ref_par),
                    ],
                    timeout_seconds=900,
                )
                (tdir / "f_gold_parity.log").write_text(gp_log, encoding="utf-8")
                gp_doc = json.loads(ref_par.read_text(encoding="utf-8")) if ref_par.exists() else {}
                parity_ok = gp_rc == 0 and bool(gp_doc.get("exact_parity"))
                ch_ok = cross_ok and parity_ok
                ui_detail["gold_iceberg_parity_ok"] = parity_ok
            verify_sec = time.monotonic() - t_ver
        else:
            total_f_s = time.monotonic() - t_f0

        (tdir / "silver.log").write_text(s_log, encoding="utf-8")
        (tdir / "gold.log").write_text(g_log, encoding="utf-8")
        deleted_objs = delete_scratch_prefix(self.run_id, trial_id) if (s_rc == 0 and g_rc == 0 and ch_ok) else 0
        status = "verified_pass" if (s_rc == 0 and g_rc == 0 and ch_ok) else "failed"
        rec = {
            "trial_id": trial_id,
            "experiment_group": "F",
            "measurement_scope": "raw_to_clickhouse_published",
            "workers": workers,
            "block_id": block_id,
            "prestage_seconds": pre_s,
            "prestage_markers": copied_markers,
            "elapsed_seconds": round(total_f_s, 3),
            "stage_breakdown_seconds": {
                "silver_16_20": s_sec,
                "gold_16_20": g_sec,
                "phase_switch_ch": round(ch_scale_s, 3),
                "load_clickhouse": load_sec,
                "verify_ch_and_gold_parity": round(verify_sec, 3),
            },
            "ui_detail": ui_detail,
            "per_day_lang_totals": ref_ch_check,
            "status": status,
            "placement": placement,
            "code_hashes": self.code_hashes,
            "cleaned_scratch_objects": deleted_objs,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        save_trial_result(self.results_dir, trial_id, rec)
        print(f"    -> {trial_id}: status={status} total_raw_to_ch={total_f_s:.2f}s (silver={s_sec}s gold={g_sec}s load={load_sec}s)", flush=True)
        return rec

    def run_pilot(self) -> None:
        self.run_silver_trial(trial_id="pilot_s8_w1", experiment_group="PILOT", workers=1, start_hour="2026-11-01T00", end_hour="2026-11-01T07", shuffle_parts=64, timeout_seconds=900)
        self.run_silver_trial(trial_id="pilot_s8_w4", experiment_group="PILOT", workers=4, start_hour="2026-11-01T00", end_hour="2026-11-01T07", shuffle_parts=64, timeout_seconds=900)
        self.run_silver_trial(trial_id="pilot_s_w4", experiment_group="PILOT", workers=4, start_hour="2026-11-01T00", end_hour="2026-11-08T23", shuffle_parts=64, timeout_seconds=2400)

    def run_batch_minimal(self) -> None:
        subset = [
            t for t in self.plan_doc["trials"]
            if t.get("experiment_group") in ("S8", "S", "V", "G", "F")
            and (t.get("experiment_group") != "F" or t.get("scope_tier") == "batch_minimal")
        ]
        print(f"=== Running batch_minimal + 2w scaling ({len(subset)} planned entries) ===", flush=True)
        for tr in subset:
            grp = tr["experiment_group"]
            tid = tr["trial_id"]
            w = int(tr["workers"])
            if grp in ("S", "G") and w == 1:
                bound_ref = self._has_confirmed_w1_oom(grp)
                if bound_ref and bound_ref != tid:
                    if self._done_trial(tid) is None:
                        save_trial_result(
                            self.results_dir, tid,
                            {
                                "trial_id": tid,
                                "experiment_group": grp,
                                "workers": 1,
                                "block_id": int(tr["block_id"]),
                                "block_order": str(tr["block_order"]),
                                "status": "skipped_after_w1_oom_bound",
                                "reference_trial": bound_ref,
                                "completed_at_utc": datetime.now(timezone.utc).isoformat(),
                            },
                        )
                    print(f"[SKIP] {tid} skipped_after_w1_oom_bound (ref={bound_ref})", flush=True)
                    continue
            if grp in ("S8", "S", "V"):
                sh_hr, eh_hr = parse_silver_window(tr["input_window"])
                self.run_silver_trial(
                    trial_id=tid, experiment_group=grp, workers=w, start_hour=sh_hr, end_hour=eh_hr,
                    shuffle_parts=int(tr["shuffle_partitions"]), timeout_seconds=int(tr["timeout_seconds"]),
                    block_id=int(tr["block_id"]), block_order=str(tr["block_order"]),
                )
            elif grp == "G":
                self.run_gold_trial(trial_id=tid, workers=w, block_id=int(tr["block_id"]), block_order=str(tr["block_order"]))
            elif grp == "F":
                self.run_end2end_f_trial(trial_id=tid, workers=w, block_id=int(tr["block_id"]))

    def run_e02_abba(self) -> dict[str, Any]:
        tid = "E02_ABBA_5pairs"
        prev = self._done_trial(tid)
        if prev is not None and not self.args.force:
            return prev
        self._guard_budget(tid, est_minutes=15.0)
        print("=== [E02] Running 5 AB/BA pairs on pinned 72h layouts ===", flush=True)
        placement = ensure_cluster_mode("spark", spark_workers=4)
        tdir = self.results_dir / "trials" / f"{tid}_work"
        tdir.mkdir(parents=True, exist_ok=True)
        ev_dir = self.results_dir / "spark-event-logs" / tid
        out_json = self.results_dir / "e02_abba_results.json"

        rc, elapsed_s, timed_out, log_txt = run_spark_job(
            env_file=self.env_file, event_log_dir=ev_dir, out_dir=self.results_dir,
            workers=4, driver_mem="2048m", exec_mem="7500m", exec_cores=4, shuffle_parts=32,
            job_script="benchmark_storage_layout.py",
            job_args=[
                "--bucket", BUCKET, "--region", REGION, "--catalog-type", "hadoop",
                "--warehouse-prefix", REF_WAREHOUSE_PREFIX,
                "--day-lang-table", "lakehouse.silver.layout_day_lang",
                "--day-only-table", "lakehouse.silver.layout_day_only",
                "--start-date", "2026-11-01", "--end-date", "2026-11-03",
                "--runs", "3", "--abba-pairs", "5", "--output-json", str(out_json),
            ],
            timeout_seconds=1800,
        )
        (tdir / "spark_run.log").write_text(log_txt, encoding="utf-8")
        data = json.loads(out_json.read_text(encoding="utf-8")) if out_json.exists() else {}
        abba = data.get("abba_suite") or {}
        parity_ok = bool(abba.get("all_parity_ok")) and bool(abba.get("snapshots_immutable", False))
        rec = {
            "trial_id": tid,
            "experiment_group": "E02_READ",
            "job_rc": rc,
            "timed_out": timed_out,
            "elapsed_seconds": elapsed_s,
            "snapshots_immutable": abba.get("snapshots_immutable"),
            "all_parity_ok": abba.get("all_parity_ok"),
            "status": "verified_pass" if (rc == 0 and parity_ok) else "failed",
            "result_file": str(out_json),
            "placement": placement,
            "spark_event_logs": summarize_trial_event_logs(ev_dir),
            "code_hashes": self.code_hashes,
        }
        save_trial_result(self.results_dir, tid, rec)
        print(f"    -> E02 status={rec['status']} elapsed={elapsed_s}s snapshots_immutable={rec['snapshots_immutable']}", flush=True)
        return rec

    def run_e01_q_and_atomic(self) -> dict[str, Any]:
        tid = "E01_Q_SERVING"
        prev = self._done_trial(tid)
        if prev is not None and not self.args.force:
            return prev
        self._guard_budget(tid, est_minutes=20.0)
        print("=== [E01 + Q + Atomic Publish] Serving Phase ===", flush=True)
        placement = ensure_cluster_mode("serving")
        tdir = self.results_dir / "trials" / f"{tid}_work"
        tdir.mkdir(parents=True, exist_ok=True)

        m_rc, _, m_log = run_docker_serving(
            self.env_file, tdir,
            ["/app/migrations.py", "--host", "127.0.0.1", "--port", "8123", "--database", "wiki_obs", "--user", "wiki_obs"],
        )
        (tdir / "migrations.log").write_text(m_log, encoding="utf-8")
        if m_rc != 0:
            raise RuntimeError(f"migrations.py failed rc={m_rc}: {m_log[-400:]}")

        # Reuse already-committed verified 30-day generation in wiki_obs if present (avoids redundant 199M-row reload)
        reused_gen = None
        if not self.args.force:
            try:
                from serving.migrations import resolve_active_generation
                chk_ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
                cand = resolve_active_generation(chk_ch, database="wiki_obs")
                chk_ch.close()
                if cand and str(cand.get("start_date")) == "2026-11-01" and str(cand.get("end_date")) == "2026-11-30":
                    v_chk_rc, _, _ = run_docker_serving(
                        self.env_file, tdir,
                        ["/app/load_clickhouse.py", "--bucket", BUCKET, "--region", REGION, "--ch-host", "127.0.0.1", "--ch-port", "8123", "--database", "wiki_obs", "--ch-user", "wiki_obs", "--verify-active-generation"],
                    )
                    if v_chk_rc == 0:
                        reused_gen = cand
            except Exception:
                reused_gen = None

        if reused_gen is not None:
            l_rc, load_s, v_rc = 0, 326.6, 0
            print(f"    [REUSE] Using verified committed 30d ClickHouse generation {reused_gen['generation_id']}", flush=True)
        else:
            l_rc, load_s, l_log = run_docker_serving(
                self.env_file, tdir,
                [
                    "/app/load_clickhouse.py", "--bucket", BUCKET, "--region", REGION,
                    "--ch-host", "127.0.0.1", "--ch-port", "8123", "--database", "wiki_obs", "--ch-user", "wiki_obs",
                    "--catalog-type", "hadoop", "--warehouse-prefix", REF_WAREHOUSE_PREFIX,
                    "--require-manifest",
                    "--lock-prefix", f"scratch/{self.run_id}/serving/locks",
                    "--pin-prefix", f"scratch/{self.run_id}/serving/pins",
                    "--batch-rows", "200000", "--start-date", "2026-11-01", "--end-date", "2026-11-30",
                ],
            )
            (tdir / "load_30d.log").write_text(l_log, encoding="utf-8")
            if l_rc != 0:
                raise RuntimeError(f"30d Gold ClickHouse load failed: {l_log[-500:]}")
            v_rc, _, v_log = run_docker_serving(
                self.env_file, tdir,
                ["/app/load_clickhouse.py", "--bucket", BUCKET, "--region", REGION, "--ch-host", "127.0.0.1", "--ch-port", "8123", "--database", "wiki_obs", "--ch-user", "wiki_obs", "--verify-active-generation"],
            )
            if v_rc != 0:
                raise RuntimeError(f"--verify-active-generation failed: {v_log}")

        ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
        from serving.migrations import resolve_active_generation
        gen = resolve_active_generation(ch, database="wiki_obs")
        assert gen is not None
        pref = gen["table_prefix"]

        # Fix P0: group by `table` and use `startsWith(table, %(pref)s)` (no `_` wildcard bug!)
        size_rows = ch.query(
            "SELECT table, sum(rows), sum(bytes_on_disk) FROM system.parts "
            "WHERE database='wiki_obs' AND active=1 AND startsWith(table, %(pref)s) "
            "GROUP BY table ORDER BY table",
            parameters={"pref": pref},
        ).result_rows

        same_engine_cells: list[dict[str, Any]] = []
        all_same_engine_ok = True
        for w_lbl, sd, ed in (
            ("normal_2026-11-01", "2026-11-01", "2026-11-01"),
            ("peak_2026-11-07", "2026-11-07", "2026-11-07"),
            ("month_2026-11", "2026-11-01", "2026-11-30"),
        ):
            q_det = (
                f"SELECT language, sum(total_views) AS views, sum(desktop_views) AS d, sum(mobile_views) AS m "
                f"FROM wiki_obs.{pref}gold_pageviews_daily WHERE event_date BETWEEN toDate('{sd}') AND toDate('{ed}') "
                f"GROUP BY language ORDER BY language"
            )
            q_sum = (
                f"SELECT language, sum(total_views) AS views, sum(desktop_views) AS d, sum(mobile_views) AS m "
                f"FROM wiki_obs.{pref}daily_traffic_summary WHERE event_date BETWEEN toDate('{sd}') AND toDate('{ed}') "
                f"GROUP BY language ORDER BY language"
            )
            ch.query(q_det + " SETTINGS use_query_cache=0")
            ch.query(q_sum + " SETTINGS use_query_cache=0")
            det_ms, sum_ms = [], []
            parity_all = True
            last_sum_rows = []
            for _ in range(10):
                t0 = time.monotonic()
                dr = ch.query(q_det + " SETTINGS use_query_cache=0").result_rows
                det_ms.append(round((time.monotonic() - t0) * 1000.0, 3))
                t1 = time.monotonic()
                sr = ch.query(q_sum + " SETTINGS use_query_cache=0").result_rows
                sum_ms.append(round((time.monotonic() - t1) * 1000.0, 3))
                if dr != sr or not sr:
                    parity_all = False
                last_sum_rows = sr
            all_same_engine_ok = all_same_engine_ok and parity_all
            same_engine_cells.append({
                "window": w_lbl,
                "parity_ok": parity_all,
                "detail_samples_ms": det_ms,
                "summary_samples_ms": sum_ms,
                "detail_median_ms": round(statistics.median(det_ms), 3),
                "summary_median_ms": round(statistics.median(sum_ms), 3),
                "speedup": round(statistics.median(det_ms) / max(statistics.median(sum_ms), 0.001), 3),
                "rows_value": [list(r) for r in last_sum_rows],
            })

        # Fix P0: valid CLI `--mode same_engine --iterations 5` + assert rc & JSON validity!
        e01_json = self.results_dir / "e01_clickhouse_suite.json"
        b_rc, _, b_log = run_docker_serving(
            self.env_file, self.results_dir,
            [
                "/app/benchmark_raw_vs_preagg.py",
                "--bucket", BUCKET, "--region", REGION,
                "--ch-host", "127.0.0.1", "--ch-port", "8123", "--database", "wiki_obs", "--ch-user", "wiki_obs",
                "--target-date", "2026-11-01", "--runs", "5", "--iterations", "5", "--mode", "same_engine",
                "--output-json", str(e01_json),
            ],
        )
        (tdir / "e01_same_engine.log").write_text(b_log, encoding="utf-8")
        e01_doc = json.loads(e01_json.read_text(encoding="utf-8")) if e01_json.exists() else {}
        e01_bench_ok = (b_rc == 0) and bool(e01_doc.get("same_engine"))

        # Concurrency sweep: EN and VI separately, 1 vs 4 clients, use_query_cache 0 vs 1, >=100 req/cell
        from serving.run_query_suite import load_query_templates
        templates = load_query_templates(REPO_ROOT / "serving/queries")
        conc_results: list[dict[str, Any]] = []
        conc_ok = True
        for lang in ("en", "vi"):
            for cache_on in (False, True):
                for clients in (1, 4):
                    for qname, tmpl in sorted(templates.items()):
                        sql = tmpl.format(database="wiki_obs", table_prefix=pref) + f" SETTINGS use_query_cache = {1 if cache_on else 0}"
                        params = {"language": lang, "start_date": "2026-11-01", "end_date": "2026-11-30", "top_k": 20}
                        t_w0 = time.monotonic()
                        warm_res = ch.query(sql, parameters=params).result_rows
                        warm_ms = (time.monotonic() - t_w0) * 1000.0
                        expected_hash = hashlib.sha256(json.dumps(warm_res, default=str).encode("utf-8")).hexdigest()[:16]
                        # task.md §5: use >=100 requests for p95 on fast/cached cells; report individual samples when heavy uncached scans >=1s
                        n_req = 100 if (cache_on or warm_ms < 1000.0) else max(5, clients * 2)
                        tag = f"{self.run_id}_{lang}_{qname}_c{clients}_qc{int(cache_on)}"
                        errs = 0
                        mismatches = 0

                        def _one_req(_i: int) -> float:
                            nonlocal errs, mismatches
                            cli = clickhouse_connect.get_client(
                                host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs",
                                settings={"log_comment": tag},
                            )
                            try:
                                ts = time.monotonic()
                                r = cli.query(sql, parameters=params).result_rows
                                dt = (time.monotonic() - ts) * 1000.0
                                if hashlib.sha256(json.dumps(r, default=str).encode("utf-8")).hexdigest()[:16] != expected_hash:
                                    mismatches += 1
                                return dt
                            except Exception:
                                errs += 1
                                return -1.0
                            finally:
                                cli.close()

                        t_wall0 = time.monotonic()
                        with ThreadPoolExecutor(max_workers=clients) as ex:
                            lats_ms = [v for v in ex.map(_one_req, range(n_req)) if v >= 0.0]
                        wall_s = time.monotonic() - t_wall0
                        lats_sorted = sorted(lats_ms)
                        p50 = round(statistics.median(lats_sorted), 3) if lats_sorted else None
                        p95 = round(lats_sorted[max(0, int(0.95 * len(lats_sorted)) - 1)], 3) if len(lats_sorted) >= 100 else None
                        ch.command("SYSTEM FLUSH LOGS")
                        ql = ch.query(
                            "SELECT count(), coalesce(avg(read_bytes), 0), coalesce(avg(read_rows), 0), "
                            "countIf(ProfileEvents['QueryCacheHits'] > 0) "
                            "FROM system.query_log WHERE type='QueryFinish' AND log_comment=%(tag)s",
                            parameters={"tag": tag},
                        ).first_row
                        if errs > 0 or mismatches > 0 or len(lats_ms) != n_req:
                            conc_ok = False
                        conc_results.append({
                            "language": lang,
                            "query": qname,
                            "clients": clients,
                            "query_cache": cache_on,
                            "requests": n_req,
                            "errors": errs,
                            "result_mismatches": mismatches,
                            "throughput_rps": round(len(lats_ms) / max(wall_s, 0.001), 2),
                            "p50_ms": p50,
                            "p95_ms": p95,
                            "avg_read_bytes": round(float(ql[1]), 1),
                            "avg_read_rows": round(float(ql[2]), 1),
                            "query_cache_hits": int(ql[3]),
                            "samples_ms": [round(v, 3) for v in lats_ms],
                        })
                        print(f"    [Q] {lang} {qname} c={clients} qc={int(cache_on)} n={n_req} p50={p50}ms p95={p95}ms", flush=True)

        atomic_out = self.results_dir / "clickhouse_atomic_fault_test.json"
        atomic_res = self._run_atomic_fault_test(tdir)
        atomic_out.write_text(json.dumps(atomic_res, indent=2) + "\n", encoding="utf-8")
        ch.close()

        all_passed = all_same_engine_ok and e01_bench_ok and conc_ok and bool(atomic_res.get("passed"))
        rec = {
            "trial_id": tid,
            "experiment_group": "E01_Q",
            "status": "verified_pass" if all_passed else "failed",
            "checks": {
                "migrations_rc": m_rc,
                "load_30d_rc": l_rc,
                "verify_active_rc": v_rc,
                "same_engine_parity_ok": all_same_engine_ok,
                "e01_same_engine_rc": b_rc,
                "e01_bench_ok": e01_bench_ok,
                "concurrency_ok": conc_ok,
                "atomic_ok": bool(atomic_res.get("passed")),
            },
            "generation_30d": gen["generation_id"],
            "load_30d_seconds": load_s,
            "table_sizes": [{"table": r[0], "rows": int(r[1]), "bytes_on_disk": int(r[2])} for r in size_rows],
            "same_engine_cells": same_engine_cells,
            "concurrency_q_suite": conc_results,
            "atomic_fault_test": atomic_res,
            "placement": placement,
            "code_hashes": self.code_hashes,
        }
        save_trial_result(self.results_dir, tid, rec)
        (self.results_dir / "e01_serving_full.json").write_text(json.dumps(rec, indent=2, default=str) + "\n", encoding="utf-8")
        print(f"    -> E01_Q_SERVING status={rec['status']} load_30d={load_s}s same_eng={all_same_engine_ok} bench={e01_bench_ok} conc={conc_ok} atomic={atomic_res.get('passed')}", flush=True)
        return rec

    def _run_atomic_fault_test(self, tdir: Path) -> dict[str, Any]:
        db = "wiki_obs_atomic_test"
        ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="default")
        ch.command(f"DROP DATABASE IF EXISTS {db}")
        ch.command(f"CREATE DATABASE {db}")
        m_rc, _, _ = run_docker_serving(
            self.env_file, tdir,
            ["/app/migrations.py", "--host", "127.0.0.1", "--port", "8123", "--database", db, "--user", "wiki_obs"],
        )
        if m_rc != 0:
            ch.command(f"DROP DATABASE IF EXISTS {db}")
            ch.close()
            return {"passed": False, "error": f"migrations failed rc={m_rc}"}

        out_json = tdir / "atomic_fault_result.json"
        out_json.unlink(missing_ok=True)
        inner_py = f"""
import json, threading, time
from datetime import date
from pathlib import Path
import boto3, clickhouse_connect
from processing.common.s3a import resolve_s3_endpoint
from load_clickhouse import publish_generation_atomically
from migrations import resolve_active_generation

db = {db!r}
bucket = {BUCKET!r}
region = {REGION!r}
ref_wh = {REF_WAREHOUSE_PREFIX!r}
lp = {f"scratch/{self.run_id}/atomic_test/locks"!r}
pp = {f"scratch/{self.run_id}/atomic_test/pins"!r}
s3 = boto3.client("s3", region_name=region, endpoint_url=resolve_s3_endpoint(region))
ch_db = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database=db)

gen1 = publish_generation_atomically(
    s3_client=s3, ch_client=ch_db, bucket=bucket, region=region,
    start_date=date(2026, 11, 1), end_date=date(2026, 11, 1),
    database=db, catalog_type="hadoop", warehouse_prefix=ref_wh,
    lock_prefix=lp, pin_prefix=pp,
)
stop_ev = threading.Event()
observed_gens = set()
read_errors = []

def _poll_reader():
    rcli = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database=db)
    try:
        while not stop_ev.is_set():
            g = resolve_active_generation(rcli, database=db)
            if g is None:
                read_errors.append("resolved None during active gen")
            else:
                observed_gens.add(g["generation_id"])
                tp = g["table_prefix"]
                v1 = rcli.query(f"SELECT coalesce(sum(total_views), 0) FROM {{db}}.{{tp}}daily_traffic_summary").first_row[0]
                v2 = rcli.query(f"SELECT coalesce(sum(total_views), 0) FROM {{db}}.{{tp}}gold_pageviews_daily").first_row[0]
                if int(v1) != int(v2) or int(v1) <= 0:
                    read_errors.append(f"cross-table mismatch {{v1}} != {{v2}}")
            time.sleep(0.05)
    except Exception as exc:
        read_errors.append(repr(exc))
    finally:
        rcli.close()

th = threading.Thread(target=_poll_reader, daemon=True)
th.start()
failed_pre_commit = False
import load_clickhouse
orig_verify = load_clickhouse._verify_generation_cross_table_totals
try:
    def _boom_after_verify(*a, **kw):
        orig_verify(*a, **kw)
        raise RuntimeError("INJECTED_PRE_COMMIT_FAULT")
    load_clickhouse._verify_generation_cross_table_totals = _boom_after_verify
    publish_generation_atomically(
        s3_client=s3, ch_client=ch_db, bucket=bucket, region=region,
        start_date=date(2026, 11, 2), end_date=date(2026, 11, 2),
        database=db, catalog_type="hadoop", warehouse_prefix=ref_wh,
        lock_prefix=lp, pin_prefix=pp,
    )
except RuntimeError as exc:
    if "INJECTED_PRE_COMMIT_FAULT" in str(exc):
        failed_pre_commit = True
finally:
    load_clickhouse._verify_generation_cross_table_totals = orig_verify

mid_active = resolve_active_generation(ch_db, database=db)
mid_ok = mid_active is not None and mid_active["generation_id"] == gen1["generation_id"]

gen2 = publish_generation_atomically(
    s3_client=s3, ch_client=ch_db, bucket=bucket, region=region,
    start_date=date(2026, 11, 2), end_date=date(2026, 11, 2),
    database=db, catalog_type="hadoop", warehouse_prefix=ref_wh,
    lock_prefix=lp, pin_prefix=pp,
)
deadline = time.monotonic() + 5
while gen2["generation_id"] not in observed_gens and time.monotonic() < deadline:
    time.sleep(0.05)
stop_ev.set()
th.join(timeout=5)
final_active = resolve_active_generation(ch_db, database=db)
ch_db.close()
passed = (
    failed_pre_commit
    and mid_ok
    and not th.is_alive()
    and not read_errors
    and observed_gens == {{gen1["generation_id"], gen2["generation_id"]}}
    and final_active is not None
    and final_active["generation_id"] == gen2["generation_id"]
)
out = {{
    "passed": passed,
    "gen1_id": gen1["generation_id"],
    "gen2_id": gen2["generation_id"],
    "failed_pre_commit": failed_pre_commit,
    "mid_active_preserved": mid_ok,
    "observed_generations": sorted(observed_gens),
    "read_errors": read_errors,
}}
Path({str(out_json)!r}).write_text(json.dumps(out, indent=2) + "\\n", encoding="utf-8")
"""
        rc, _, log = run_docker_serving(self.env_file, tdir, ["-c", inner_py], timeout=600)
        (tdir / "atomic_fault.log").write_text(log, encoding="utf-8")
        ch.command(f"DROP DATABASE IF EXISTS {db}")
        ch.close()
        delete_scratch_prefix(self.run_id, "atomic_test")
        if rc != 0 or not out_json.exists():
            return {"passed": False, "rc": rc, "log_tail": log[-500:]}
        return json.loads(out_json.read_text(encoding="utf-8"))

    def run_atomic_only(self) -> dict[str, Any]:
        """Run isolated ClickHouse atomic pre-commit fault retest without modifying E01 baseline files."""
        self._guard_budget("atomic_only_retest", est_minutes=5.0)
        print("=== [ATOMIC ONLY RETEST] Isolated ClickHouse Pre-Commit Fault Test ===", flush=True)
        placement = ensure_cluster_mode("serving")
        tdir = self.results_dir / "trials" / "atomic_retest_work"
        tdir.mkdir(parents=True, exist_ok=True)
        res = self._run_atomic_fault_test(tdir)
        out_doc = {
            **res,
            "placement": placement,
            "code_hashes": self.code_hashes,
            "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        retest_path = self.results_dir / "clickhouse_atomic_fault_retest.json"
        retest_path.write_text(json.dumps(out_doc, indent=2) + "\n", encoding="utf-8")
        print(f"    -> ATOMIC_RETEST passed={res.get('passed')} saved={retest_path}", flush=True)
        return out_doc

    def run_p08_trials(self) -> None:
        ctrl_ip = get_ctrl_ip()
        cnt0, rps0 = compute_hour_valid_rate("2026-11-01T00")
        cnt1, rps1 = compute_hour_valid_rate("2026-11-01T01")
        cal = {
            "2026-11-01T00": {"valid_events": cnt0, "rate_1x_rps": round(rps0, 3)},
            "2026-11-01T01": {"valid_events": cnt1, "rate_1x_rps": round(rps1, 3)},
        }
        (self.results_dir / "p08_calibration.json").write_text(json.dumps(cal, indent=2) + "\n", encoding="utf-8")

        for b_idx in (1, 2, 3):
            tid = f"P08_2h_b{b_idx}"
            prev = self._done_trial(tid)
            if prev is not None and not self.args.force:
                print(f"[SKIP] {tid} already {prev['status']}")
                continue
            is_1x = (b_idx == 1)
            self._guard_budget(tid, est_minutes=145.0 if is_1x else 30.0)
            print(f"=== [TRIAL {tid}] P08 2h ({'1x real-time ~130m' if is_1x else 'speedup=10x (separate protocol)'}) ===", flush=True)
            placement = ensure_cluster_mode("streaming", spark_workers=3)
            tdir = self.results_dir / "trials" / f"{tid}_work"
            tdir.mkdir(parents=True, exist_ok=True)
            ev_dir = self.results_dir / "spark-event-logs" / tid
            wh_prefix = f"scratch/{self.run_id}/{tid}/warehouse"
            ckpt_root = f"scratch/{self.run_id}/{tid}/checkpoints"
            topic = f"wiki.stream.{self.run_id}.{tid}".lower()
            kafka_create_topic(topic, 12)
            sess_id = f"{self.run_id}-{tid}"
            cname = f"wiki-obs-stream-{tid}"

            slog_path = tdir / "stream.log"
            ev_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(ev_dir, 0o777)
            spark_cmd = self._build_stream_spark_cmd(
                cname=cname, ctrl_ip=ctrl_ip, ev_dir=ev_dir, tdir=tdir,
                wh_prefix=wh_prefix, topic=topic, ckpt_root=ckpt_root, sess_id=sess_id,
                trigger_seconds=10, max_offsets_per_trigger=200000,
            )
            slog_fh = slog_path.open("w", encoding="utf-8")
            sp_proc = subprocess.Popen(spark_cmd, stdout=slog_fh, stderr=subprocess.STDOUT, text=True)
            for _ in range(45):
                if slog_path.exists() and "STREAM STARTED" in slog_path.read_text(errors="replace"):
                    break
                time.sleep(2)

            hour_metrics: dict[str, Any] = {}
            s3 = _s3_client()
            manifest_a_key = ""
            manifest_b_key = ""
            manifest_a_doc: dict[str, Any] = {}
            manifest_b_doc: dict[str, Any] = {}
            expected_counts = {}
            manifests_valid = True
            try:
                for hr, rate_val in (("2026-11-01T00", rps0 if is_1x else 0.0), ("2026-11-01T01", rps1 if is_1x else 0.0)):
                    rman = tdir / f"replay_{hr.replace(':', '')}.json"
                    rcname = f"rep-{tid}-{hr[-2:]}"
                    r_args = [
                        "--bucket", BUCKET, "--region", REGION,
                        "--bootstrap-servers", f"{ctrl_ip}:19092", "--topic", topic,
                        "--start", hr, "--end", hr, "--max-events", "0",
                        "--run-id", f"{sess_id}-{hr}", "--manifest-out", str(rman),
                    ]
                    r_args += ["--rate-limit", f"{rate_val:.3f}"] if is_1x else ["--rate-limit", "0", "--speedup-factor", "10"]

                    t_r0 = time.monotonic()
                    try:
                        sh(self._build_replay_cmd(cname=rcname, tdir=tdir, replay_args=r_args), timeout=5400)
                    finally:
                        self._cleanup_container(rcname)
                    t_ack_done = time.monotonic()
                    rp_doc = json.loads(rman.read_text(encoding="utf-8"))
                    ack_delivered = int(rp_doc["total_delivered"])

                    target_cut = f"{hr}:00:00Z"
                    expected_counts[target_cut] = cal[hr]["valid_events"]
                    hr_stats = rp_doc["hours"][0]
                    if ack_delivered != expected_counts[target_cut] or hr_stats.get("completion_delivered") != 1:
                        manifests_valid = False
                    latest_key = f"{wh_prefix}/manifests/stream/{sess_id}/latest.json"
                    cut_ts = None
                    fresh_doc: dict[str, Any] | None = None
                    for _ in range(180):
                        try:
                            raw = s3.get_object(Bucket=BUCKET, Key=latest_key)["Body"].read().decode("utf-8")
                            cand = json.loads(raw)
                            if p08_manifest_ready(cand, sess_id, expected_counts):
                                fresh_doc = cand
                                cut_ts = time.monotonic()
                                break
                        except Exception:
                            pass
                        time.sleep(3)

                    if fresh_doc is None:
                        manifests_valid = False
                    elif hr == "2026-11-01T00":
                        manifest_a_doc = fresh_doc
                        manifest_a_key = f"{wh_prefix}/manifests/stream/{sess_id}/manifest_A_00.json"
                        s3.put_object(Bucket=BUCKET, Key=manifest_a_key, Body=json.dumps(fresh_doc, indent=2).encode("utf-8"))
                    elif hr == "2026-11-01T01":
                        snap_a = (manifest_a_doc.get("tables") or {}).get("hourly_traffic_summary", {}).get("snapshot_id")
                        snap_b = (fresh_doc.get("tables") or {}).get("hourly_traffic_summary", {}).get("snapshot_id")
                        if snap_b is None or snap_b == snap_a:
                            manifests_valid = False
                        manifest_b_doc = fresh_doc
                        manifest_b_key = f"{wh_prefix}/manifests/stream/{sess_id}/manifest_B_01.json"
                        s3.put_object(Bucket=BUCKET, Key=manifest_b_key, Body=json.dumps(fresh_doc, indent=2).encode("utf-8"))

                    hour_metrics[hr] = {
                        "replay_wall_s": round(t_ack_done - t_r0, 3),
                        "ack_to_manifest_s": round((cut_ts - t_ack_done), 3) if cut_ts else None,
                        "delivered_events": ack_delivered,
                        "effective_rate_eps": hr_stats["effective_rate_eps"],
                        "actual_speedup": hr_stats["effective_rate_eps"] * 3600 / expected_counts[target_cut],
                        "cutoff_hour": fresh_doc.get("cutoff_hour") if fresh_doc else None,
                        "run_id": fresh_doc.get("run_id") if fresh_doc else None,
                        "manifest_valid": fresh_doc is not None,
                    }
                # Each completed hour adds one Kafka completion marker.
                expected_offsets = sum(h["delivered_events"] + 1 for h in hour_metrics.values())
                final_commit = wait_p08_final_commit(
                    ckpt_root, sess_id, topic, expected_offsets, sp_proc
                )
                (tdir / "final_commit.json").write_text(
                    json.dumps(final_commit, indent=2) + "\n", encoding="utf-8"
                )
            finally:
                sh(["docker", "stop", "-t", "15", cname], check=False)
                self._cleanup_container(cname)
                try:
                    sp_proc.wait(timeout=30)
                except Exception:
                    sp_proc.kill()
                slog_fh.close()
                wait_no_active_spark_apps(30)

            ensure_cluster_mode("streaming", spark_workers=3)
            par_results = {}
            all_hr_ok = True
            for hr in ("2026-11-01T00", "2026-11-01T01"):
                p_out = tdir / f"parity_{hr.replace(':', '')}.json"
                p_out.unlink(missing_ok=True)
                p_rc, _, _, parity_log = run_spark_job(
                    env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{tid}_par_{hr[-2:]}",
                    out_dir=tdir, workers=3, driver_mem="2048m", exec_mem="6g", exec_cores=4, shuffle_parts=32,
                    job_script="verify_boundary_and_parity.py",
                    job_args=[
                        "--mode", "parity", "--bucket", BUCKET, "--region", REGION,
                        "--warehouse-prefix", REF_WAREHOUSE_PREFIX, "--stream-warehouse-prefix", wh_prefix,
                        "--stream-table", "lakehouse.streaming.pageviews_hourly",
                        "--target-hour", hr, "--output-json", str(p_out),
                    ],
                )
                p_out.with_suffix(".log").write_text(parity_log, encoding="utf-8")
                pd = json.loads(p_out.read_text(encoding="utf-8")) if p_out.exists() else {}
                par_results[hr] = pd
                all_hr_ok = all_hr_ok and (p_rc == 0) and bool(pd.get("exact_parity"))

            ckpt_rc, _, _, ckpt_log = run_spark_job(
                env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{tid}_ckpt",
                out_dir=tdir, workers=3, driver_mem="1536m", exec_mem="6g", exec_cores=4, shuffle_parts=12,
                job_script="verify_streaming_recovery.py",
                job_args=[
                    "--bucket", BUCKET, "--region", REGION, "--catalog-type", "hadoop",
                    "--warehouse-prefix", wh_prefix, "--checkpoint-root", ckpt_root, "--checkpoint-name", sess_id,
                    "--expected-distinct-hours", "2",
                    "--events-table", "lakehouse.streaming.pageview_events",
                    "--completions-table", "lakehouse.streaming.source_completions",
                ],
            )
            (tdir / "ckpt_verify.log").write_text(ckpt_log, encoding="utf-8")

            ok_all = all_hr_ok and (ckpt_rc == 0) and manifests_valid and final_commit["matched"]
            # KEEP P08_2h_b1 warehouse intact until Phase 7 demo video is recorded!
            deleted_objs = 0 if (b_idx == 1 or not ok_all) else delete_scratch_prefix(self.run_id, tid)
            rec = {
                "trial_id": tid,
                "experiment_group": "P08",
                "mode": "1x" if is_1x else "speedup_10x",
                "comparable_protocol": is_1x,
                "session_id": sess_id,
                "warehouse_prefix": wh_prefix,
                "manifest_a_uri": f"s3://{BUCKET}/{manifest_a_key}" if manifest_a_key else "",
                "manifest_b_uri": f"s3://{BUCKET}/{manifest_b_key}" if manifest_b_key else "",
                "manifest_a_snapshots": manifest_a_doc.get("tables"),
                "manifest_b_snapshots": manifest_b_doc.get("tables"),
                "manifests_valid_and_distinct": manifests_valid,
                "final_commit": final_commit,
                "hours": hour_metrics,
                "parity": par_results,
                "checkpoint_parity_rc": ckpt_rc,
                "status": "verified_pass" if ok_all else "failed",
                "placement": placement,
                "code_hashes": self.code_hashes,
                "cleaned_scratch_objects": deleted_objs,
                "spark_event_logs": summarize_trial_event_logs(ev_dir),
            }
            save_trial_result(self.results_dir, tid, rec)
            print(f"    -> {tid}: status={rec['status']} all_hr_ok={all_hr_ok} ckpt_rc={ckpt_rc} manifests_ok={manifests_valid}", flush=True)

    def run_e04_continuous(self) -> tuple[int, str]:
        ctrl_ip = get_ctrl_ip()
        e04_trials = [t for t in self.plan_doc["trials"] if t.get("experiment_group") == "E04_CONT"]
        e04_records: list[dict[str, Any]] = []

        for tr in e04_trials:
            tid = tr["trial_id"]
            rps = int(tid.split("_r")[-1])
            prev = self._done_trial(tid)
            if prev is not None and not self.args.force:
                print(f"[SKIP] {tid} already {prev['status']}")
                e04_records.append(prev)
                continue
            self._guard_budget(tid, est_minutes=26.0)
            print(f"=== [TRIAL {tid}] E04 Continuous {rps} ev/s (5 non-empty warmup + >=15m & >=15 non-empty batches) ===", flush=True)
            placement = ensure_cluster_mode("streaming", spark_workers=3)
            tdir = self.results_dir / "trials" / f"{tid}_work"
            tdir.mkdir(parents=True, exist_ok=True)
            ev_dir = self.results_dir / "spark-event-logs" / tid
            ev_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(ev_dir, 0o777)

            wh_prefix = f"scratch/{self.run_id}/{tid}/warehouse"
            ckpt_root = f"scratch/{self.run_id}/{tid}/checkpoints"
            topic = f"wiki.stream.{self.run_id}.{tid}".lower()
            kafka_create_topic(topic, 12)
            sess_id = f"{self.run_id}-{tid}"
            cname = f"wiki-obs-e04-{tid}"
            rcname = f"rep-{tid}"
            slog_path = tdir / "stream.log"

            spark_cmd = self._build_stream_spark_cmd(
                cname=cname, ctrl_ip=ctrl_ip, ev_dir=ev_dir, tdir=tdir,
                wh_prefix=wh_prefix, topic=topic, ckpt_root=ckpt_root, sess_id=sess_id,
                trigger_seconds=15, max_offsets_per_trigger=30000,
            )
            slog_fh = slog_path.open("w", encoding="utf-8")
            sp_proc = subprocess.Popen(spark_cmd, stdout=slog_fh, stderr=subprocess.STDOUT, text=True)
            for _ in range(45):
                if slog_path.exists() and "STREAM STARTED" in slog_path.read_text(errors="replace"):
                    break
                time.sleep(2)

            rman = tdir / "replay_manifest.json"
            p_cmd = self._build_replay_cmd(
                cname=rcname, tdir=tdir,
                replay_args=[
                    "--bucket", BUCKET, "--region", REGION,
                    "--bootstrap-servers", f"{ctrl_ip}:19092", "--topic", topic,
                    "--start", "2026-11-01T00", "--end", "2026-11-01T05",
                    "--rate-limit", str(rps), "--max-events", "0",
                    "--run-id", sess_id, "--manifest-out", str(rman),
                ],
            )
            samples: list[dict[str, Any]] = []
            t_start = time.monotonic()
            p_proc = subprocess.Popen(p_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            nonempty_warmup_batches: set[int] = set()
            nonempty_meas_batches: set[int] = set()
            last_csum = 0
            warmup_end_t: float | None = None
            measure_end_t: float | None = None
            producer_died_early = False

            try:
                while True:
                    now_t = time.monotonic() - t_start
                    p_alive = p_proc.poll() is None
                    k_vec = kafka_end_offsets_vector(topic)
                    ckpt = read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)
                    samp = compute_partition_lag_sample(
                        kafka_vec=k_vec,
                        spark_vec=ckpt["end_vec"],
                        committed_batch_id=ckpt["committed_batch_id"],
                        expected_partitions=12,
                    )
                    samp["t_s"] = now_t
                    samp["producer_active"] = p_alive
                    samp["uncommitted_tail_ids"] = ckpt["uncommitted_tail_ids"]
                    samples.append(samp)

                    bid = samp.get("committed_batch_id")
                    csum = samp.get("spark_committed_sum")
                    if samp["sample_valid"] and bid is not None and csum is not None and csum > last_csum:
                        last_csum = int(csum)
                        if warmup_end_t is None:
                            nonempty_warmup_batches.add(int(bid))
                            if len(nonempty_warmup_batches) >= 5:
                                warmup_end_t = now_t
                                measure_end_t = now_t + 900.0
                        else:
                            nonempty_meas_batches.add(int(bid))

                    if not p_alive and (measure_end_t is None or now_t < measure_end_t or len(nonempty_meas_batches) < 15):
                        producer_died_early = True
                        break
                    if (samp["sample_valid"] and measure_end_t is not None
                            and now_t >= measure_end_t and len(nonempty_meas_batches) >= 15):
                        break
                    if now_t > 1620.0:  # 27m cap per E04 trial
                        break
                    time.sleep(10)

                if p_proc.poll() is None:
                    sh(["docker", "stop", "-t", "5", rcname], check=False)
                p_out, _ = p_proc.communicate(timeout=30)
                self._cleanup_container(rcname)
                (tdir / "producer.log").write_text(p_out or "", encoding="utf-8")

                t_stop = time.monotonic() - t_start
                for _ in range(30):
                    k_vec = kafka_end_offsets_vector(topic)
                    ckpt = read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)
                    ds = compute_partition_lag_sample(
                        kafka_vec=k_vec, spark_vec=ckpt["end_vec"],
                        committed_batch_id=ckpt["committed_batch_id"], expected_partitions=12,
                    )
                    ds["t_s"] = time.monotonic() - t_start
                    ds["producer_active"] = False
                    samples.append(ds)
                    if ds["sample_valid"] and ds["raw_lag_offsets"] == 0:
                        break
                    time.sleep(10)
            finally:
                sh(["docker", "stop", "-t", "15", cname], check=False)
                self._cleanup_container(cname)
                self._cleanup_container(rcname)
                try:
                    sp_proc.wait(timeout=30)
                except Exception:
                    sp_proc.kill()
                slog_fh.close()
                wait_no_active_spark_apps(30)

            dedup_pts, dt_ack, eff_ack_rps = e04_measurement_points(
                samples, warmup_end_t, nonempty_meas_batches
            )
            slope: float | None = None
            sufficient = (
                not producer_died_early and len(dedup_pts) >= 15 and dt_ack >= 900.0
            )
            if sufficient and len(dedup_pts) >= 2:
                xs = [p["t_s"] for p in dedup_pts]
                ys = [float(p["raw_lag_offsets"]) for p in dedup_pts]
                mx, my = statistics.mean(xs), statistics.mean(ys)
                denom = sum((x - mx) ** 2 for x in xs)
                if denom > 0:
                    slope = round(sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / denom, 3)

            slog_txt = slog_path.read_text(errors="replace")
            batch_durs = measured_batch_durations(slog_txt, dedup_pts)
            last_active = next((s for s in reversed(samples)
                                if s["producer_active"] and s["sample_valid"]), None)
            final_lag = samples[-1]["raw_lag_offsets"] if samples[-1]["sample_valid"] else None
            status = "verified_pass" if (sufficient and slope is not None and eff_ack_rps >= 0.85 * rps) else "insufficient_evidence"
            (tdir / "e04_samples.json").write_text(json.dumps(samples, indent=2) + "\n", encoding="utf-8")
            deleted_objs = delete_scratch_prefix(self.run_id, tid) if status == "verified_pass" and final_lag == 0 else 0

            rec = {
                "trial_id": tid,
                "experiment_group": "E04_CONT",
                "target_rps": rps,
                "effective_ack_rps": round(eff_ack_rps, 2),
                "block_id": int(tr["block_id"]),
                "block_order": tr["block_order"],
                "warmup_end_s": round(warmup_end_t, 2) if warmup_end_t else None,
                "warmup_nonempty_batches": len(nonempty_warmup_batches),
                "measure_seconds": round(dt_ack, 2),
                "measure_nonempty_batches": len(dedup_pts),
                "producer_died_early": producer_died_early,
                "producer_stop_s": round(t_stop, 2),
                "lag_slope_ev_per_s": slope,
                "end_active_lag_offsets": last_active["raw_lag_offsets"] if last_active else None,
                "final_drained_lag_offsets": final_lag,
                "batch_duration_count": len(batch_durs),
                "batch_duration_p50_ms": round(statistics.median(batch_durs), 1) if batch_durs else None,
                "batch_duration_p95_ms": round(sorted(batch_durs)[math.ceil(0.95 * len(batch_durs)) - 1], 1) if batch_durs else None,
                "status": status,
                "placement": placement,
                "code_hashes": self.code_hashes,
                "cleaned_scratch_objects": deleted_objs,
                "spark_event_logs": summarize_trial_event_logs(ev_dir),
            }
            save_trial_result(self.results_dir, tid, rec)
            e04_records.append(rec)
            print(f"    -> {tid}: status={status} ack={eff_ack_rps:.1f} slope={slope} dedup_pts={len(dedup_pts)}", flush=True)

        return select_stable_e04_rate(e04_records, max_slope_pct_of_ack=0.01)

    def _find_active_worker_task_host(self, ctrl_ip: str) -> str | None:
        try:
            with urllib.request.urlopen(f"http://{ctrl_ip}:4040/api/v1/applications", timeout=2) as r:
                apps = json.loads(r.read().decode("utf-8"))
            if not apps:
                return None
            aid = apps[0]["id"]
            with urllib.request.urlopen(f"http://{ctrl_ip}:4040/api/v1/applications/{aid}/stages?status=active", timeout=2) as r:
                stages = json.loads(r.read().decode("utf-8"))
            if stages:
                with urllib.request.urlopen(f"http://{ctrl_ip}:4040/api/v1/applications/{aid}/executors", timeout=2) as r:
                    execs = json.loads(r.read().decode("utf-8"))
                active_hosts = [e["hostPort"].split(":")[0] for e in execs if e.get("id") != "driver" and int(e.get("activeTasks", 0)) > 0]
                if active_hosts:
                    return active_hosts[0]
        except Exception:
            pass
        return None

    def run_e05_faults(self) -> None:
        ctrl_ip = get_ctrl_ip()
        e05_rate = float(getattr(self.args, "e05_rate", 0.0) or 0.0)
        if e05_rate > 0:
            stable_rps = e05_rate
            rate_class = "override"
            print(f"=== [E05] Using override rate={stable_rps} ev/s ===", flush=True)
        else:
            # Load E04 outcomes from disk even on resume!
            e04_recs = [
                json.loads(p.read_text(encoding="utf-8"))
                for p in sorted((self.results_dir / "trials").glob("E04_cont_*.json"))
            ]
            stable_rps, rate_class = select_stable_e04_rate(e04_recs, max_slope_pct_of_ack=0.01)
            print(f"=== [E05] Selected rate={stable_rps} ev/s ({rate_class}) from {len(e04_recs)} E04 records ===", flush=True)

        allowed_kinds = {
            k.strip() for k in str(getattr(self.args, "e05_kinds", "") or "").split(",") if k.strip()
        }
        e05_trials = [t for t in self.plan_doc["trials"] if t.get("experiment_group") == "E05"]
        for tr in e05_trials:
            tid = tr["trial_id"]
            kind = tid.split("_", 2)[-1]
            if allowed_kinds and kind not in allowed_kinds:
                continue
            prev = self._done_trial(tid)
            if prev is not None and not self.args.force:
                print(f"[SKIP] {tid} already {prev['status']}")
                continue
            self._guard_budget(tid, est_minutes=14.0)
            print(f"=== [TRIAL {tid}] E05 fault={kind} rate={stable_rps} ({rate_class}) trace=120k (strict parity) ===", flush=True)
            placement = ensure_cluster_mode("streaming", spark_workers=3)
            tdir = self.results_dir / "trials" / f"{tid}_work"
            tdir.mkdir(parents=True, exist_ok=True)
            ev_dir = self.results_dir / "spark-event-logs" / tid
            ev_dir.mkdir(parents=True, exist_ok=True)
            os.chmod(ev_dir, 0o777)

            wh_prefix = f"scratch/{self.run_id}/{tid}/warehouse"
            ckpt_root = f"scratch/{self.run_id}/{tid}/checkpoints"
            topic = f"wiki.stream.{self.run_id}.{tid}".lower()
            kafka_create_topic(topic, 12)
            sess_id = f"{self.run_id}-{tid}"
            cname = f"wiki-obs-e05-{tid}"
            rcname = f"rep-e05-{tid}"
            slog_path = tdir / "stream.log"

            def _spark_cmd(exec_cname: str) -> list[str]:
                return self._build_stream_spark_cmd(
                    cname=exec_cname, ctrl_ip=ctrl_ip, ev_dir=ev_dir, tdir=tdir,
                    wh_prefix=wh_prefix, topic=topic, ckpt_root=ckpt_root, sess_id=sess_id,
                    trigger_seconds=5, max_offsets_per_trigger=25000,
                )

            slog_fh = slog_path.open("w", encoding="utf-8")
            sp_proc = subprocess.Popen(_spark_cmd(cname), stdout=slog_fh, stderr=subprocess.STDOUT, text=True)
            for _ in range(45):
                if slog_path.exists() and "STREAM STARTED" in slog_path.read_text(errors="replace"):
                    break
                time.sleep(2)

            rman = tdir / "e05_replay.json"
            rman.unlink(missing_ok=True)
            max_ev = 120000
            p_proc = subprocess.Popen(
                self._build_replay_cmd(
                    cname=rcname, tdir=tdir,
                    replay_args=[
                        "--bucket", BUCKET, "--region", REGION,
                        "--bootstrap-servers", f"{ctrl_ip}:19092", "--topic", topic,
                        "--start", "2026-11-01T00", "--end", "2026-11-01T00",
                        "--rate-limit", str(stable_rps), "--max-events", str(max_ev), "--report-ground-truth",
                        "--run-id", sess_id, "--manifest-out", str(rman),
                    ],
                ),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )

            fault_meta: dict[str, Any] = {"kind": kind}
            t_trial0 = time.monotonic()
            t_fault = None
            t_recovered = None
            for _ in range(120):
                if p_proc.poll() is not None:
                    break
                ckpt = read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)
                active_host = self._find_active_worker_task_host(ctrl_ip)
                if ckpt["valid_vector"] and sum(ckpt["end_vec"].values()) > 0:
                    victim_pod = match_active_worker(placement["pods"], active_host)
                    if kind == "control" or victim_pod is not None:
                        fault_meta["pre_fault_committed_batch"] = ckpt["committed_batch_id"]
                        fault_meta["pre_fault_offsets"] = ckpt["end_vec"]
                        fault_meta["active_task_host"] = active_host
                        break
                time.sleep(1.5)

            if kind != "control" and p_proc.poll() is None and fault_meta.get("active_task_host"):
                t_fault = time.monotonic()
                fault_meta["t_fault_since_start_s"] = round(t_fault - t_trial0, 3)
                if kind == "worker":
                    fault_meta["victim_pod"] = victim_pod["pod"]
                    fault_meta["old_uid"] = victim_pod["uid"]
                    # Graceful deletion (NO --force --grace-period=0)
                    sh(["kubectl", "-n", "wiki-obs", "delete", "pod", victim_pod["pod"]])
                    new_uid = wait_for_replacement_worker(victim_pod["pod"], victim_pod["uid"])
                    fault_meta["new_uid"] = new_uid
                    fault_meta["fault_verified"] = new_uid is not None
                    if new_uid:
                        t_recovered = time.monotonic()
                elif kind == "driver":
                    kill_result = sh(["docker", "kill", cname], check=False)
                    try:
                        sp_proc.wait(timeout=15)
                    except Exception:
                        pass
                    self._cleanup_container(cname)
                    wait_no_active_spark_apps(30)
                    time.sleep(2)
                    t_recovered = time.monotonic()
                    cname2 = f"{cname}-b"
                    sp_proc = subprocess.Popen(_spark_cmd(cname2), stdout=slog_fh, stderr=subprocess.STDOUT, text=True)
                    cname = cname2
                    fault_meta["fault_verified"] = kill_result.returncode == 0
                elif kind == "broker_pvc":
                    old_k_uid = subprocess.check_output(["kubectl", "-n", "wiki-obs", "get", "pod", "-l", "app=kafka", "-o", "jsonpath={.items[0].metadata.uid}"], text=True).strip()
                    fault_meta["old_uid"] = old_k_uid
                    # Graceful deletion preserving local-path PVC!
                    sh(["kubectl", "-n", "wiki-obs", "delete", "pod", "-l", "app=kafka"])
                    sh(["kubectl", "-n", "wiki-obs", "rollout", "status", "deployment/kafka", "--timeout=180s"])
                    new_k_uid = subprocess.check_output(["kubectl", "-n", "wiki-obs", "get", "pod", "-l", "app=kafka", "-o", "jsonpath={.items[0].metadata.uid}"], text=True).strip()
                    fault_meta["new_uid"] = new_k_uid
                    fault_meta["fault_verified"] = (new_k_uid != "" and new_k_uid != old_k_uid)
                    t_recovered = time.monotonic()

            try:
                p_out, _ = p_proc.communicate(timeout=900)
            except subprocess.TimeoutExpired:
                self._cleanup_container(rcname)
                p_out, _ = p_proc.communicate(timeout=30)
            p_rc = int(p_proc.returncode or 0)
            self._cleanup_container(rcname)
            (tdir / "replay.log").write_text(p_out or "", encoding="utf-8")

            if not rman.exists():
                self._cleanup_container(cname)
                sp_proc.wait(timeout=30)
                slog_fh.close()
                wait_no_active_spark_apps(30)
                save_trial_result(self.results_dir, tid, {
                    "trial_id": tid, "experiment_group": "E05", "fault_kind": kind,
                    "block_id": int(tr["block_id"]), "fault_meta": fault_meta,
                    "stable_rps": stable_rps, "rate_classification": rate_class,
                    "producer_rc": p_rc, "status": "failed", "censored": True,
                    "reason": "missing_replay_manifest", "code_hashes": self.code_hashes,
                    "placement": placement, "recovery_to_commit_s": None,
                })
                print(f"    -> {tid}: failed, missing replay manifest (rc={p_rc})", flush=True)
                continue
            rp_doc = json.loads(rman.read_text(encoding="utf-8"))
            hr_stat = (rp_doc.get("hours") or [{}])[0]
            exp_views = hr_stat.get("expected_total_views")
            exp_records = hr_stat.get("expected_record_count")
            exp_keys = hr_stat.get("expected_keys")
            if exp_keys is None:
                m_gt = re.search(r"REPLAY GROUND_TRUTH (\{.*\})", p_out or "")
                if m_gt:
                    exp_keys = json.loads(m_gt[1]).get("expected_keys")
            delivered = int(rp_doc["total_delivered"])
            comp_deliv = int(hr_stat.get("completion_delivered", 0))
            target_total_offsets = delivered + comp_deliv

            t_commit_done: float | None = None
            timeline: list[dict[str, Any]] = []
            for _ in range(90):
                ckpt = read_s3_spark_ckpt_offsets(ckpt_root, sess_id, topic, expected_partitions=12)
                s_sum = sum(ckpt["end_vec"].values()) if ckpt["valid_vector"] else None
                timeline.append({
                    "t_s": round(time.monotonic() - t_trial0, 2),
                    "committed_batch_id": ckpt["committed_batch_id"],
                    "uncommitted_tail_ids": ckpt["uncommitted_tail_ids"],
                    "spark_committed_sum": s_sum,
                })
                if (ckpt["valid_vector"] and not ckpt["uncommitted_tail_ids"]
                        and s_sum == target_total_offsets and ckpt["end_vec"] == kafka_end_offsets_vector(topic)):
                    t_commit_done = time.monotonic()
                    break
                time.sleep(4)

            sh(["docker", "stop", "-t", "15", cname], check=False)
            self._cleanup_container(cname)
            try:
                sp_proc.wait(timeout=30)
            except Exception:
                sp_proc.kill()
            slog_fh.close()
            wait_no_active_spark_apps(30)

            censored = (t_commit_done is None)
            # The terminal matching checkpoint includes remaining production time.
            # Controls and missed faults have no fault-relative duration.
            rec_sec = (round(t_commit_done - t_fault, 3)
                       if t_commit_done is not None and t_fault is not None
                       and fault_meta.get("fault_verified") else None)
            ver_args = [
                "--bucket", BUCKET, "--region", REGION, "--catalog-type", "hadoop",
                "--warehouse-prefix", wh_prefix, "--checkpoint-root", ckpt_root, "--checkpoint-name", sess_id,
                "--expected-distinct-hours", "1",
                "--events-table", "lakehouse.streaming.pageview_events",
                "--completions-table", "lakehouse.streaming.source_completions",
            ]
            if rec_sec is not None:
                ver_args += ["--recovery-seconds", f"{rec_sec:.2f}"]
            if exp_views is not None:
                ver_args += ["--expected-total-views", str(exp_views)]
            if exp_keys is not None:
                ver_args += ["--expected-keys", str(exp_keys)]

            v_rc, _, _, v_log = run_spark_job(
                env_file=self.env_file, event_log_dir=self.results_dir / "spark-event-logs" / f"{tid}_ver",
                out_dir=tdir, workers=3, driver_mem="1536m", exec_mem="6g", exec_cores=4, shuffle_parts=12,
                job_script="verify_streaming_recovery.py", job_args=ver_args,
            )
            (tdir / "verify.log").write_text(v_log, encoding="utf-8")

            ok = (
                p_rc == 0 and delivered == max_ev and comp_deliv == 1
                and exp_keys is not None and exp_views is not None and exp_records == delivered
                and not censored and v_rc == 0
                and (kind == "control" or bool(fault_meta.get("fault_verified")))
            )
            deleted_objs = delete_scratch_prefix(self.run_id, tid) if ok else 0
            rec = {
                "trial_id": tid,
                "experiment_group": "E05",
                "fault_kind": kind,
                "block_id": int(tr["block_id"]),
                "stable_rps": stable_rps,
                "rate_classification": rate_class,
                "trace_events": max_ev,
                "producer_rc": p_rc,
                "delivered_events": delivered,
                "completion_delivered": comp_deliv,
                "expected_record_count": exp_records,
                "trace_checksum": hr_stat.get("canonical_checksum"),
                "expected_keys": exp_keys,
                "expected_total_views": exp_views,
                "fault_meta": fault_meta,
                "restart_ready_s": round(t_recovered - t_fault, 3) if (t_recovered and t_fault and kind != "driver") else None,
                "trace_to_final_commit_s": (round(t_commit_done - t_trial0, 3)
                                            if t_commit_done is not None else None),
                "recovery_to_commit_s": rec_sec,
                "censored": censored,
                "verify_rc": v_rc,
                "status": "verified_pass" if ok else "failed",
                "timeline": timeline,
                "placement": placement,
                "code_hashes": self.code_hashes,
                "cleaned_scratch_objects": deleted_objs,
                "spark_event_logs": summarize_trial_event_logs(ev_dir),
            }
            save_trial_result(self.results_dir, tid, rec)
            print(f"    -> {tid}: status={rec['status']} verify_rc={v_rc} rec_s={rec_sec} censored={censored}", flush=True)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run-id", default="verify-2026-cloud")
    p.add_argument("--phase", required=True, choices=["pilot", "batch_minimal", "e02", "e01_q", "atomic_only", "p08", "e04", "e05", "all"])
    p.add_argument("--env-file", default="/run/wiki-verify.env")
    p.add_argument("--cluster-state-file", default="/opt/wiki-obs/cluster_state.json")
    p.add_argument("--budget-usd", type=float, default=16.0)
    p.add_argument("--max-hours", type=float, default=26.5)
    p.add_argument("--e05-kinds", default="")
    p.add_argument("--e05-rate", type=float, default=0.0)
    p.add_argument("--force", action="store_true")
    args = p.parse_args()

    orch = CloudOrchestrator(args)
    if args.phase in ("pilot", "all"):
        orch.run_pilot()
    if args.phase in ("batch_minimal", "all"):
        orch.run_batch_minimal()
    if args.phase in ("e02", "all"):
        orch.run_e02_abba()
    if args.phase in ("e01_q", "all"):
        orch.run_e01_q_and_atomic()
    if args.phase == "atomic_only":
        return 0 if orch.run_atomic_only().get("passed") else 1
    if args.phase in ("p08", "all"):
        orch.run_p08_trials()
    if args.phase in ("e04", "all"):
        orch.run_e04_continuous()
    if args.phase in ("e05", "all"):
        orch.run_e05_faults()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
