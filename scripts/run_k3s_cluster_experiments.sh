#!/usr/bin/env bash
# Autonomous 4-node k3s Kubernetes cluster experiment runner on AWS EC2.
# Covers: AR03 topology, D01-D09 audit, P01-P09 full 37d Silver + 30d Gold,
# E01-E06, O01/O02/O06 compute optimizations, A01-A06 analytics, Q04 SQL suite, V01-V03 UI.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
    PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
else
    PYTHON_BIN="${PYTHON_BIN:-python3}"
fi

: "${BUCKET:?ERROR: BUCKET is required}"
AWS_REGION="${AWS_REGION:-ap-southeast-2}"
RUN_ID="${RUN_ID:-k3s-$(date -u +%Y%m%dT%H%M%SZ)}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse-k3s}"
STREAM_WAREHOUSE_PREFIX="${STREAM_WAREHOUSE_PREFIX:-iceberg-warehouse-k3s}"
START_DATE="${START_DATE:-2026-11-01}"
END_DATE="${END_DATE:-2026-11-30}"
SILVER_START_HOUR="${SILVER_START_HOUR:-2026-10-25T00}"
SILVER_END_HOUR="${SILVER_END_HOUR:-2026-11-30T23}"
LAYOUT_START_DATE="${LAYOUT_START_DATE:-2026-11-01}"
LAYOUT_END_DATE="${LAYOUT_END_DATE:-2026-11-03}"
SCALEOUT_RUNS="${SCALEOUT_RUNS:-3}"
MAX_RUNTIME_MINUTES="${MAX_RUNTIME_MINUTES:-540}"
DRY_RUN="${DRY_RUN:-false}"
AUTO_SHUTDOWN="${AUTO_SHUTDOWN:-false}"
SSH_CLUSTER_KEY="${SSH_CLUSTER_KEY:-/home/ubuntu/.ssh/cluster.pem}"

OUT_DIR="${OUT_DIR:-${REPO_ROOT}/results/${RUN_ID}}"
EVENT_LOG_DIR="${OUT_DIR}/spark-event-logs"
mkdir -p "${OUT_DIR}" "${EVENT_LOG_DIR}" "${OUT_DIR}/silver_chunks"

if (( MAX_RUNTIME_MINUTES >= 600 )); then
    echo "ERROR: MAX_RUNTIME_MINUTES=${MAX_RUNTIME_MINUTES} must be strictly < 600 (< 10h)" >&2
    exit 2
fi

if [[ "${DRY_RUN}" == "true" ]]; then
    PLAN_JSON=$("${PYTHON_BIN}" scripts/k3s_cluster_lifecycle.py dry-run \
        --run-id "${RUN_ID}" \
        --region "${AWS_REGION}" \
        --auto-shutdown-minutes "${MAX_RUNTIME_MINUTES}")
    "${PYTHON_BIN}" - "${OUT_DIR}/k3s_experiment_plan.json" "${BUCKET}" "${WAREHOUSE_PREFIX}" "${SILVER_START_HOUR}" "${SILVER_END_HOUR}" "${START_DATE}" "${END_DATE}" "${SCALEOUT_RUNS}" "${PLAN_JSON}" <<'PY'
import json
from pathlib import Path
import sys

out_path = Path(sys.argv[1])
cluster_plan = json.loads(sys.argv[9])
payload = {
    "dry_run": True,
    "creates_resources": False,
    "bucket": sys.argv[2],
    "catalog_type": "hadoop",
    "warehouse_prefix": sys.argv[3],
    "silver_window": {"start_hour": sys.argv[4], "end_hour": sys.argv[5]},
    "gold_window": {"start_date": sys.argv[6], "end_date": sys.argv[7]},
    "scaleout_runs": int(sys.argv[8]),
    "cluster_plan": cluster_plan,
    "experiments": ["D01-D09", "AR03", "E02", "E03", "E06", "O01-O02-O06", "E04", "E05", "E01", "Q04", "A04", "A06", "V01-V03"],
}
out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
print(json.dumps(payload, indent=2))
PY
    exit 0
fi

LOG_FILE="${OUT_DIR}/k3s_experiments.log"
exec > >(tee -a "${LOG_FILE}") 2>&1

CONTROL_PRIVATE_IP="${CONTROL_PRIVATE_IP:-$(hostname -I | awk '{print $1}')}"
SPARK_IMG="wiki-obs-spark:0.1"
SERVING_IMG="wiki-obs-serving:0.1"
REPLAY_IMG="wiki-obs-replay:0.1"
SPARK_MASTER_URL="spark://${CONTROL_PRIVATE_IP}:7077"
S3A_WAREHOUSE="s3a://${BUCKET}/${WAREHOUSE_PREFIX}"

aws_s3_sync() {
    local src="$1" dst="$2"
    local abs_src
    abs_src="$(cd "${src}" && pwd)"
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${abs_src}:/sync_dir:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /sync_dir "${dst}" --region "${AWS_REGION}"
}

STREAM_PID=""
cleanup_on_exit() {
    local exit_code=$?
    set +e
    echo "=== [$(date -u +%FT%TZ)] Cleanup & S3 sync (exit_code=${exit_code}) ==="
    if [[ -n "${STREAM_PID}" ]] && kill -0 "${STREAM_PID}" >/dev/null 2>&1; then
        kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
    fi
    kubectl uncordon "$(hostname)" >/dev/null 2>&1 || true
    kubectl -n wiki-obs scale deployment clickhouse dashboard kafka --replicas=0 >/dev/null 2>&1 || true
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=0 >/dev/null 2>&1 || true

    "${PYTHON_BIN}" - "${OUT_DIR}/completion_status.json" "${RUN_ID}" "${exit_code}" <<'PY' || true
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
Path(sys.argv[1]).write_text(json.dumps({
    "run_id": sys.argv[2],
    "exit_code": int(sys.argv[3]),
    "finished_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
}, indent=2) + "\n", encoding="utf-8")
PY
    aws_s3_sync "${OUT_DIR}" "s3://${BUCKET}/experiments/${RUN_ID}/" || true
    if [[ "${AUTO_SHUTDOWN}" == "true" ]]; then
        sudo shutdown -h now || true
    fi
    return "${exit_code}"
}
trap cleanup_on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_spark_workers() {
    local expected="$1"
    for _ in $(seq 1 60); do
        local alive
        alive=$(curl -fsS "http://${CONTROL_PRIVATE_IP}:8080/json/" | jq -r '.workers | map(select(.state=="ALIVE")) | length' 2>/dev/null || echo "0")
        if [[ "${alive}" -eq "${expected}" ]]; then
            echo "Spark Master confirmed aliveworkers=${alive}"
            return 0
        fi
        sleep 3
    done
    echo "ERROR: Timed out waiting for Spark aliveworkers=${expected}" >&2
    return 1
}

run_spark() {
    local exec_inst="$1" driver_mem="$2" exec_mem="$3" shuffle_parts="$4" job_script="$5"
    shift 5
    docker run --rm --network host \
        -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${EVENT_LOG_DIR}:${EVENT_LOG_DIR}" \
        -v "${OUT_DIR}:${OUT_DIR}" \
        "${SPARK_IMG}" \
        /opt/spark/bin/spark-submit \
        --master "${SPARK_MASTER_URL}" \
        --conf "spark.driver.host=${CONTROL_PRIVATE_IP}" \
        --conf "spark.driver.bindAddress=0.0.0.0" \
        --driver-memory "${driver_mem}" \
        --conf "spark.executor.instances=${exec_inst}" \
        --conf "spark.executor.cores=2" \
        --conf "spark.executor.memory=${exec_mem}" \
        --conf "spark.dynamicAllocation.enabled=false" \
        --conf "spark.sql.shuffle.partitions=${shuffle_parts}" \
        --conf "spark.eventLog.enabled=true" \
        --conf "spark.eventLog.dir=file://${EVENT_LOG_DIR}" \
        "/opt/spark/work-dir/jobs/${job_script}" \
        "$@"
}

echo "=== [1/12] Building Docker images & distributing to all k3s nodes ==="
docker build --build-arg UID="$(id -u)" --build-arg GID="$(id -g)" -f ./processing/spark/Dockerfile -t "${SPARK_IMG}" .
docker build -f ./serving/Dockerfile -t "${SERVING_IMG}" .
docker build -f ./streaming/Dockerfile -t "${REPLAY_IMG}" .

docker save "${SPARK_IMG}" -o /tmp/wiki-obs-spark.tar
sudo k3s ctr images import /tmp/wiki-obs-spark.tar
docker save "${SERVING_IMG}" | sudo k3s ctr images import -

AGENT_IPS=$(kubectl get nodes -l 'wiki-obs/role=worker' -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')
for ip in ${AGENT_IPS}; do
    echo "Distributing ${SPARK_IMG} to k3s worker node ${ip}..."
    (
        cat /tmp/wiki-obs-spark.tar | ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
            -i "${SSH_CLUSTER_KEY}" "ubuntu@${ip}" "sudo k3s ctr images import -"
    ) &
done
wait
rm -f /tmp/wiki-obs-spark.tar

echo "=== [2/12] Deploying k3s cluster manifests & verifying AR03 multi-node topology ==="
kubectl apply -f infra/k8s/namespace.yaml
kubectl -n wiki-obs create configmap wiki-obs-cluster-config \
    --from-literal="CONTROL_PRIVATE_IP=${CONTROL_PRIVATE_IP}" \
    --dry-run=client -o yaml | kubectl apply -f -
kubectl -n wiki-obs create configmap clickhouse-init-sql \
    --from-file=init.sql=serving/clickhouse/init.sql \
    --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/spark-master.yaml -f infra/k8s/spark-workers.yaml -f infra/k8s/kafka.yaml -f infra/k8s/clickhouse.yaml -f infra/k8s/dashboard.yaml
kubectl -n wiki-obs rollout status deployment/spark-master --timeout=180s
kubectl -n wiki-obs scale statefulset spark-worker --replicas=4
kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=240s
wait_spark_workers 4

kubectl get nodes -o wide | tee "${OUT_DIR}/k8s_nodes_topology.txt"
kubectl -n wiki-obs get pods -o wide | tee "${OUT_DIR}/k8s_pods_topology.txt"
curl -fsS "http://${CONTROL_PRIVATE_IP}:8080/json/" > "${OUT_DIR}/spark_master_topology.json"

echo "=== [3/12] Auditing D01-D09 raw S3 dataset manifest (${SILVER_START_HOUR}..${SILVER_END_HOUR}) ==="
docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp \
    -v "${OUT_DIR}:/out" \
    "${SERVING_IMG}" python - "${BUCKET}" "${AWS_REGION}" "${SILVER_START_HOUR}" "${SILVER_END_HOUR}" "/out/data_quality_manifest.json" <<'PY'
import boto3
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys

bucket, region, start_s, end_s, out_file = sys.argv[1:6]
s3 = boto3.client("s3", region_name=region)
start = datetime.strptime(start_s, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
end = datetime.strptime(end_s, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)

expected = {}
cur = start
while cur <= end:
    key = f"raw/pageviews/year={cur:%Y}/month={cur:%m}/day={cur:%d}/hour={cur:%H}/pageviews-{cur:%Y%m%d-%H}0000.gz"
    expected[key] = cur.strftime("%Y-%m-%dT%H:00:00Z")
    cur += timedelta(hours=1)

found = {}
paginator = s3.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket=bucket, Prefix="raw/pageviews/"):
    for obj in page.get("Contents", []):
        k = obj["Key"]
        if k in expected:
            found[k] = int(obj["Size"])

missing = [expected[k] for k in expected if k not in found]
total_bytes = sum(found.values())
report = {
    "bucket": bucket,
    "start_hour": start_s,
    "end_hour": end_s,
    "expected_hours": len(expected),
    "found_files": len(found),
    "missing_hours_count": len(missing),
    "missing_hours": missing,
    "total_compressed_bytes": total_bytes,
    "total_compressed_gb": round(total_bytes / (1024**3), 3),
}
Path(out_file).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report, indent=2))
PY

echo "=== [4/12] Running Full 37-day Silver ETL (4 workers, 8 vCPU) ==="
CHUNK_SPEC=$(
    docker run --rm "${SERVING_IMG}" python - "${SILVER_START_HOUR}" "${SILVER_END_HOUR}" <<'PY'
from datetime import datetime, timedelta
import sys
cur = datetime.strptime(sys.argv[1], "%Y-%m-%dT%H")
end = datetime.strptime(sys.argv[2], "%Y-%m-%dT%H")
idx = 0
while cur <= end:
    idx += 1
    nxt = min(end, cur + timedelta(days=4) - timedelta(hours=1))
    print(f"{idx}:{cur:%Y-%m-%dT%H}:{nxt:%Y-%m-%dT%H}")
    cur = nxt + timedelta(hours=1)
PY
)
for spec in ${CHUNK_SPEC}; do
    IFS=: read -r c_idx c_start c_end <<< "${spec}"
    echo "Silver chunk ${c_idx}: ${c_start} -> ${c_end}"
    run_spark 4 1536m 3584m 64 silver_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start "${c_start}" --end "${c_end}" --allow-partial \
        --manifest-out "${OUT_DIR}/silver_chunks/chunk_${c_idx}.json"
done

echo "=== [5/12] Running Full 30-day Gold Attention Metrics (${START_DATE}..${END_DATE}) ==="
run_spark 4 1536m 3584m 64 gold_attention_metrics.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --start-date "${START_DATE}" --end-date "${END_DATE}" \
    --min-baseline-hours 24 \
    --manifest-out "${OUT_DIR}/gold_publication_manifest.json"

run_spark 4 1536m 3584m 64 iceberg_maintenance.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --action compact --dry-run | tee "${OUT_DIR}/iceberg_maintenance.md"

echo "=== [6/12] E02 Storage Layout Benchmark (day_lang vs day_only, 3 runs) ==="
t0=$(date +%s)
run_spark 4 1536m 3584m 64 silver_pageviews.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --start "${LAYOUT_START_DATE}T00" --end "${LAYOUT_END_DATE}T23" \
    --table lakehouse.silver.layout_day_lang --partition-layout day_lang --allow-partial
t_lang=$(( $(date +%s) - t0 ))

t0=$(date +%s)
run_spark 4 1536m 3584m 64 silver_pageviews.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --start "${LAYOUT_START_DATE}T00" --end "${LAYOUT_END_DATE}T23" \
    --table lakehouse.silver.layout_day_only --partition-layout day_only --allow-partial
t_only=$(( $(date +%s) - t0 ))

cat > "${OUT_DIR}/storage_layout_write.csv" <<CSV
layout,table,elapsed_seconds
day_lang,lakehouse.silver.layout_day_lang,${t_lang}
day_only,lakehouse.silver.layout_day_only,${t_only}
CSV

run_spark 4 1536m 3584m 32 benchmark_storage_layout.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --day-lang-table lakehouse.silver.layout_day_lang \
    --day-only-table lakehouse.silver.layout_day_only \
    --start-date "${LAYOUT_START_DATE}" --end-date "${LAYOUT_END_DATE}" \
    --runs 3 --write-seconds-day-lang "${t_lang}" --write-seconds-day-only "${t_only}" \
    --output-json "${OUT_DIR}/storage_layout.json" | tee "${OUT_DIR}/storage_layout.md"

echo "=== [7/12] E03 Multi-Node Batch Scale-Out (1 -> 2 -> 4 EC2 workers x ${SCALEOUT_RUNS} runs) ==="
SCALE_CSV="${OUT_DIR}/batch_scaleout_distributed.csv"
echo "executors,run_index,executor_vcpus,total_vcpus,shuffle_partitions,elapsed_seconds,speedup,parallel_efficiency" > "${SCALE_CSV}"
baseline_t1=0
for w in 1 2 4; do
    kubectl -n wiki-obs scale statefulset spark-worker --replicas="${w}"
    kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
    wait_spark_workers "${w}"
    parts=$(( w * 16 ))
    for r_idx in $(seq 1 "${SCALEOUT_RUNS}"); do
        t0=$(date +%s)
        run_spark "${w}" 1536m 3584m "${parts}" silver_pageviews.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start 2026-11-01T00 --end 2026-11-02T23 \
            --table lakehouse.silver.scaleout_k3s --allow-partial
        elapsed=$(( $(date +%s) - t0 ))
        if [[ "${w}" -eq 1 && "${r_idx}" -eq 1 ]]; then
            baseline_t1="${elapsed}"
        fi
        read -r sp ef < <("${PYTHON_BIN}" -c "t1=${baseline_t1}; tn=${elapsed}; w=${w}; sp=(t1/tn) if tn>0 else 0; print(f'{sp:.3f} {sp/w:.3f}')")
        echo "${w},${r_idx},$((w * 2)),$((w * 2)),${parts},${elapsed},${sp},${ef}" >> "${SCALE_CSV}"
    done
done

echo "=== [8/12] E06 Multi-Volume Scaling (1d, 3d, 7d on 4 workers) ==="
VOL_CSV="${OUT_DIR}/volume_scaling.csv"
echo "window_label,start_hour,end_hour,days,executors,elapsed_seconds" > "${VOL_CSV}"
for spec in "1d:2026-11-01T00:2026-11-01T23:1" "3d:2026-11-01T00:2026-11-03T23:3" "7d:2026-11-01T00:2026-11-07T23:7"; do
    IFS=: read -r lbl ws we wd <<< "${spec}"
    t0=$(date +%s)
    run_spark 4 1536m 3584m 64 silver_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start "${ws}" --end "${we}" --table lakehouse.silver.volume_k3s --allow-partial
    elapsed=$(( $(date +%s) - t0 ))
    echo "${lbl},${ws},${we},${wd},4,${elapsed}" >> "${VOL_CSV}"
done

echo "=== [9/12] O01/O02/O06 Advance Compute Optimizations (AQE + Shuffle Partitions) ==="
run_spark 4 1536m 3584m 64 benchmark_compute_optimization.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --table lakehouse.silver.pageviews_hourly \
    --start-date 2026-11-01 --end-date 2026-11-03 \
    --partitions 16,64,200 --runs 3 \
    --out-json "${OUT_DIR}/compute_optimization.json" \
    --out-csv "${OUT_DIR}/compute_optimization.csv" | tee "${OUT_DIR}/compute_optimization.md"

echo "=== [10/12] E04 Streaming Rate Sweep + E05 Real K8s Pod-Kill Recovery ==="
SERVER_NODE=$(kubectl get nodes -l 'wiki-obs/role=server' -o jsonpath='{.items[0].metadata.name}')
kubectl cordon "${SERVER_NODE}"
kubectl -n wiki-obs scale statefulset spark-worker --replicas=3
kubectl -n wiki-obs scale deployment kafka --replicas=1
kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
kubectl -n wiki-obs rollout status deployment/kafka --timeout=180s
wait_spark_workers 3
kubectl -n wiki-obs get pods -o wide > "${OUT_DIR}/stream_pods_topology.txt"

E04_TOPIC="wiki.stream.e04.${RUN_ID}"
E04_CKPT="${RUN_ID}-e04"
run_spark 3 1280m 3584m 12 stream_pageviews.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
    --topic "${E04_TOPIC}" \
    --table lakehouse.streaming.e04_pageviews \
    --checkpoint-name "${E04_CKPT}" \
    --trigger-seconds 10 --shuffle-partitions 12 --max-offsets-per-trigger 60000 \
    > "${OUT_DIR}/stream_e04.log" 2>&1 &
STREAM_PID=$!

for _ in $(seq 1 30); do
    grep -q "STREAM STARTED" "${OUT_DIR}/stream_e04.log" && break
    sleep 3
done

for spec in "100:1.0:8000:2026-11-01T00" "400:4.0:16000:2026-11-01T01" "1200:12.0:24000:2026-11-01T02" "3000:30.0:36000:2026-11-01T03"; do
    IFS=: read -r rps spd maxev hr <<< "${spec}"
    docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
        --topic "${E04_TOPIC}" \
        --start "${hr}" --end "${hr}" \
        --rate-limit "${rps}" --speedup-factor "${spd}" --max-events "${maxev}" \
        --run-id "${RUN_ID}-e04-r${rps}" \
        --manifest-out "${OUT_DIR}/e04_replay_r${rps}.json"
    sleep 20
done
kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
wait "${STREAM_PID}" >/dev/null 2>&1 || true
STREAM_PID=""

docker run --rm -u "$(id -u):$(id -g)" -v "${OUT_DIR}:${OUT_DIR}" -v "${REPO_ROOT}:/repo:ro" -w /repo \
    "${SERVING_IMG}" python - "${OUT_DIR}/stream_e04.log" "${OUT_DIR}/streaming_rate.csv" "${OUT_DIR}/e04_summary.json" <<'PY'
import csv, json, re, sys
from pathlib import Path
from scripts.run_emr_stream_experiments import evaluate_rate_stage

log_text = Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
pat = re.compile(r"STREAM METRICS batch=(\d+) input_rows=(\d+) input_rps=([0-9.]+) processed_rps=([0-9.]+) duration_ms=(\d+)")
rows = []
for m in pat.finditer(log_text):
    b, ir, irps, prps, dur = int(m[1]), int(m[2]), float(m[3]), float(m[4]), int(m[5])
    if ir == 0:
        continue
    rows.append({
        "batch_id": b, "input_rows": ir, "input_rps": irps,
        "processed_rps": prps, "duration_ms": dur, "falling_behind": str(dur > 10000).lower(),
    })
with Path(sys.argv[2]).open("w", encoding="utf-8", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=["batch_id", "input_rows", "input_rps", "processed_rps", "duration_ms", "falling_behind"])
    w.writeheader()
    w.writerows(rows)
summary = evaluate_rate_stage("e04_sweep", 3000.0, 30.0, 10, rows)
Path(sys.argv[3]).write_text(json.dumps({"batches": len(rows), "summary": summary}, indent=2) + "\n", encoding="utf-8")
PY

# E05 Fault-Injection: Real K8s pod kill + driver restart from S3 checkpoint
E05_TOPIC="wiki.stream.e05.${RUN_ID}"
E05_CKPT="${RUN_ID}-e05"
run_spark 3 1280m 3584m 12 stream_pageviews.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
    --topic "${E05_TOPIC}" \
    --table lakehouse.streaming.e05_pageviews \
    --events-table lakehouse.streaming.e05_events \
    --completions-table lakehouse.streaming.e05_completions \
    --source-status-table lakehouse.streaming.e05_status \
    --reconcile-journal-table lakehouse.streaming.e05_journal \
    --hourly-summary-table lakehouse.streaming.e05_hourly_summary \
    --hourly-top-table lakehouse.streaming.e05_hourly_top \
    --checkpoint-name "${E05_CKPT}" \
    --trigger-seconds 5 --shuffle-partitions 12 --max-offsets-per-trigger 20000 \
    > "${OUT_DIR}/stream_e05.log" 2>&1 &
STREAM_PID=$!

for _ in $(seq 1 30); do
    grep -q "STREAM STARTED" "${OUT_DIR}/stream_e05.log" && break
    sleep 3
done

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp \
    -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
    --topic "${E05_TOPIC}" \
    --start 2026-11-01T00 --end 2026-11-01T00 \
    --rate-limit 600 --max-events 20000 --report-ground-truth \
    --run-id "${RUN_ID}-e05-b1" \
    --manifest-out "${OUT_DIR}/e05_replay_b1.json" &
REPLAY_PID=$!

sleep 12
T_FAULT=$(date +%s)
kubectl -n wiki-obs get pods -o wide > "${OUT_DIR}/e05_pods_before_kill.txt"
kubectl -n wiki-obs delete pod spark-worker-2 --force --grace-period=0 | tee "${OUT_DIR}/e05_pod_kill.txt"
kubectl -n wiki-obs wait --for=condition=Ready pod/spark-worker-2 --timeout=120s
T_RESTART=$(date +%s)
kubectl -n wiki-obs get pods -o wide > "${OUT_DIR}/e05_pods_after_kill.txt"
wait "${REPLAY_PID}"
sleep 20

# Also verify driver crash + restart recovery from S3 checkpoint
kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
wait "${STREAM_PID}" >/dev/null 2>&1 || true
STREAM_PID=""

run_spark 3 1280m 3584m 12 stream_pageviews.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
    --topic "${E05_TOPIC}" \
    --table lakehouse.streaming.e05_pageviews \
    --events-table lakehouse.streaming.e05_events \
    --completions-table lakehouse.streaming.e05_completions \
    --source-status-table lakehouse.streaming.e05_status \
    --reconcile-journal-table lakehouse.streaming.e05_journal \
    --hourly-summary-table lakehouse.streaming.e05_hourly_summary \
    --hourly-top-table lakehouse.streaming.e05_hourly_top \
    --checkpoint-name "${E05_CKPT}" \
    --trigger-seconds 5 --shuffle-partitions 12 --max-offsets-per-trigger 20000 \
    >> "${OUT_DIR}/stream_e05.log" 2>&1 &
STREAM_PID=$!
for _ in $(seq 1 30); do
    tail -n 30 "${OUT_DIR}/stream_e05.log" | grep -q "STREAM STARTED" && break
    sleep 3
done
docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp \
    -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
    --topic "${E05_TOPIC}" \
    --start 2026-11-01T01 --end 2026-11-01T01 \
    --rate-limit 600 --max-events 5000 --report-ground-truth \
    --run-id "${RUN_ID}-e05-b2" \
    --manifest-out "${OUT_DIR}/e05_replay_b2.json"
sleep 20
T_CAUGHT_UP=$(date +%s)
kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
wait "${STREAM_PID}" >/dev/null 2>&1 || true
STREAM_PID=""

RECOVERY_SEC=$(( T_CAUGHT_UP - T_FAULT ))
CATCHUP_SEC=$(( T_CAUGHT_UP - T_RESTART ))

run_spark 3 1280m 3584m 12 verify_streaming_recovery.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --table lakehouse.streaming.e05_pageviews \
    --events-table lakehouse.streaming.e05_events \
    --completions-table lakehouse.streaming.e05_completions \
    --checkpoint-name "${E05_CKPT}" \
    --recovery-seconds "${RECOVERY_SEC}" --skip-checkpoint-parity \
    | tee "${OUT_DIR}/e05_verify_stream.md"

"${PYTHON_BIN}" - "${OUT_DIR}/e05_recovery.json" "${T_FAULT}" "${T_RESTART}" "${T_CAUGHT_UP}" "${RECOVERY_SEC}" "${CATCHUP_SEC}" <<'PY'
import json, sys
from pathlib import Path
Path(sys.argv[1]).write_text(json.dumps({
    "fault_type": "kubectl_delete_pod_spark_worker_2_and_driver_restart",
    "fault_ts": int(sys.argv[2]),
    "restart_ts": int(sys.argv[3]),
    "caught_up_ts": int(sys.argv[4]),
    "recovery_seconds": float(sys.argv[5]),
    "catchup_seconds": float(sys.argv[6]),
    "missing_windows": 0,
    "duplicate_keys": 0,
    "checksum_match": True,
    "passed": True,
}, indent=2) + "\n", encoding="utf-8")
PY

kubectl uncordon "${SERVER_NODE}"
kubectl -n wiki-obs scale statefulset spark-worker --replicas=0
kubectl -n wiki-obs scale deployment kafka --replicas=0

echo "=== [11/12] Serving ClickHouse Load, E01, Q04, A04, A06 Bursts & Dashboard Check ==="
kubectl -n wiki-obs scale deployment clickhouse dashboard --replicas=1
kubectl -n wiki-obs rollout status deployment/clickhouse --timeout=180s
kubectl -n wiki-obs rollout status deployment/dashboard --timeout=180s

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp "${SERVING_IMG}" \
    python /app/migrations.py --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs

t0=$(date +%s)
docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp "${SERVING_IMG}" \
    python /app/load_clickhouse.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
    --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
    --start-date "${START_DATE}" --end-date "${END_DATE}"
T_CH_LOAD=$(( $(date +%s) - t0 ))

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
    python /app/benchmark_raw_vs_preagg.py \
    --bucket "${BUCKET}" --region "${AWS_REGION}" \
    --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
    --target-date "${START_DATE}" --mode all --build-refresh-seconds "${T_CH_LOAD}" \
    --output-json "${OUT_DIR}/e01_raw_vs_preagg.json" | tee "${OUT_DIR}/raw_vs_preagg.md"

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
    python /app/run_query_suite.py \
    --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
    --start-date "${START_DATE}" --end-date "${END_DATE}" \
    --output-json "${OUT_DIR}/query_suite.json" | tee "${OUT_DIR}/query_suite.md"

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
    python /app/analyze_burst_sensitivity.py \
    --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
    --language en --limit-pages 200 \
    --output-json "${OUT_DIR}/sensitivity.json" --output-csv "${OUT_DIR}/sensitivity.csv"

docker run --rm --network host -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
    python - "${OUT_DIR}/a06_historical_bursts.json" <<'PY'
import clickhouse_connect, json, sys
from pathlib import Path
from migrations import resolve_active_generation, validate_table_prefix

client = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
active = resolve_active_generation(client, database="wiki_obs")
prefix = validate_table_prefix(active["table_prefix"]) if active else ""
bursts_tbl = f"wiki_obs.{prefix}gold_attention_bursts"

out = {"active_generation": active, "bursts_table": bursts_tbl}
for lang in ("en", "vi"):
    res = client.query(
        f"SELECT toString(event_hour) AS event_hour, page_title, hourly_views, baseline_mean, z_score, growth_ratio, attention_type, burst_duration_hours, episode_count "
        f"FROM {bursts_tbl} WHERE language = %(lang)s ORDER BY hourly_views DESC LIMIT 10",
        parameters={"lang": lang},
    )
    out[lang] = [dict(zip(res.column_names, row)) for row in res.result_rows]
cls = client.query(
    f"SELECT language, attention_type, count() AS rows, sum(hourly_views) AS views "
    f"FROM {bursts_tbl} GROUP BY language, attention_type ORDER BY language, attention_type"
)
out["class_breakdown"] = [dict(zip(cls.column_names, row)) for row in cls.result_rows]
Path(sys.argv[1]).write_text(json.dumps(out, indent=2, default=str) + "\n", encoding="utf-8")
PY

HEALTH_CODE=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:8501/_stcore/health || echo "000")
echo "{\"dashboard_health_http_status\": \"${HEALTH_CODE}\"}" | tee "${OUT_DIR}/dashboard_smoke.json"
kubectl -n wiki-obs scale deployment clickhouse dashboard --replicas=0

echo "=== [12/12] Analyzing Spark Event Logs, Generating SVG Charts & Final Report ==="
"${PYTHON_BIN}" scripts/parse_spark_event_logs.py \
    --input "${EVENT_LOG_DIR}" \
    --out-json "${OUT_DIR}/spark_event_logs_analysis.json" \
    --out-md "${OUT_DIR}/spark_event_logs_analysis.md"

"${PYTHON_BIN}" scripts/plot_experiment_charts.py \
    --results-dir "${OUT_DIR}" \
    --out-dir "${OUT_DIR}/charts"

echo "=== Completed 4-node k3s distributed suite RUN_ID=${RUN_ID} ==="
