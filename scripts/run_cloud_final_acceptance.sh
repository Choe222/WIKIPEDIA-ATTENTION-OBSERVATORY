#!/usr/bin/env bash
# Cloud-first distributed acceptance runner for Project 5 (Linode 4-node k3s cluster).
# Runs into isolated iceberg-warehouse-k3s-v2 / iceberg-warehouse-k3s-v2-stream prefixes
# so legacy iceberg-warehouse-k3s stays completely intact.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

PYTHON_BIN="${PYTHON_BIN:-python3}"
if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
    PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
fi

: "${BUCKET:?ERROR: BUCKET is required}"
AWS_REGION="${AWS_REGION:-sg-sin-1}"
RUN_ID="${RUN_ID:-k3s-final-$(date -u +%Y%m%dT%H%M%SZ)}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse-k3s-v2}"
STREAM_WAREHOUSE_PREFIX="${STREAM_WAREHOUSE_PREFIX:-iceberg-warehouse-k3s-v2-stream}"
PHASE="${PHASE:-all}" # all | build | c | d | e | f

SILVER_START_HOUR="${SILVER_START_HOUR:-2026-10-25T00}"
SILVER_END_HOUR="${SILVER_END_HOUR:-2026-11-30T23}"
START_DATE="${START_DATE:-2026-11-01}"
END_DATE="${END_DATE:-2026-11-30}"

DRIVER_MEM="${DRIVER_MEM:-2048m}"
EXEC_MEM="${EXEC_MEM:-7500m}"
GOLD_EXEC_MEM="${GOLD_EXEC_MEM:-7500m}"
GOLD_EXEC_CORES="${GOLD_EXEC_CORES:-4}"
SPARK_EXEC_CORES="${SPARK_EXEC_CORES:-4}"
STREAM_EXEC_MEM="${STREAM_EXEC_MEM:-6g}"
GOLD_SHUFFLE_PARTITIONS="${GOLD_SHUFFLE_PARTITIONS:-128}"
SSH_CLUSTER_KEY="${SSH_CLUSTER_KEY:-$HOME/.ssh/wiki_obs_linode_ed25519}"
SSH_USER="${SSH_USER:-root}"
S3_ENDPOINT="${S3_ENDPOINT:-${AWS_ENDPOINT_URL_S3:-${AWS_ENDPOINT_URL:-}}}"
S3_ENV_FILE="${S3_ENV_FILE:-}"
DOCKER_ENV_ARGS=()
if [[ -n "${S3_ENV_FILE}" ]] && [[ -f "${S3_ENV_FILE}" ]]; then
    DOCKER_ENV_ARGS=(--env-file "${S3_ENV_FILE}")
    if [[ -z "${S3_ENDPOINT}" ]]; then
        S3_ENDPOINT=$(awk -F= '/^(S3_ENDPOINT|AWS_ENDPOINT_URL_S3|AWS_ENDPOINT_URL)=/{val=substr($0,index($0,"=")+1); gsub(/^[[:space:]"\x27]+|[[:space:]"\x27]+$/, "", val); if (val != "") {print val; exit}}' "${S3_ENV_FILE}")
    fi
else
    DOCKER_ENV_ARGS=(-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY)
fi
S3_ENDPOINT="${S3_ENDPOINT:-https://${AWS_REGION}.linodeobjects.com}"
if [[ ${#DOCKER_ENV_ARGS[@]} -gt 0 ]] && [[ -z "${S3_ENV_FILE}" ]]; then
    DOCKER_ENV_ARGS+=(-e "S3_ENDPOINT=${S3_ENDPOINT}" -e "AWS_ENDPOINT_URL_S3=${S3_ENDPOINT}")
fi
export S3_ENDPOINT

OUT_DIR="${OUT_DIR:-${REPO_ROOT}/results/${RUN_ID}}"
EVENT_LOG_DIR="${OUT_DIR}/spark-event-logs"
mkdir -p "${OUT_DIR}" "${EVENT_LOG_DIR}" "${OUT_DIR}/ingest_chunks" "${OUT_DIR}/silver_chunks" "${OUT_DIR}/gold_chunks"

LOG_FILE="${OUT_DIR}/cloud_acceptance.log"
exec > >(tee -a "${LOG_FILE}") 2>&1

CONTROL_PRIVATE_IP="${CONTROL_PRIVATE_IP:-$(hostname -I | awk '{print $1}')}"
INGEST_IMG="wiki-obs-ingest:0.1"
SPARK_IMG="wiki-obs-spark:0.1"
SERVING_IMG="wiki-obs-serving:0.1"
REPLAY_IMG="wiki-obs-replay:0.1"
SPARK_MASTER_URL="spark://${CONTROL_PRIVATE_IP}:7077"
S3A_WAREHOUSE="s3a://${BUCKET}/${WAREHOUSE_PREFIX}"

STREAM_PID=""
cleanup_on_exit() {
    local exit_code=$?
    set +e
    echo "=== [$(date -u +%FT%TZ)] Stage exit cleanup (exit_code=${exit_code}) ==="
    if [[ -n "${STREAM_PID}" ]] && kill -0 "${STREAM_PID}" >/dev/null 2>&1; then
        kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
    fi
    docker ps -q --filter "label=wiki-obs.run_id=${RUN_ID}" --filter "name=wiki-obs-stream-" | xargs -r docker rm -f >/dev/null 2>&1 || true
    return "${exit_code}"
}
trap cleanup_on_exit EXIT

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

wait_no_active_apps() {
    for _ in $(seq 1 30); do
        local active
        active=$(curl -fsS "http://${CONTROL_PRIVATE_IP}:8080/json/" | jq -r '.activeapps | length' 2>/dev/null || echo "99")
        if [[ "${active}" -eq 0 ]]; then
            return 0
        fi
        sleep 2
    done
    return 1
}

stop_stream_job() {
    local cname="$1"
    docker stop -t 10 "${cname}" >/dev/null 2>&1 || docker rm -f "${cname}" >/dev/null 2>&1 || true
    if [[ -n "${STREAM_PID}" ]]; then
        kill -TERM "${STREAM_PID}" >/dev/null 2>&1 || true
        wait "${STREAM_PID}" >/dev/null 2>&1 || true
        STREAM_PID=""
    fi
    wait_no_active_apps || true
}

run_spark() {
    local exec_inst="$1" driver_mem="$2" exec_mem="$3" shuffle_parts="$4" job_script="$5"
    shift 5
    local name_args=()
    if [[ -n "${SPARK_CONTAINER_NAME:-}" ]]; then
        name_args=(--name "${SPARK_CONTAINER_NAME}" --label "wiki-obs.run_id=${RUN_ID}")
    fi
    local ep_conf=()
    if [[ -n "${S3_ENDPOINT}" ]]; then
        ep_conf=(
            --conf "spark.executorEnv.S3_ENDPOINT=${S3_ENDPOINT}"
            --conf "spark.executorEnv.AWS_ENDPOINT_URL=${S3_ENDPOINT}"
            --conf "spark.executorEnv.AWS_ENDPOINT_URL_S3=${S3_ENDPOINT}"
            --conf "spark.executorEnv.S3_PATH_STYLE_ACCESS=${S3_PATH_STYLE_ACCESS:-true}"
        )
    fi
    docker run --rm --init --network host "${name_args[@]}" "${DOCKER_ENV_ARGS[@]}" \
        -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${EVENT_LOG_DIR}:${EVENT_LOG_DIR}" \
        -v "${OUT_DIR}:${OUT_DIR}" \
        -v "${REPO_ROOT}/processing:/opt/spark/work-dir/processing:ro" \
        -e PYTHONPATH=/opt/spark/work-dir \
        "${SPARK_IMG}" \
        /opt/spark/bin/spark-submit \
        --master "${SPARK_MASTER_URL}" \
        --conf "spark.driver.host=${CONTROL_PRIVATE_IP}" \
        --conf "spark.driver.bindAddress=0.0.0.0" \
        --driver-memory "${driver_mem}" \
        --conf "spark.executor.instances=${exec_inst}" \
        --conf "spark.executor.cores=${SPARK_EXEC_CORES}" \
        --conf "spark.executor.memory=${exec_mem}" \
        --conf "spark.executor.memoryOverhead=${SPARK_EXEC_OVERHEAD:-1536m}" \
        --conf "spark.dynamicAllocation.enabled=false" \
        --conf "spark.memory.fraction=${SPARK_MEM_FRACTION:-0.6}" \
        --conf "spark.memory.storageFraction=${SPARK_STORAGE_FRACTION:-0.15}" \
        --conf "spark.sql.files.maxPartitionBytes=${SPARK_MAX_PART_BYTES:-134217728}" \
        --conf "spark.rdd.compress=true" \
        --conf "spark.sql.shuffle.partitions=${shuffle_parts}" \
        --conf "spark.eventLog.enabled=true" \
        --conf "spark.eventLog.dir=file://${EVENT_LOG_DIR}" \
        "${ep_conf[@]}" \
        "/opt/spark/work-dir/processing/spark/jobs/${job_script}" \
        "$@"
}

phase_build() {
    echo "=== [PHASE BUILD] Building Docker images & deploying k3s manifests ==="
    local build_uid build_gid
    build_uid=$(id -u)
    build_gid=$(id -g)
    [[ "${build_uid}" -eq 0 ]] && build_uid=1000
    [[ "${build_gid}" -eq 0 ]] && build_gid=1000
    docker build -f ./ingestion/Dockerfile -t "${INGEST_IMG}" .
    docker build --build-arg UID="${build_uid}" --build-arg GID="${build_gid}" -f ./processing/spark/Dockerfile -t "${SPARK_IMG}" .
    docker build -f ./serving/Dockerfile -t "${SERVING_IMG}" .
    docker build -f ./streaming/Dockerfile -t "${REPLAY_IMG}" .

    if ! sudo k3s ctr images ls -q | grep -q "docker.io/library/wiki-obs-spark:0.1"; then
        docker save "${SPARK_IMG}" -o /tmp/wiki-obs-spark.tar
        sudo k3s ctr images import /tmp/wiki-obs-spark.tar
        rm -f /tmp/wiki-obs-spark.tar
    fi
    if ! sudo k3s ctr images ls -q | grep -q "docker.io/library/wiki-obs-serving:0.1"; then
        docker save "${SERVING_IMG}" | sudo k3s ctr images import -
    fi

    AGENT_IPS=$(kubectl get nodes -l 'wiki-obs/role=worker' -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}')
    DIST_PIDS=()
    for ip in ${AGENT_IPS}; do
        echo "Ensuring ${SPARK_IMG} (k3s) & ${INGEST_IMG} (docker) on agent ${ip}..."
        (
            if ! ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -i "${SSH_CLUSTER_KEY}" "${SSH_USER}@${ip}" "sudo k3s ctr images ls -q | grep -q docker.io/library/wiki-obs-spark:0.1"; then
                docker save "${SPARK_IMG}" | ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
                    -i "${SSH_CLUSTER_KEY}" "${SSH_USER}@${ip}" "sudo k3s ctr images import -"
            fi
            if ! ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -i "${SSH_CLUSTER_KEY}" "${SSH_USER}@${ip}" "docker image inspect ${INGEST_IMG} >/dev/null 2>&1"; then
                docker save "${INGEST_IMG}" | ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
                    -i "${SSH_CLUSTER_KEY}" "${SSH_USER}@${ip}" "docker load"
            fi
        ) &
        DIST_PIDS+=("$!")
    done
    for pid in "${DIST_PIDS[@]}"; do
        wait "${pid}"
    done

    kubectl apply -f infra/k8s/namespace.yaml
    if [[ -n "${S3_ENV_FILE}" ]] && [[ -f "${S3_ENV_FILE}" ]]; then
        kubectl -n wiki-obs create secret generic wiki-obs-s3-creds \
            --from-env-file="${S3_ENV_FILE}" \
            --dry-run=client -o yaml | kubectl apply -f -
    fi
    kubectl -n wiki-obs create configmap wiki-obs-cluster-config \
        --from-literal="CONTROL_PRIVATE_IP=${CONTROL_PRIVATE_IP}" \
        --dry-run=client -o yaml | kubectl apply -f -
    kubectl -n wiki-obs create configmap clickhouse-init-sql \
        --from-file=init.sql=serving/clickhouse/init.sql \
        --dry-run=client -o yaml | kubectl apply -f -
    kubectl apply -f infra/k8s/spark-master.yaml -f infra/k8s/spark-workers.yaml \
        -f infra/k8s/kafka.yaml -f infra/k8s/clickhouse.yaml -f infra/k8s/dashboard.yaml
    kubectl -n wiki-obs rollout status deployment/spark-master --timeout=180s
    kubectl -n wiki-obs scale deployment clickhouse dashboard kafka --replicas=0
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=4
    kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=240s
    wait_spark_workers 4
    kubectl get nodes -o wide | tee "${OUT_DIR}/k8s_nodes_topology.txt"
}

phase_c() {
    echo "=== [PHASE C1] Backfilling 888h immutable raw/originals/ archives ==="
    CHUNK_SPEC=$(
        docker run --rm -i "${SERVING_IMG}" python - "${SILVER_START_HOUR}" "${SILVER_END_HOUR}" "8" <<'PY'
from datetime import datetime, timedelta
import sys
cur = datetime.strptime(sys.argv[1], "%Y-%m-%dT%H")
end = datetime.strptime(sys.argv[2], "%Y-%m-%dT%H")
chunk_days = max(1, int(sys.argv[3]))
idx = 0
while cur <= end:
    idx += 1
    nxt = min(end, cur + timedelta(days=chunk_days) - timedelta(hours=1))
    print(f"{idx}:{cur:%Y-%m-%dT%H}:{nxt:%Y-%m-%dT%H}")
    cur = nxt + timedelta(hours=1)
PY
    )
    AGENT_IPS_LIST=()
    while IFS= read -r aip; do
        [[ -n "${aip}" ]] && AGENT_IPS_LIST+=("${aip}")
    done < <(kubectl get nodes -l 'wiki-obs/role=worker' -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\n"}{end}' 2>/dev/null || true)
    local INGEST_NODES=("${CONTROL_PRIVATE_IP}" "${AGENT_IPS_LIST[@]}")
    local NUM_INGEST_NODES=${#INGEST_NODES[@]}
    local CHUNK_ARRAY=()
    for spec in ${CHUNK_SPEC}; do
        CHUNK_ARRAY+=("${spec}")
    done

    local INGEST_PIDS=()
    for n_idx in "${!INGEST_NODES[@]}"; do
        local node_ip="${INGEST_NODES[$n_idx]}"
        (
            for c_pos in "${!CHUNK_ARRAY[@]}"; do
                if (( c_pos % NUM_INGEST_NODES != n_idx )); then
                    continue
                fi
                IFS=: read -r c_idx c_start c_end <<< "${CHUNK_ARRAY[$c_pos]}"
                local iman="${OUT_DIR}/ingest_chunks/ingest_${c_idx}.json"
                if [[ -s "${iman}" ]] && jq -e '.coverage_status=="complete" and (.totals.original_hours == .expected_hours)' "${iman}" >/dev/null 2>&1; then
                    echo "Ingest chunk ${c_idx} (${c_start} -> ${c_end}) originals verified; skipping."
                    continue
                fi
                echo "Ingest backfill chunk ${c_idx} on node ${node_ip}: ${c_start} -> ${c_end}"
                if [[ "${node_ip}" == "${CONTROL_PRIVATE_IP}" ]]; then
                    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
                        -v "${OUT_DIR}:${OUT_DIR}" "${INGEST_IMG}" \
                        --bucket "${BUCKET}" --region "${AWS_REGION}" \
                        --start "${c_start}" --end "${c_end}" \
                        --domains en,en.m,vi,vi.m --workers 2 --sleep-seconds 0.3 \
                        --backfill-originals \
                        --run-id "${RUN_ID}-ingest-${c_idx}" \
                        --manifest-out "${iman}"
                else
                    local remote_dir="/tmp/wiki_ingest_${RUN_ID}"
                    local remote_env=""
                    if [[ -n "${S3_ENV_FILE}" ]] && [[ -f "${S3_ENV_FILE}" ]]; then
                        remote_env="--env-file ${S3_ENV_FILE}"
                    else
                        remote_env="-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e S3_ENDPOINT=${S3_ENDPOINT} -e AWS_ENDPOINT_URL_S3=${S3_ENDPOINT}"
                    fi
                    ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -i "${SSH_CLUSTER_KEY}" "${SSH_USER}@${node_ip}" \
                        "mkdir -p '${remote_dir}' && chmod 0777 '${remote_dir}' && docker run --rm --network host ${remote_env} -e HOME=/tmp -v '${remote_dir}:${remote_dir}' '${INGEST_IMG}' --bucket '${BUCKET}' --region '${AWS_REGION}' --start '${c_start}' --end '${c_end}' --domains en,en.m,vi,vi.m --workers 2 --sleep-seconds 0.3 --backfill-originals --run-id '${RUN_ID}-ingest-${c_idx}' --manifest-out '${remote_dir}/ingest_${c_idx}.json'"
                    scp -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -i "${SSH_CLUSTER_KEY}" \
                        "${SSH_USER}@${node_ip}:${remote_dir}/ingest_${c_idx}.json" "${iman}"
                fi
            done
        ) &
        INGEST_PIDS+=("$!")
    done
    for pid in "${INGEST_PIDS[@]}"; do
        wait "${pid}"
    done

    "${PYTHON_BIN}" - "${OUT_DIR}/ingest_chunks" "${OUT_DIR}/ingest_manifest_888h.json" <<'PY'
import json, pathlib, sys
chunks = sorted(pathlib.Path(sys.argv[1]).glob("ingest_*.json"))
hours = []
totals = {"total_rows": 0, "kept_rows": 0, "original_hours": 0, "total_original_bytes": 0, "total_raw_bytes": 0, "total_compressed_bytes": 0}
for c in chunks:
    d = json.loads(c.read_text())
    hours.extend(d.get("hours", []))
    for k in totals:
        totals[k] += int(d["totals"].get(k, 0))
out = {"chunks": len(chunks), "expected_hours": len(hours), "totals": totals, "all_originals_present": totals["original_hours"] == len(hours)}
pathlib.Path(sys.argv[2]).write_text(json.dumps(out, indent=2) + "\n")
print(json.dumps({k: v for k, v in out.items() if k != "hours"}, indent=2))
assert out["expected_hours"] == 888 and out["all_originals_present"], out
PY

    echo "=== [PHASE C2] Rebuilding 888h Silver (quote='' escape='') into ${WAREHOUSE_PREFIX} ==="
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=4
    kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
    wait_spark_workers 4
    for spec in ${CHUNK_SPEC}; do
        IFS=: read -r c_idx c_start c_end <<< "${spec}"
        local sman="${OUT_DIR}/silver_chunks/chunk_${c_idx}.json"
        if [[ -s "${sman}" ]] && jq -e '.coverage_status=="complete" and .corrupt_rows==0' "${sman}" >/dev/null 2>&1; then
            echo "Silver chunk ${c_idx} already complete; skipping."
            continue
        fi
        echo "Silver chunk ${c_idx}: ${c_start} -> ${c_end}"
        run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 silver_pageviews.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start "${c_start}" --end "${c_end}" \
            --manifest-out "${sman}"
    done

    "${PYTHON_BIN}" - "${OUT_DIR}/silver_chunks" "${OUT_DIR}/silver_data_quality_manifest.json" <<'PY'
import json, pathlib, sys
chunks = sorted(pathlib.Path(sys.argv[1]).glob("chunk_*.json"))
summary = {"chunks": len(chunks), "existing_hours": 0, "missing_hours": 0, "total_raw_rows": 0, "corrupt_rows": 0, "written_rows": 0}
for c in chunks:
    d = json.loads(c.read_text())
    for k in ("existing_hours", "missing_hours", "total_raw_rows", "corrupt_rows", "written_rows"):
        summary[k] += int(d.get(k, 0))
summary["corrupt_ratio"] = summary["corrupt_rows"] / max(summary["total_raw_rows"], 1)
pathlib.Path(sys.argv[2]).write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
assert summary["existing_hours"] == 888 and summary["missing_hours"] == 0 and summary["corrupt_rows"] == 0, summary
PY

    echo "=== [PHASE C3] Rebuilding 720h Gold (5d chunks, 168h baseline) & Certifying Full Month ==="
    GOLD_CHUNKS=$(
        docker run --rm -i "${SERVING_IMG}" python - "${START_DATE}" "${END_DATE}" "5" <<'PY'
from datetime import datetime, timedelta
import sys
cur = datetime.strptime(sys.argv[1], "%Y-%m-%d").date()
end = datetime.strptime(sys.argv[2], "%Y-%m-%d").date()
chunk_days = max(1, int(sys.argv[3]))
idx = 0
while cur <= end:
    idx += 1
    nxt = min(end, cur + timedelta(days=chunk_days - 1))
    print(f"{idx}:{cur.isoformat()}:{nxt.isoformat()}")
    cur = nxt + timedelta(days=1)
PY
    )
    for spec in ${GOLD_CHUNKS}; do
        IFS=: read -r g_idx g_start g_end <<< "${spec}"
        local gman="${OUT_DIR}/gold_chunks/gold_${g_start}_${g_end}.json"
        if [[ -s "${gman}" ]] && jq -e '.publication_status=="final" and .coverage_status=="complete"' "${gman}" >/dev/null 2>&1; then
            echo "Gold chunk ${g_idx} (${g_start} -> ${g_end}) already committed; skipping."
            continue
        fi
        echo "Gold chunk ${g_idx}: ${g_start} -> ${g_end}"
        SPARK_EXEC_CORES="${GOLD_EXEC_CORES}" SPARK_MEM_FRACTION=0.6 SPARK_STORAGE_FRACTION=0.1 \
        run_spark 4 "${DRIVER_MEM}" "${GOLD_EXEC_MEM}" "${GOLD_SHUFFLE_PARTITIONS}" gold_attention_metrics.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start-date "${g_start}" --end-date "${g_end}" \
            --min-baseline-hours 24 --storage-level DISK_ONLY \
            --no-update-latest --manifest-out "${gman}"
    done

    echo "Certifying complete 30-day (720h) Gold manifest..."
    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 gold_attention_metrics.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start-date "${START_DATE}" --end-date "${END_DATE}" \
        --certify-only --run-id "${RUN_ID}-gold-full" \
        --manifest-out "${OUT_DIR}/gold_publication_manifest.json"

    echo "=== [PHASE C4] Chunk Boundary Check & Production 168h Multi-Day Sensitivity (EN/VI) ==="
    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 verify_boundary_and_parity.py \
        --mode boundary --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start-date 2026-11-05 --end-date 2026-11-06 \
        --output-json "${OUT_DIR}/chunk_boundary_verification.json"

    mkdir -p /tmp/sens_cache
    for lang in en vi; do
        docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
            -v "${OUT_DIR}:${OUT_DIR}" -v /tmp/sens_cache:/tmp/sens_cache "${SERVING_IMG}" \
            python /app/analyze_burst_sensitivity.py \
            --source-s3-raw --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --start-hour 2026-10-25T00 --end-hour 2026-11-15T23 \
            --language "${lang}" --lookback-hours 168 --limit-pages 200 --workers 8 \
            --cache-dir /tmp/sens_cache \
            --output-json "${OUT_DIR}/sensitivity_168h_${lang}.json" \
            --output-csv "${OUT_DIR}/sensitivity_168h_${lang}.csv"
    done
    rm -rf /tmp/sens_cache
}

phase_d() {
    echo "=== [PHASE D] Controlled E03 (Fixed shuffle=32) & E06 Volume Scaling w/ Exact Bytes ==="
    local scale_csv="${OUT_DIR}/batch_scaleout_fixed_shuffle.csv"
    echo "executors,run_index,executor_vcpus,total_vcpus,shuffle_partitions,elapsed_seconds,written_rows,speedup,parallel_efficiency" > "${scale_csv}"
    for w in 1 2 4; do
        kubectl -n wiki-obs scale statefulset spark-worker --replicas="${w}"
        kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
        wait_spark_workers "${w}"
        for r_idx in 1 2 3; do
            local rman="${OUT_DIR}/silver_chunks/e03_w${w}_r${r_idx}.json"
            local t0=$(date +%s)
            run_spark "${w}" "${DRIVER_MEM}" "${EXEC_MEM}" 32 silver_pageviews.py \
                --bucket "${BUCKET}" --region "${AWS_REGION}" \
                --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
                --start 2026-11-01T00 --end 2026-11-01T07 \
                --table lakehouse.silver.scaleout_fixed_p32 \
                --manifest-out "${rman}"
            local elapsed=$(( $(date +%s) - t0 ))
            local wrows=$(jq -r '.written_rows' "${rman}")
            local ec_vcpus=$((w * SPARK_EXEC_CORES))
            echo "${w},${r_idx},${ec_vcpus},${ec_vcpus},32,${elapsed},${wrows},0,0" >> "${scale_csv}"
        done
    done
    "${PYTHON_BIN}" - "${scale_csv}" <<'PY'
import csv, statistics, sys
from pathlib import Path
rows = list(csv.DictReader(Path(sys.argv[1]).open()))
by_w = {}
for r in rows:
    by_w.setdefault(int(r["executors"]), []).append(float(r["elapsed_seconds"]))
t1_med = statistics.median(by_w[1])
for r in rows:
    w = int(r["executors"])
    sp = t1_med / float(r["elapsed_seconds"])
    ef = sp / w
    r["speedup"] = f"{sp:.3f}"
    r["parallel_efficiency"] = f"{ef:.3f}"
with Path(sys.argv[1]).open("w", newline="") as fh:
    wtr = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
    wtr.writeheader()
    wtr.writerows(rows)
PY

    kubectl -n wiki-obs scale statefulset spark-worker --replicas=4
    kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
    wait_spark_workers 4
    local vol_csv="${OUT_DIR}/volume_scaling_with_bytes.csv"
    echo "window_label,start_hour,end_hour,days,executors,elapsed_seconds,hours_count,total_raw_rows,written_rows,compressed_bytes,uncompressed_bytes" > "${vol_csv}"
    for spec in "6h:2026-11-01T00:2026-11-01T05:0.25" "1d:2026-11-01T00:2026-11-01T23:1" "3d:2026-11-01T00:2026-11-03T23:3"; do
        IFS=: read -r lbl ws we wd <<< "${spec}"
        local vman="${OUT_DIR}/silver_chunks/e06_${lbl}.json"
        local t0=$(date +%s)
        run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 silver_pageviews.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start "${ws}" --end "${we}" --table lakehouse.silver.volume_fixed_k3s \
            --manifest-out "${vman}"
        local elapsed=$(( $(date +%s) - t0 ))
        "${PYTHON_BIN}" - "${OUT_DIR}/ingest_chunks" "${ws}" "${we}" "${vman}" "${vol_csv}" "${lbl}" "${wd}" "${elapsed}" <<'PY'
import json, pathlib, sys
from datetime import datetime, timezone
ic_dir, ws, we, vman_p, out_csv, lbl, wd, elapsed = sys.argv[1:]
vman = json.loads(pathlib.Path(vman_p).read_text())
t0 = datetime.strptime(ws, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")
t1 = datetime.strptime(we, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")
cbytes, ubytes = 0, 0
for p in sorted(pathlib.Path(ic_dir).glob("ingest_*.json")):
    for h in json.loads(p.read_text()).get("hours", []):
        if t0 <= h["utc_hour"] <= t1:
            cbytes += int(h.get("compressed_bytes", 0))
            ubytes += int(h.get("raw_bytes", 0))
with open(out_csv, "a") as fh:
    fh.write(f"{lbl},{ws},{we},{wd},4,{elapsed},{vman['existing_hours']},{vman['total_raw_rows']},{vman['written_rows']},{cbytes},{ubytes}\n")
PY
    done

    echo "=== [PHASE D2] O02 Iceberg Dry-Run Maintenance, E02 Storage Layout, O06 Compute Optimization ==="
    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 iceberg_maintenance.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --action compact --dry-run | tee "${OUT_DIR}/iceberg_maintenance.md"

    local t_lang_0=$(date +%s)
    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 silver_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start 2026-11-01T00 --end 2026-11-03T23 \
        --table lakehouse.silver.layout_day_lang --partition-layout day_lang --allow-partial
    local t_lang=$(( $(date +%s) - t_lang_0 ))

    local t_only_0=$(date +%s)
    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 silver_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start 2026-11-01T00 --end 2026-11-03T23 \
        --table lakehouse.silver.layout_day_only --partition-layout day_only --allow-partial
    local t_only=$(( $(date +%s) - t_only_0 ))

    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 32 benchmark_storage_layout.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --day-lang-table lakehouse.silver.layout_day_lang \
        --day-only-table lakehouse.silver.layout_day_only \
        --start-date 2026-11-01 --end-date 2026-11-03 \
        --runs 3 --write-seconds-day-lang "${t_lang}" --write-seconds-day-only "${t_only}" \
        --output-json "${OUT_DIR}/storage_layout.json" | tee "${OUT_DIR}/storage_layout.md"

    run_spark 4 "${DRIVER_MEM}" "${EXEC_MEM}" 64 benchmark_compute_optimization.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --table lakehouse.silver.pageviews_hourly \
        --start-date 2026-11-01 --end-date 2026-11-03 \
        --partitions 16,64,200 --runs 3 \
        --out-json "${OUT_DIR}/compute_optimization.json" \
        --out-csv "${OUT_DIR}/compute_optimization.csv" | tee "${OUT_DIR}/compute_optimization.md"
}

kafka_topic_sum() {
    local topic="$1"
    kubectl -n wiki-obs exec deployment/kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server 127.0.0.1:9092 --topic "${topic}" --time -1 2>/dev/null \
        | awk -F: '{sum+=$3} END{print sum+0}' || echo "0"
}

phase_e() {
    echo "=== [PHASE E] Distributed Streaming: Unsampled Parity (Gate 4), Sustained E04 (Gate 5), Isolated E05 (Gate 6) ==="
    local SERVER_NODE
    SERVER_NODE=$(kubectl get nodes -l 'wiki-obs/role=server' -o jsonpath='{.items[0].metadata.name}')
    kubectl uncordon "${SERVER_NODE}" >/dev/null 2>&1 || true
    # Scaling ClickHouse to 0 preserves published tables on the clickhouse-data PVC; phase_f verifies/republishes before serving.
    kubectl -n wiki-obs scale deployment clickhouse dashboard --replicas=0
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=3
    kubectl -n wiki-obs scale deployment kafka --replicas=1
    kubectl -n wiki-obs rollout status deployment/kafka --timeout=180s
    kubectl cordon "${SERVER_NODE}"
    kubectl -n wiki-obs rollout status statefulset/spark-worker --timeout=180s
    wait_spark_workers 3
    kubectl -n wiki-obs get pods -o wide | tee "${OUT_DIR}/stream_pods_topology.txt"

    # --- Gate 4: Unsampled 2026-11-01T00 Distributed Parity ---
    local P_TOPIC="wiki.stream.parity.${RUN_ID}"
    local P_CKPT="${RUN_ID}-parity-v2"
    kubectl -n wiki-obs exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
        --topic "${P_TOPIC}" --partitions 12 --replication-factor 1
    sleep 2
    SPARK_CONTAINER_NAME="wiki-obs-stream-parity-${RUN_ID}" \
    run_spark 3 1280m "${STREAM_EXEC_MEM}" 12 stream_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
        --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
        --topic "${P_TOPIC}" \
        --table lakehouse.streaming.parity_v2_pageviews \
        --events-table lakehouse.streaming.parity_v2_events \
        --completions-table lakehouse.streaming.parity_v2_completions \
        --source-status-table lakehouse.streaming.parity_v2_status \
        --reconcile-journal-table lakehouse.streaming.parity_v2_journal \
        --hourly-summary-table lakehouse.streaming.parity_v2_hourly_summary \
        --hourly-top-table lakehouse.streaming.parity_v2_hourly_top \
        --session-id "${P_CKPT}" \
        --checkpoint-name "${P_CKPT}" \
        --trigger-seconds 10 --shuffle-partitions 12 --max-offsets-per-trigger 200000 \
        > "${OUT_DIR}/stream_parity.log" 2>&1 &
    STREAM_PID=$!
    for _ in $(seq 1 30); do
        grep -q "STREAM STARTED" "${OUT_DIR}/stream_parity.log" && break
        sleep 3
    done
    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
        --topic "${P_TOPIC}" \
        --start 2026-11-01T00 --end 2026-11-01T00 \
        --rate-limit 5000 --max-events 0 \
        --run-id "${RUN_ID}-parity" \
        --manifest-out "${OUT_DIR}/parity_replay_manifest.json"
    local EXPECTED_PARITY_ROWS
    EXPECTED_PARITY_ROWS=$(( $(jq -r '.total_delivered' "${OUT_DIR}/parity_replay_manifest.json") + 1 ))
    echo "Unsampled parity replay delivered_with_completion=${EXPECTED_PARITY_ROWS}; waiting for Spark commit catch-up..."
    for _ in $(seq 1 120); do
        if "${PYTHON_BIN}" - "${OUT_DIR}/stream_parity.log" "${EXPECTED_PARITY_ROWS}" <<'PY'
import re, sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(errors="replace")
tot = sum(int(m[1]) for m in re.finditer(r"STREAM METRICS batch=\d+ input_rows=(\d+)", t))
sys.exit(0 if tot >= int(sys.argv[2]) else 1)
PY
        then
            break
        fi
        sleep 5
    done
    sleep 15
    stop_stream_job "wiki-obs-stream-parity-${RUN_ID}"

    run_spark 3 "${DRIVER_MEM}" "${EXEC_MEM}" 32 verify_boundary_and_parity.py \
        --mode parity --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --stream-warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
        --stream-table lakehouse.streaming.parity_v2_pageviews \
        --target-hour 2026-11-01T00 \
        --output-json "${OUT_DIR}/distributed_batch_stream_parity.json"

    # --- Gate 5: Sustained Distributed E04 Rate Bracket (250 / 800 / 3000 events/s) ---
    local E04_TOPIC="wiki.stream.e04sust.${RUN_ID}"
    local E04_CKPT="${RUN_ID}-e04sust"
    kubectl -n wiki-obs exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
        --topic "${E04_TOPIC}" --partitions 12 --replication-factor 1
    sleep 2
    SPARK_CONTAINER_NAME="wiki-obs-stream-e04sust-${RUN_ID}" \
    run_spark 3 1280m "${STREAM_EXEC_MEM}" 12 stream_pageviews.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
        --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
        --topic "${E04_TOPIC}" \
        --table lakehouse.streaming.e04_sust_pageviews \
        --events-table lakehouse.streaming.e04_sust_events \
        --completions-table lakehouse.streaming.e04_sust_completions \
        --source-status-table lakehouse.streaming.e04_sust_status \
        --reconcile-journal-table lakehouse.streaming.e04_sust_journal \
        --hourly-summary-table lakehouse.streaming.e04_sust_hourly_summary \
        --hourly-top-table lakehouse.streaming.e04_sust_hourly_top \
        --checkpoint-name "${E04_CKPT}" \
        --trigger-seconds 15 --shuffle-partitions 12 --max-offsets-per-trigger 30000 \
        > "${OUT_DIR}/stream_e04_sustained.log" 2>&1 &
    STREAM_PID=$!
    for _ in $(seq 1 30); do
        grep -q "STREAM STARTED" "${OUT_DIR}/stream_e04_sustained.log" && break
        sleep 3
    done

    local LAG_FILE="${OUT_DIR}/e04_distributed_lag.jsonl"
    : > "${LAG_FILE}"
    : > "${OUT_DIR}/e04_stages_meta.jsonl"
    for spec in "low_250:250:35000:2026-11-01T00" "mid_800:800:110000:2026-11-01T01" "over_3000:3000:360000:2026-11-01T02"; do
        IFS=: read -r sname srsp smax shr <<< "${spec}"
        local s_t0=$(date +%s)
        local prev_hwm
        prev_hwm=$(kafka_topic_sum "${E04_TOPIC}")
        touch /tmp/e04_obs_run
        (
            while [[ -f /tmp/e04_obs_run ]]; do
                local ts hwm comm
                ts=$(date +%s.%N)
                hwm=$(kafka_topic_sum "${E04_TOPIC}")
                comm=$("${PYTHON_BIN}" - "${OUT_DIR}/stream_e04_sustained.log" <<'PY'
import re, sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(errors="replace")
print(sum(int(m[1]) for m in re.finditer(r"STREAM METRICS batch=\d+ input_rows=(\d+)", t)))
PY
                )
                echo "{\"ts\":${ts},\"stage\":\"${sname}\",\"hwm\":${hwm},\"committed\":${comm},\"backlog\":$((hwm - comm))}" >> "${LAG_FILE}"
                sleep 5
            done
        ) &
        local obs_pid=$!

        docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
            -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
            --topic "${E04_TOPIC}" \
            --start "${shr}" --end "${shr}" \
            --rate-limit "${srsp}" --max-events "${smax}" \
            --run-id "${RUN_ID}-e04-${sname}" \
            --manifest-out "${OUT_DIR}/e04_${sname}.json"
        local p_end=$(date +%s)
        local target_hwm=$(( prev_hwm + smax + 1 ))
        for _ in $(seq 1 90); do
            local cur_comm
            cur_comm=$("${PYTHON_BIN}" - "${OUT_DIR}/stream_e04_sustained.log" <<'PY'
import re, sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(errors="replace")
print(sum(int(m[1]) for m in re.finditer(r"STREAM METRICS batch=\d+ input_rows=(\d+)", t)))
PY
            )
            if (( cur_comm >= target_hwm )); then
                break
            fi
            sleep 5
        done
        local d_end=$(date +%s)
        rm -f /tmp/e04_obs_run
        wait "${obs_pid}" || true
        echo "{\"stage\":\"${sname}\",\"target_rps\":${srsp},\"events\":${smax},\"producer_sec\":$((p_end - s_t0)),\"drain_sec\":$((d_end - p_end))}" >> "${OUT_DIR}/e04_stages_meta.jsonl"
    done
    stop_stream_job "wiki-obs-stream-e04sust-${RUN_ID}"

    # --- Gate 6: Isolated E05 Trials (Worker-Only, Driver-Only, Kafka Broker Loss) ---
    run_isolated_e05() {
        local kind="$1"
        local topic="wiki.stream.e05.${kind}.${RUN_ID}"
        local ckpt="${RUN_ID}-e05-${kind}"
        local slogs="${OUT_DIR}/stream_e05_${kind}.log"
        kubectl -n wiki-obs exec deployment/kafka -- /opt/kafka/bin/kafka-topics.sh \
            --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
            --topic "${topic}" --partitions 12 --replication-factor 1
        sleep 2
        SPARK_CONTAINER_NAME="wiki-obs-stream-e05-${kind}-${RUN_ID}" \
        run_spark 3 1280m "${STREAM_EXEC_MEM}" 12 stream_pageviews.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
            --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
            --topic "${topic}" \
            --table "lakehouse.streaming.e05_${kind}_pageviews" \
            --events-table "lakehouse.streaming.e05_${kind}_events" \
            --completions-table "lakehouse.streaming.e05_${kind}_completions" \
            --source-status-table "lakehouse.streaming.e05_${kind}_status" \
            --reconcile-journal-table "lakehouse.streaming.e05_${kind}_journal" \
            --hourly-summary-table "lakehouse.streaming.e05_${kind}_hourly_summary" \
            --hourly-top-table "lakehouse.streaming.e05_${kind}_hourly_top" \
            --checkpoint-name "${ckpt}" \
            --trigger-seconds 5 --shuffle-partitions 12 --max-offsets-per-trigger 20000 \
            > "${slogs}" 2>&1 &
        STREAM_PID=$!
        for _ in $(seq 1 30); do
            grep -q "STREAM STARTED" "${slogs}" && break
            sleep 3
        done

        docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
            -v "${OUT_DIR}:${OUT_DIR}" "${REPLAY_IMG}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
            --topic "${topic}" \
            --start 2026-11-01T00 --end 2026-11-01T00 \
            --rate-limit 500 --max-events 10000 --report-ground-truth \
            --run-id "${RUN_ID}-e05-${kind}" \
            --manifest-out "${OUT_DIR}/e05_${kind}_replay.json" &
        local rpid=$!
        sleep 8
        local t_fault=$(date +%s)
        local t_rec=0
        if [[ "${kind}" == "worker" ]]; then
            kubectl -n wiki-obs delete pod spark-worker-2 --force --grace-period=0 || true
            kubectl -n wiki-obs wait --for=condition=Ready pod/spark-worker-2 --timeout=120s
            t_rec=$(date +%s)
            wait "${rpid}" || true
        elif [[ "${kind}" == "driver" ]]; then
            docker kill "wiki-obs-stream-e05-${kind}-${RUN_ID}" >/dev/null 2>&1 || true
            wait "${STREAM_PID}" >/dev/null 2>&1 || true
            STREAM_PID=""
            wait "${rpid}" || true
            sleep 2
            t_rec=$(date +%s)
            SPARK_CONTAINER_NAME="wiki-obs-stream-e05-${kind}-b-${RUN_ID}" \
            run_spark 3 1280m "${STREAM_EXEC_MEM}" 12 stream_pageviews.py \
                --bucket "${BUCKET}" --region "${AWS_REGION}" \
                --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
                --bootstrap-servers "${CONTROL_PRIVATE_IP}:19092" \
                --topic "${topic}" \
                --table "lakehouse.streaming.e05_${kind}_pageviews" \
                --events-table "lakehouse.streaming.e05_${kind}_events" \
                --completions-table "lakehouse.streaming.e05_${kind}_completions" \
                --source-status-table "lakehouse.streaming.e05_${kind}_status" \
                --reconcile-journal-table "lakehouse.streaming.e05_${kind}_journal" \
                --hourly-summary-table "lakehouse.streaming.e05_${kind}_hourly_summary" \
                --hourly-top-table "lakehouse.streaming.e05_${kind}_hourly_top" \
                --checkpoint-name "${ckpt}" \
                --trigger-seconds 5 --shuffle-partitions 12 --max-offsets-per-trigger 20000 \
                >> "${slogs}" 2>&1 &
            STREAM_PID=$!
        elif [[ "${kind}" == "broker" ]]; then
            kubectl uncordon "${SERVER_NODE}" >/dev/null 2>&1 || true
            kubectl -n wiki-obs delete pod -l app=kafka --force --grace-period=0 || true
            kubectl -n wiki-obs rollout status deployment/kafka --timeout=180s
            kubectl cordon "${SERVER_NODE}" >/dev/null 2>&1 || true
            t_rec=$(date +%s)
            wait "${rpid}" || true
        fi

        local target_ev=10001
        if [[ "${kind}" == "broker" ]]; then
            target_ev=999999 # broker RF=1 emptyDir loses uncommitted data; wait 45s instead
            sleep 45
        else
            for _ in $(seq 1 40); do
                if "${PYTHON_BIN}" - "${slogs}" "${target_ev}" <<'PY'
import re, sys
from pathlib import Path
t = Path(sys.argv[1]).read_text(errors="replace")
tot = sum(int(m[1]) for m in re.finditer(r"STREAM METRICS batch=\d+ input_rows=(\d+)", t))
sys.exit(0 if tot >= int(sys.argv[2]) else 1)
PY
                then
                    break
                fi
                sleep 4
            done
        fi
        local t_end=$(date +%s)
        stop_stream_job "wiki-obs-stream-e05-${kind}-${RUN_ID}"
        stop_stream_job "wiki-obs-stream-e05-${kind}-b-${RUN_ID}"
        local rec_sec=$(( t_end - t_fault ))
        local exp_args=()
        if [[ "${kind}" != "broker" ]] && [[ -s "${OUT_DIR}/e05_${kind}_replay.json" ]]; then
            local exp_views
            exp_views=$(jq -r '.hours[0].expected_total_views // empty' "${OUT_DIR}/e05_${kind}_replay.json" || true)
            if [[ -n "${exp_views}" ]]; then
                exp_args=(--expected-total-views "${exp_views}" --expected-distinct-hours 1)
            fi
        fi
        set +e
        run_spark 3 1280m "${STREAM_EXEC_MEM}" 12 verify_streaming_recovery.py \
            --bucket "${BUCKET}" --region "${AWS_REGION}" \
            --catalog-type hadoop --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
            --table "lakehouse.streaming.e05_${kind}_pageviews" \
            --events-table "lakehouse.streaming.e05_${kind}_events" \
            --completions-table "lakehouse.streaming.e05_${kind}_completions" \
            --checkpoint-name "${ckpt}" \
            --recovery-seconds "${rec_sec}" --skip-checkpoint-parity \
            "${exp_args[@]}" \
            | tee "${OUT_DIR}/e05_${kind}_verify.md"
        local vrc=$?
        set -e
        echo "{\"kind\":\"${kind}\",\"fault_ts\":${t_fault},\"restart_ts\":${t_rec},\"end_ts\":${t_end},\"recovery_sec\":${rec_sec},\"verify_rc\":${vrc}}" > "${OUT_DIR}/e05_${kind}_recovery.json"
    }

    run_isolated_e05 worker
    run_isolated_e05 driver
    run_isolated_e05 broker

    kubectl uncordon "${SERVER_NODE}"
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=0
    kubectl -n wiki-obs scale deployment kafka --replicas=0
}

phase_f() {
    echo "=== [PHASE F] Pinned 720h ClickHouse Serve, Corrected E01, Q04 EN/VI, Event Logs ==="
    local SERVER_NODE
    SERVER_NODE=$(kubectl get nodes -l 'wiki-obs/role=server' -o jsonpath='{.items[0].metadata.name}')
    kubectl uncordon "${SERVER_NODE}" >/dev/null 2>&1 || true
    kubectl -n wiki-obs scale statefulset spark-worker --replicas=0
    kubectl -n wiki-obs scale deployment kafka --replicas=0
    kubectl -n wiki-obs scale deployment clickhouse dashboard --replicas=1
    kubectl -n wiki-obs rollout status deployment/clickhouse --timeout=180s
    kubectl -n wiki-obs rollout status deployment/dashboard --timeout=180s

    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp "${SERVING_IMG}" \
        python /app/migrations.py --host 127.0.0.1 --port 8123 --database wiki_obs --user wiki_obs

    # Strict snapshot-pinned load of FULL 30-day (720h) month — NO --ignore-manifest
    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${OUT_DIR}:/evidence:ro" "${SERVING_IMG}" \
        python /app/load_clickhouse.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
        --catalog-type hadoop --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --require-manifest --manifest-uri /evidence/gold_publication_manifest.json \
        --batch-rows 200000 \
        --start-date "${START_DATE}" --end-date "${END_DATE}" | tee "${OUT_DIR}/clickhouse_batch_load.txt"

    # Publish distributed unsampled 2026-11-01T00 replay stream generation
    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp "${SERVING_IMG}" \
        python /app/stream_publisher.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --session-id "${RUN_ID}-parity-v2" \
        --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
        --ch-host 127.0.0.1 --ch-port 8123 --ch-user wiki_obs --ch-db wiki_obs \
        --once | tee "${OUT_DIR}/clickhouse_stream_publish.txt"

    kubectl -n wiki-obs exec deployment/clickhouse -- clickhouse-client --database wiki_obs \
        --query "SELECT * FROM publication_log FORMAT Vertical" > "${OUT_DIR}/publication_log.txt"
    kubectl -n wiki-obs exec deployment/clickhouse -- clickhouse-client --database wiki_obs \
        --query "SELECT * FROM stream_publication_log FORMAT Vertical" > "${OUT_DIR}/stream_publication_log.txt"

    # Corrected E01 against pinned 30d ClickHouse generation
    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
        python /app/benchmark_raw_vs_preagg.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
        --target-date 2026-11-01 --runs 3 --mode all \
        --output-json "${OUT_DIR}/e01_raw_vs_preagg.json" | tee "${OUT_DIR}/e01_raw_vs_preagg.md"

    # Q04 full-month SQL suite (both EN and VI)
    for lang in en vi; do
        docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
            python /app/run_query_suite.py \
            --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
            --start-date "${START_DATE}" --end-date "${END_DATE}" --language "${lang}" \
            --output-json "${OUT_DIR}/query_suite_${lang}.json" | tee "${OUT_DIR}/query_suite_${lang}.md"
    done

    # Extract top burst examples (including checking sustained/recurring/short_lived presence)
    docker run --rm -i --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp -v "${OUT_DIR}:${OUT_DIR}" "${SERVING_IMG}" \
        python - "${OUT_DIR}/a06_historical_bursts.json" <<'PY'
import json, sys
from pathlib import Path
import clickhouse_connect
sys.path.insert(0, "/app")
from migrations import resolve_active_generation

ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
gen = resolve_active_generation(ch, database="wiki_obs")
tbl = f"{gen['table_prefix']}gold_attention_bursts"
classes = ch.query(f"SELECT language, attention_type, count() AS rows, sum(hourly_views) AS views FROM wiki_obs.{tbl} GROUP BY language, attention_type ORDER BY language, rows DESC").result_rows
examples = {}
for atype in ("short_lived", "sustained", "recurring"):
    examples[atype] = [
        list(r) for r in ch.query(
            f"SELECT event_hour, language, page_title, hourly_views, baseline_mean, z_score, growth_ratio, burst_duration_hours, episode_count FROM wiki_obs.{tbl} WHERE attention_type = %(t)s ORDER BY z_score DESC LIMIT 5",
            parameters={"t": atype},
        ).result_rows
    ]
Path(sys.argv[1]).write_text(json.dumps({"generation": gen["generation_id"], "classes": [list(c) for c in classes], "examples": examples}, default=str, indent=2) + "\n")
print("BURST_CLASSES:", classes)
PY

    "${PYTHON_BIN}" scripts/parse_spark_event_logs.py \
        --input "${EVENT_LOG_DIR}" \
        --out-md "${OUT_DIR}/spark_event_logs_analysis.md" \
        --out-json "${OUT_DIR}/spark_event_logs_analysis.json"

    curl -fsS "http://127.0.0.1:8501/_stcore/health" -o "${OUT_DIR}/dashboard_health.txt"
    docker run --rm --network host "${DOCKER_ENV_ARGS[@]}" -u "$(id -u):$(id -g)" -e HOME=/tmp "${SERVING_IMG}" \
        python /app/load_clickhouse.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --ch-host 127.0.0.1 --ch-port 8123 --database wiki_obs --ch-user wiki_obs \
        --verify-active-generation
    echo "PHASE F COMPLETED; dashboard live on :8501 for Playwright capture."
    echo "Collect logs and artifacts from ${OUT_DIR} (results/${RUN_ID}/) off the controller before cluster teardown."
}

case "${PHASE}" in
    build) phase_build ;;
    c) phase_c ;;
    d) phase_d ;;
    e) phase_e ;;
    f) phase_f ;;
    all)
        phase_build
        phase_c
        phase_d
        phase_e
        phase_f
        ;;
    *) echo "Unknown PHASE=${PHASE}" >&2; exit 2 ;;
esac
