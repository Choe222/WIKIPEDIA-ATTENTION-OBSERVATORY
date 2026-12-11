#!/usr/bin/env bash
set -euo pipefail

: "${BUCKET:?ERROR: BUCKET is required}"
: "${START_HOUR:?ERROR: START_HOUR is required (e.g. 2026-11-01T00)}"
: "${END_HOUR:?ERROR: END_HOUR is required (e.g. 2026-11-01T23)}"
: "${START_DATE:?ERROR: START_DATE is required (e.g. 2026-11-01)}"
: "${END_DATE:?ERROR: END_DATE is required (e.g. 2026-11-01)}"

AWS_REGION="${AWS_REGION:-ap-southeast-2}"
AWS_PROFILE="${AWS_PROFILE:-wiki-obs}"
RUN_ID="${RUN_ID:-run-$(date -u +%Y%m%dT%H%M%SZ)}"
AUTO_SHUTDOWN="${AUTO_SHUTDOWN:-true}"
WORKERS="${WORKERS:-4}"
SILVER_CHUNK_DAYS="${SILVER_CHUNK_DAYS:-7}"
SCALE_END_HOUR="${SCALE_END_HOUR:-${START_DATE}T23}"
STREAM_SHUFFLE_PARTITIONS="${STREAM_SHUFFLE_PARTITIONS:-16}"
STREAM_TRIGGER_SECONDS="${STREAM_TRIGGER_SECONDS:-10}"
OUT_DIR="results/${RUN_ID}"
STREAM_SUFFIX=$(printf '%s' "${RUN_ID}" | sha256sum | cut -c1-16)
STREAM_TOPIC="wiki.pageviews.experiment.${STREAM_SUFFIX}"
STREAM_TABLE="lakehouse.streaming.experiment_${STREAM_SUFFIX}"
EVENTS_TABLE="lakehouse.streaming.events_${STREAM_SUFFIX}"

mkdir -p "${OUT_DIR}"
LOG_FILE="${OUT_DIR}/pipeline.log"

exec > >(tee -a "${LOG_FILE}") 2>&1

# Keep the independent OS watchdog armed even if this process hangs or is killed.

wait_for_healthy() {
    local container_name="$1"
    local max_attempts="${2:-45}"
    local status=""
    for _ in $(seq 1 "${max_attempts}"); do
        status=$(docker inspect -f '{{.State.Health.Status}}' "${container_name}" 2>/dev/null || echo "missing")
        if [[ "${status}" == "healthy" ]]; then
            echo "=== ${container_name} is healthy ==="
            return 0
        fi
        sleep 2
    done
    echo "ERROR: ${container_name} failed to become healthy (last status=${status})" >&2
    docker logs "${container_name}" --tail 30 2>&1 || true
    return 1
}

wait_for_stream_started() {
    local log_file="$1"
    local max_attempts="${2:-60}"
    for _ in $(seq 1 "${max_attempts}"); do
        if grep -q "STREAM STARTED" "${log_file}" 2>/dev/null; then
            echo "=== Spark streaming query started ==="
            return 0
        fi
        sleep 1
    done
    echo "ERROR: STREAM STARTED not seen within ${max_attempts}s" >&2
    return 1
}

wait_for_stream_rows() {
    local log_file="$1"
    local target_rows="$2"
    local timeout_sec="${3:-300}"
    local total=0
    local attempts=$((timeout_sec / 2))
    for _ in $(seq 1 "${attempts}"); do
        total=$(awk '/STREAM METRICS/ {
            for (i=1; i<=NF; i++) {
                if ($i ~ /^input_rows=/) { split($i, a, "="); s += a[2] }
            }
        } END { print s + 0 }' "${log_file}" 2>/dev/null || true)
        if [[ "${total}" -ge "${target_rows}" ]]; then
            echo "=== Streaming processed ${total}/${target_rows} cumulative rows ==="
            return 0
        fi
        sleep 2
    done
    echo "ERROR: Streaming reached ${total}/${target_rows} rows within ${timeout_sec}s" >&2
    return 1
}

run_chunked_silver() {
    local table_name="$1"
    local layout="$2"
    local start_hour="$3"
    local end_hour="$4"
    local chunk_days="$5"

    local start_d="${start_hour:0:10}"
    local start_h="${start_hour:11:2}"
    local end_d="${end_hour:0:10}"
    local end_h="${end_hour:11:2}"

    local cur_epoch end_epoch chunk_hours chunk_end_epoch c_start c_end
    cur_epoch=$(date -u -d "${start_d} ${start_h}:00:00" +%s)
    end_epoch=$(date -u -d "${end_d} ${end_h}:00:00" +%s)
    chunk_hours=$((chunk_days * 24))

    while [[ "${cur_epoch}" -le "${end_epoch}" ]]; do
        chunk_end_epoch=$((cur_epoch + (chunk_hours - 1) * 3600))
        if [[ "${chunk_end_epoch}" -gt "${end_epoch}" ]]; then
            chunk_end_epoch="${end_epoch}"
        fi
        c_start=$(date -u -d "@${cur_epoch}" +"%Y-%m-%dT%H")
        c_end=$(date -u -d "@${chunk_end_epoch}" +"%Y-%m-%dT%H")
        echo "--- Silver chunk (${layout} -> ${table_name}): ${c_start}..${c_end} ---"
        make spark-silver BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
            START="${c_start}" END="${c_end}" \
            EXTRA_ARGS="--table ${table_name} --partition-layout ${layout}"
        cur_epoch=$((chunk_end_epoch + 3600))
    done
}

run_chunked_gold() {
    local start_date="$1"
    local end_date="$2"
    local chunk_days="$3"

    local cur_epoch end_epoch chunk_end_epoch c_start c_end
    cur_epoch=$(date -u -d "${start_date} 00:00:00" +%s)
    end_epoch=$(date -u -d "${end_date} 00:00:00" +%s)

    while [[ "${cur_epoch}" -le "${end_epoch}" ]]; do
        chunk_end_epoch=$((cur_epoch + (chunk_days - 1) * 86400))
        if [[ "${chunk_end_epoch}" -gt "${end_epoch}" ]]; then
            chunk_end_epoch="${end_epoch}"
        fi
        c_start=$(date -u -d "@${cur_epoch}" +"%Y-%m-%d")
        c_end=$(date -u -d "@${chunk_end_epoch}" +"%Y-%m-%d")
        echo "--- Gold chunk: ${c_start}..${c_end} ---"
        make spark-gold BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
            START_DATE="${c_start}" END_DATE="${c_end}" \
            EXTRA_ARGS="--run-id ${RUN_ID}-${c_start} --no-update-latest"
        printf '%s,%s,%s\n' "${c_start}" "${c_end}" "${RUN_ID}-${c_start}" >> "${OUT_DIR}/gold_chunks.csv"
        cur_epoch=$((chunk_end_epoch + 86400))
    done
}

cleanup_and_upload() {
    local exit_code=$?
    echo "=== [$(date -u +%FT%TZ)] Pipeline exited with code ${exit_code} ==="

    timeout 30s docker rm -f wiki-obs-spark-stream >/dev/null 2>&1 || true
    timeout 30s make stream-down || true
    timeout 30s make serving-down || true

    echo "=== Uploading artifacts to s3://${BUCKET}/experiments/${RUN_ID}/ ==="
    local aws_mount=()
    if [[ -d "${HOME}/.aws" ]]; then
        aws_mount=(-v "${HOME}/.aws:/tmp/.aws:ro" -e "AWS_PROFILE=${AWS_PROFILE}" -e "AWS_SDK_LOAD_CONFIG=1")
    fi

    timeout 120s docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        "${aws_mount[@]}" \
        -v "$(pwd)/${OUT_DIR}:/results:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /results "s3://${BUCKET}/experiments/${RUN_ID}/" \
        --region "${AWS_REGION}" || echo "WARNING: S3 upload failed"

    if [[ "${AUTO_SHUTDOWN}" == "true" ]]; then
        echo "=== Auto-shutdown enabled. Terminating EC2 in 10s... ==="
        sleep 10
        sudo shutdown -h now
    fi
}

trap cleanup_and_upload EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "=== [$(date -u +%FT%TZ)] Starting cloud experiment run: ${RUN_ID} ==="
echo "Range: hours=${START_HOUR}..${END_HOUR}, dates=${START_DATE}..${END_DATE}, scale_end=${SCALE_END_HOUR}, workers=${WORKERS}"

# 1. Build all images
make ingest-build spark-build replay-build serving-build

# 2. Parallel ingestion into S3 raw layer
make ingest-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" WORKERS="${WORKERS}" \
    START="${START_HOUR}" END="${END_HOUR}"

# 3. Experiment A: Storage layout comparison (day_lang vs day_only: write + pruned read)
LAYOUT_WRITE_FILE="${OUT_DIR}/storage_layout_write.csv"
echo "layout,table,elapsed_seconds" > "${LAYOUT_WRITE_FILE}"

t0=$(date +%s)
run_chunked_silver "lakehouse.silver.pageviews_hourly" "day_lang" "${START_HOUR}" "${END_HOUR}" "${SILVER_CHUNK_DAYS}"
t1=$(date +%s)
echo "day_lang,lakehouse.silver.pageviews_hourly,$((t1 - t0))" >> "${LAYOUT_WRITE_FILE}"

t0=$(date +%s)
run_chunked_silver "lakehouse.silver.pageviews_hourly_day_only" "day_only" "${START_DATE}T00" "${END_DATE}T23" "${SILVER_CHUNK_DAYS}"
t1=$(date +%s)
echo "day_only,lakehouse.silver.pageviews_hourly_day_only,$((t1 - t0))" >> "${LAYOUT_WRITE_FILE}"

make spark-bench-layout BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START_DATE="${START_DATE}" END_DATE="${END_DATE}" \
    | tee "${OUT_DIR}/storage_layout_read.md"

# 4. Gold attention metrics (chunked by SILVER_CHUNK_DAYS for multi-month safety)
: > "${OUT_DIR}/gold_chunks.csv"
run_chunked_gold "${START_DATE}" "${END_DATE}" "${SILVER_CHUNK_DAYS}"

# 5. Experiment B: Batch scale-out (1, 2, 4, 8, 16 cores on representative 24h workload)
SCALE_FILE="${OUT_DIR}/batch_scaleout.csv"
echo "cores,shuffle_partitions,elapsed_seconds" > "${SCALE_FILE}"
for cores in 1 2 4 8 16; do
    parts=$((cores * 4))
    t0=$(date +%s)
    make spark-silver BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        SPARK_MASTER="local[${cores}]" \
        SHUFFLE_PARTITIONS="${parts}" \
        START="${START_DATE}T00" END="${SCALE_END_HOUR}" \
        EXTRA_ARGS="--table lakehouse.silver.scaleout_bench --partition-layout day_lang"
    t1=$(date +%s)
    echo "${cores},${parts},$((t1 - t0))" >> "${SCALE_FILE}"
done

# 6. Experiment C & D: Streaming rate + Failure recovery
STREAM_LOG="${OUT_DIR}/streaming_experiments.log"
RATE_CSV="${OUT_DIR}/streaming_rate.csv"
make stream-up
wait_for_healthy wiki-obs-kafka
docker exec wiki-obs-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic "${STREAM_TOPIC}" \
    --partitions 16 \
    --replication-factor 1

make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    SHUFFLE_PARTITIONS="${STREAM_SHUFFLE_PARTITIONS}" \
    EXTRA_ARGS="--checkpoint-name ${RUN_ID} --trigger-seconds ${STREAM_TRIGGER_SECONDS} --topic ${STREAM_TOPIC} --table ${STREAM_TABLE} --events-table ${EVENTS_TABLE}" \
    > "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
wait_for_stream_started "${STREAM_LOG}"

cumulative_rows=0
for rate in 2000 10000 0; do
    echo "=== Replay rate=${rate} events/s ===" | tee -a "${STREAM_LOG}"
    make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START="${START_DATE}T00" END="${START_DATE}T00" \
        EXTRA_ARGS="--rate-limit ${rate} --max-events 50000 --topic ${STREAM_TOPIC}"
    cumulative_rows=$((cumulative_rows + 50000))
    wait_for_stream_rows "${STREAM_LOG}" "${cumulative_rows}" 300
done

echo "batch_id,input_rows,input_rps,processed_rps,duration_ms,trigger_ms,falling_behind" > "${RATE_CSV}"
grep "STREAM METRICS" "${STREAM_LOG}" | awk -v trig="$((STREAM_TRIGGER_SECONDS * 1000))" '
{
  bid=""; rows=""; irps=""; prps=""; dur="";
  for (i=1; i<=NF; i++) {
    if ($i ~ /^batch=/) { split($i, a, "="); bid=a[2]; }
    else if ($i ~ /^input_rows=/) { split($i, a, "="); rows=a[2]; }
    else if ($i ~ /^input_rps=/) { split($i, a, "="); irps=a[2]; }
    else if ($i ~ /^processed_rps=/) { split($i, a, "="); prps=a[2]; }
    else if ($i ~ /^duration_ms=/) { split($i, a, "="); dur=a[2]; }
  }
  if (bid != "" && (rows + 0) > 0) {
    behind = ((dur + 0) > trig) ? "true" : "false";
    printf "%s,%s,%s,%s,%s,%d,%s\n", bid, rows, irps, prps, dur, trig, behind;
  }
}' >> "${RATE_CSV}" || true

echo "=== Failure recovery test: replay + mid-stream consumer kill ===" | tee -a "${STREAM_LOG}"
make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START="${START_DATE}T00" END="${START_DATE}T00" \
    EXTRA_ARGS="--rate-limit 5000 --max-events 100000 --topic ${STREAM_TOPIC} --report-ground-truth" \
    > "${OUT_DIR}/recovery_producer.log" 2>&1 &
REPLAY_BG_PID=$!
sleep 4
docker kill wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true
wait "${REPLAY_BG_PID}"
cumulative_rows=$((cumulative_rows + 100000))

echo "=== Resuming consumer from S3 checkpoint ${RUN_ID} ===" | tee -a "${STREAM_LOG}"
t_resume_start=$(date +%s)
make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    SHUFFLE_PARTITIONS="${STREAM_SHUFFLE_PARTITIONS}" \
    EXTRA_ARGS="--checkpoint-name ${RUN_ID} --trigger-seconds ${STREAM_TRIGGER_SECONDS} --topic ${STREAM_TOPIC} --table ${STREAM_TABLE} --events-table ${EVENTS_TABLE}" \
    >> "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
wait_for_stream_rows "${STREAM_LOG}" "${cumulative_rows}" 300
recovery_seconds=$(( $(date +%s) - t_resume_start ))

docker stop wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true
make stream-down

read -r expected_keys expected_views expected_hours < <(python3 - "${OUT_DIR}/recovery_producer.log" <<'PYTRUTH'
import json, sys
from pathlib import Path
rows = [json.loads(line.split("REPLAY GROUND_TRUTH ", 1)[1])
        for line in Path(sys.argv[1]).read_text().splitlines() if "REPLAY GROUND_TRUTH " in line]
if len(rows) != 1 or rows[0]["delivered"] != 100000:
    raise SystemExit("Recovery requires exactly 100000 delivered source records")
r = rows[0]
print(r["expected_keys"], r["expected_total_views"], r["expected_distinct_hours"])
PYTRUTH
)
make spark-verify-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CHECKPOINT_NAME="${RUN_ID}" \
    EXTRA_ARGS="--recovery-seconds ${recovery_seconds} --table ${STREAM_TABLE} --events-table ${EVENTS_TABLE} --expected-keys ${expected_keys} --expected-total-views ${expected_views} --expected-distinct-hours ${expected_hours}" \
    | tee "${OUT_DIR}/failure_recovery.md"

# 7. Experiment E: ClickHouse load + Raw vs Preaggregated benchmark
make serving-up
wait_for_healthy wiki-obs-clickhouse
while IFS=, read -r chunk_start chunk_end chunk_run; do
    make serving-load BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START_DATE="${chunk_start}" END_DATE="${chunk_end}" \
        EXTRA_ARGS="--require-manifest --manifest-uri s3://${BUCKET}/${WAREHOUSE_PREFIX:-iceberg-warehouse}/manifests/gold/${chunk_run}.json"
done < "${OUT_DIR}/gold_chunks.csv"
make serving-bench BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    TARGET_DATE="${START_DATE}" \
    | tee "${OUT_DIR}/raw_vs_preagg.md"
make serving-down

echo "=== [$(date -u +%FT%TZ)] All cloud experiments completed successfully ==="
