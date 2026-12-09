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

mkdir -p "${OUT_DIR}"
LOG_FILE="${OUT_DIR}/pipeline.log"

exec > >(tee -a "${LOG_FILE}") 2>&1

# Cancel the 240-minute OS watchdog from user_data; trap EXIT owns shutdown now.
sudo shutdown -c 2>/dev/null || true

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
    local stream_pid="${3:-}"
    for _ in $(seq 1 "${max_attempts}"); do
        if grep -q "STREAM STARTED" "${log_file}" 2>/dev/null; then
            echo "=== Spark streaming query started ==="
            return 0
        fi
        if grep -q "STREAM TERMINATED" "${log_file}" 2>/dev/null; then
            echo "ERROR: Spark streaming query terminated before starting:" >&2
            tail -n 40 "${log_file}" >&2 || true
            return 1
        fi
        if [[ -n "${stream_pid}" ]] && ! kill -0 "${stream_pid}" 2>/dev/null; then
            echo "ERROR: Spark streaming process (pid=${stream_pid}) exited before starting:" >&2
            tail -n 40 "${log_file}" >&2 || true
            return 1
        fi
        sleep 1
    done
    echo "ERROR: STREAM STARTED not seen within ${max_attempts}s:" >&2
    tail -n 40 "${log_file}" >&2 || true
    return 1
}

wait_for_stream_rows() {
    local log_file="$1"
    local target_rows="$2"
    local timeout_sec="${3:-300}"
    local stream_pid="${4:-}"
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
        if [[ -n "${stream_pid}" ]] && ! kill -0 "${stream_pid}" 2>/dev/null; then
            echo "ERROR: Spark streaming process (pid=${stream_pid}) exited at ${total}/${target_rows} rows:" >&2
            tail -n 40 "${log_file}" >&2 || true
            return 1
        fi
        sleep 2
    done
    echo "ERROR: Streaming timed out at ${total}/${target_rows} rows within ${timeout_sec}s:" >&2
    tail -n 40 "${log_file}" >&2 || true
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
            START_DATE="${c_start}" END_DATE="${c_end}"
        cur_epoch=$((chunk_end_epoch + 86400))
    done
}

cleanup_and_upload() {
    local exit_code=$?
    echo "=== [$(date -u +%FT%TZ)] Pipeline exited with code ${exit_code} ==="

    docker rm -f wiki-obs-spark-stream >/dev/null 2>&1 || true
    make stream-down || true
    make serving-down || true

    echo "=== Uploading artifacts to s3://${BUCKET}/experiments/${RUN_ID}/ ==="
    local aws_mount=()
    if [[ -d "${HOME}/.aws" ]]; then
        aws_mount=(-v "${HOME}/.aws:/tmp/.aws:ro" -e "AWS_PROFILE=${AWS_PROFILE}" -e "AWS_SDK_LOAD_CONFIG=1")
    fi

    local upload_ok=false
    if docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        "${aws_mount[@]}" \
        -v "$(pwd)/${OUT_DIR}:/results:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /results "s3://${BUCKET}/experiments/${RUN_ID}/" \
        --region "${AWS_REGION}"; then
        upload_ok=true
    else
        echo "ERROR: S3 upload failed for ${OUT_DIR}; keeping EC2 alive to avoid losing local results." >&2
    fi

    if [[ "${AUTO_SHUTDOWN}" == "true" && "${upload_ok}" == "true" ]]; then
        echo "=== Auto-shutdown enabled. Terminating EC2 in 10s... ==="
        sleep 10
        sudo shutdown -h now
    fi
}

trap cleanup_and_upload EXIT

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
RECOVERY_REPLAY_LOG="${OUT_DIR}/recovery_replay.log"
RATE_CSV="${OUT_DIR}/streaming_rate.csv"
STREAM_TABLE="lakehouse.streaming.pageviews_${RUN_ID//[^a-zA-Z0-9_]/_}"
make stream-up
wait_for_healthy wiki-obs-kafka
docker exec wiki-obs-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic wiki.pageviews.raw \
    --partitions 16 \
    --replication-factor 1

make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    SHUFFLE_PARTITIONS="${STREAM_SHUFFLE_PARTITIONS}" \
    EXTRA_ARGS="--table ${STREAM_TABLE} --checkpoint-name ${RUN_ID} --trigger-seconds ${STREAM_TRIGGER_SECONDS}" \
    > "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
wait_for_stream_started "${STREAM_LOG}" 60 "${STREAM_PID}"

cumulative_rows=0
for rate in 2000 10000 0; do
    echo "=== Replay rate=${rate} events/s ===" | tee -a "${STREAM_LOG}"
    make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START="${START_DATE}T00" END="${START_DATE}T00" \
        EXTRA_ARGS="--rate-limit ${rate} --max-events 50000" \
        | tee -a "${RECOVERY_REPLAY_LOG}"
    cumulative_rows=$((cumulative_rows + 50000))
    wait_for_stream_rows "${STREAM_LOG}" "${cumulative_rows}" 300 "${STREAM_PID}"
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
RECOVERY_END_HOUR="${START_DATE}T00"
RECOVERY_EVENTS=50000
EXPECTED_HOURS=1
if [[ "${END_HOUR}" > "${START_DATE}T00" ]]; then
    RECOVERY_END_HOUR="${START_DATE}T01"
    RECOVERY_EVENTS=100000
    EXPECTED_HOURS=2
fi

make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START="${START_DATE}T00" END="${RECOVERY_END_HOUR}" \
    EXTRA_ARGS="--rate-limit 5000 --max-events 50000" \
    >> "${RECOVERY_REPLAY_LOG}" 2>&1 &
REPLAY_BG_PID=$!
sleep 4
docker kill wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true
wait "${REPLAY_BG_PID}" || true
cat "${RECOVERY_REPLAY_LOG}" >> "${STREAM_LOG}"
cumulative_rows=$((cumulative_rows + RECOVERY_EVENTS))

echo "=== Resuming consumer from S3 checkpoint ${RUN_ID} ===" | tee -a "${STREAM_LOG}"
t_resume_start=$(date +%s)
make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    SHUFFLE_PARTITIONS="${STREAM_SHUFFLE_PARTITIONS}" \
    EXTRA_ARGS="--table ${STREAM_TABLE} --checkpoint-name ${RUN_ID} --trigger-seconds ${STREAM_TRIGGER_SECONDS}" \
    >> "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
wait_for_stream_rows "${STREAM_LOG}" "${cumulative_rows}" 300 "${STREAM_PID}"
recovery_seconds=$(( $(date +%s) - t_resume_start ))

docker stop wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true
make stream-down

read -r expected_keys expected_total_views < <(awk '/REPLAY GROUND_TRUTH/ {
    h=""; k=0; v=0;
    for (i=1; i<=NF; i++) {
        if ($i ~ /^hour=/) { split($i, a, "="); h=a[2]; }
        else if ($i ~ /^distinct_keys=/) { split($i, a, "="); k=a[2]; }
        else if ($i ~ /^total_views=/) { split($i, a, "="); v=a[2]; }
    }
    if (h != "") {
        keys_by_hour[h] = k + 0;
        views_by_hour[h] = v + 0;
    }
} END {
    sk=0; sv=0;
    for (h in keys_by_hour) { sk += keys_by_hour[h]; sv += views_by_hour[h]; }
    print sk, sv;
}' "${RECOVERY_REPLAY_LOG}")

VERIFY_EXTRA_ARGS="--table ${STREAM_TABLE} --recovery-seconds ${recovery_seconds}"
if [[ "${expected_keys}" -gt 0 ]]; then
    VERIFY_EXTRA_ARGS="${VERIFY_EXTRA_ARGS} --expected-keys ${expected_keys} --expected-total-views ${expected_total_views} --expected-distinct-hours ${EXPECTED_HOURS}"
fi

make spark-verify-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CHECKPOINT_NAME="${RUN_ID}" \
    EXTRA_ARGS="${VERIFY_EXTRA_ARGS}" \
    | tee "${OUT_DIR}/failure_recovery.md"

# 7. Experiment E: ClickHouse load + Raw vs Preaggregated benchmark
make serving-up
wait_for_healthy wiki-obs-clickhouse
make serving-load BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START_DATE="${START_DATE}" END_DATE="${END_DATE}"
make serving-bench BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    TARGET_DATE="${START_DATE}" \
    | tee "${OUT_DIR}/raw_vs_preagg.md"
make serving-down

echo "=== [$(date -u +%FT%TZ)] All cloud experiments completed successfully ==="
