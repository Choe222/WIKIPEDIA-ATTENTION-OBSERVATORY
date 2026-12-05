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
    for _ in $(seq 1 "${max_attempts}"); do
        if grep -q "STREAM STARTED" "${log_file}" 2>/dev/null; then
            echo "=== Spark streaming query started ==="
            return 0
        fi
        sleep 1
    done
    echo "WARNING: STREAM STARTED not seen within ${max_attempts}s, continuing..." >&2
    return 0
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

    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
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

echo "=== [$(date -u +%FT%TZ)] Starting cloud experiment run: ${RUN_ID} ==="
echo "Range: hours=${START_HOUR}..${END_HOUR}, dates=${START_DATE}..${END_DATE}, workers=${WORKERS}"

# 1. Build all images
make ingest-build spark-build replay-build serving-build

# 2. Parallel ingestion into S3 raw layer
make ingest-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" WORKERS="${WORKERS}" \
    START="${START_HOUR}" END="${END_HOUR}"

# 3. Experiment A: Storage layout comparison (day_lang vs day_only)
LAYOUT_FILE="${OUT_DIR}/storage_layout.csv"
echo "layout,table,elapsed_seconds" > "${LAYOUT_FILE}"
for layout in day_lang day_only; do
    tbl="lakehouse.silver.pageviews_hourly"
    if [[ "${layout}" == "day_only" ]]; then
        tbl="lakehouse.silver.pageviews_hourly_day_only"
    fi
    t0=$(date +%s)
    make spark-silver BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START="${START_HOUR}" END="${END_HOUR}" \
        EXTRA_ARGS="--table ${tbl} --partition-layout ${layout}"
    t1=$(date +%s)
    echo "${layout},${tbl},$((t1 - t0))" >> "${LAYOUT_FILE}"
done

# 4. Gold attention metrics
make spark-gold BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START_DATE="${START_DATE}" END_DATE="${END_DATE}"

# 5. Experiment B: Batch scale-out (1, 2, 4, 8, 16 cores)
SCALE_FILE="${OUT_DIR}/batch_scaleout.csv"
echo "cores,shuffle_partitions,elapsed_seconds" > "${SCALE_FILE}"
for cores in 1 2 4 8 16; do
    parts=$((cores * 4))
    t0=$(date +%s)
    make spark-silver BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        SPARK_MASTER="local[${cores}]" \
        SHUFFLE_PARTITIONS="${parts}" \
        START="${START_HOUR}" END="${END_HOUR}"
    t1=$(date +%s)
    echo "${cores},${parts},$((t1 - t0))" >> "${SCALE_FILE}"
done

# 6. Experiment C & D: Streaming rate + Failure recovery
STREAM_LOG="${OUT_DIR}/streaming_experiments.log"
make stream-up
wait_for_healthy wiki-obs-kafka

make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    EXTRA_ARGS="--checkpoint-name ${RUN_ID} --trigger-seconds 10" \
    > "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
wait_for_stream_started "${STREAM_LOG}"

for rate in 2000 10000 0; do
    echo "=== Replay rate=${rate} events/s ===" | tee -a "${STREAM_LOG}"
    make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START="${START_HOUR}" END="${START_HOUR}" \
        EXTRA_ARGS="--rate-limit ${rate} --max-events 50000"
    sleep 15
done

echo "=== Failure recovery test: killing consumer container ===" | tee -a "${STREAM_LOG}"
docker kill wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true

echo "=== Resuming consumer from S3 checkpoint ${RUN_ID} ===" | tee -a "${STREAM_LOG}"
make spark-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    EXTRA_ARGS="--checkpoint-name ${RUN_ID} --trigger-seconds 10" \
    >> "${STREAM_LOG}" 2>&1 &
STREAM_PID=$!
sleep 45
docker stop wiki-obs-spark-stream || true
wait "${STREAM_PID}" || true
make stream-down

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
