#!/usr/bin/env bash
# Autonomous one-shot AWS cloud experiment runner (C0-C6) designed to complete in < 10h
# within a configured budget and shut down the EC2 coordinator on completion.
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
if [[ -z "${AWS_PROFILE+x}" ]]; then
    if [[ -d "${HOME}/.aws" ]]; then
        AWS_PROFILE="wiki-obs"
    else
        AWS_PROFILE=""
    fi
fi

: "${BUDGET_USD:?Set BUDGET_USD for this run}"
MAX_COMPUTE_USD=$("${PYTHON_BIN}" - "${BUDGET_USD}" "${MAX_COMPUTE_USD:-}" <<'PYTHON'
import math
import sys
from scripts.experiment_plan import PLANNED_MAX_SHARE

budget = float(sys.argv[1])
compute = float(sys.argv[2]) if sys.argv[2] else budget * PLANNED_MAX_SHARE
if not math.isfinite(budget) or not 0 < compute <= budget:
    raise SystemExit("Expected a finite budget and 0 < MAX_COMPUTE_USD <= BUDGET_USD")
print(compute)
PYTHON
)
MAX_RUNTIME_MINUTES="${MAX_RUNTIME_MINUTES:-540}"  # 9h hard cap (< 10h)
RUN_ID="${RUN_ID:-oneshot-$(date -u +%Y%m%dT%H%M%SZ)}"
START_DATE="${START_DATE:-2026-11-01}"
END_DATE="${END_DATE:-2026-11-30}"
SILVER_START_HOUR="${SILVER_START_HOUR:-2026-10-25T00}"
SILVER_END_HOUR="${SILVER_END_HOUR:-2026-11-30T23}"
INGEST_EXTRA_START="${INGEST_EXTRA_START:-}"
INGEST_EXTRA_END="${INGEST_EXTRA_END:-}"
SCALEOUT_RUNS="${SCALEOUT_RUNS:-3}"
AUTO_SHUTDOWN="${AUTO_SHUTDOWN:-true}"
DRY_RUN="${DRY_RUN:-false}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse-glue}"
STREAM_WAREHOUSE_PREFIX="${STREAM_WAREHOUSE_PREFIX:-iceberg-warehouse}"
BUDGET_LEDGER_PATH="${BUDGET_LEDGER_PATH:-results/budget_ledger.json}"

BATCH_APP_ID="${BATCH_APP_ID:-}"
BATCH_EXECUTION_ROLE_ARN="${BATCH_EXECUTION_ROLE_ARN:-}"
STREAM_APP_ID="${STREAM_APP_ID:-}"
STREAM_EXECUTION_ROLE_ARN="${STREAM_EXECUTION_ROLE_ARN:-}"
WATCHDOG_LAMBDA_ARN="${WATCHDOG_LAMBDA_ARN:-}"
SCHEDULER_ROLE_ARN="${SCHEDULER_ROLE_ARN:-}"
KAFKA_PRIVATE_PORT="${KAFKA_PRIVATE_PORT:-19092}"

OUT_DIR="${OUT_DIR:-results/${RUN_ID}}"
mkdir -p "${OUT_DIR}"

if (( MAX_RUNTIME_MINUTES >= 600 )); then
    echo "ERROR: MAX_RUNTIME_MINUTES=${MAX_RUNTIME_MINUTES} must be strictly < 600 (< 10 hours)" >&2
    exit 2
fi

if [[ "${DRY_RUN}" == "true" ]]; then
    PLAN_JSON=$(
        "${PYTHON_BIN}" scripts/experiment_plan.py \
            --budget-usd "${BUDGET_USD}" \
            --bucket "${BUCKET}" \
            --start-date "${START_DATE}" \
            --end-date "${END_DATE}"
    )
    STREAM_PLAN_JSON=$(
        "${PYTHON_BIN}" scripts/run_emr_stream_experiments.py \
            --rates "100,200,400" \
            --speedup-factors "1,2,4" \
            --executors 2 \
            --deadline-minutes 30 \
            --fault-events 50000 \
            --dry-run
    )
    "${PYTHON_BIN}" - "${OUT_DIR}/one_shot_plan.json" "${RUN_ID}" "${AWS_REGION}" "${BUDGET_USD}" "${MAX_COMPUTE_USD}" "${MAX_RUNTIME_MINUTES}" "${SILVER_START_HOUR}" "${SILVER_END_HOUR}" "${PLAN_JSON}" "${STREAM_PLAN_JSON}" <<'PY'
import json
from pathlib import Path
import sys

out_path = Path(sys.argv[1])
payload = {
    "dry_run": True,
    "creates_resources": False,
    "run_id": sys.argv[2],
    "aws_region": sys.argv[3],
    "budget_usd": float(sys.argv[4]),
    "max_compute_usd": float(sys.argv[5]),
    "max_runtime_minutes": int(sys.argv[6]),
    "silver_window": {"start_hour": sys.argv[7], "end_hour": sys.argv[8]},
    "batch_and_overall_plan": json.loads(sys.argv[9]),
    "streaming_plan": json.loads(sys.argv[10]),
}
if not payload["batch_and_overall_plan"].get("approved_to_run"):
    raise SystemExit("experiment_plan rejected run within budget")
out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
print(json.dumps(payload, indent=2))
PY
    exit 0
fi

: "${BATCH_APP_ID:?ERROR: BATCH_APP_ID is required for live execution}"
: "${BATCH_EXECUTION_ROLE_ARN:?ERROR: BATCH_EXECUTION_ROLE_ARN is required for live execution}"
: "${STREAM_APP_ID:?ERROR: STREAM_APP_ID is required for live execution}"
: "${STREAM_EXECUTION_ROLE_ARN:?ERROR: STREAM_EXECUTION_ROLE_ARN is required for live execution}"

LOG_FILE="${OUT_DIR}/one_shot_cloud.log"
exec > >(tee -a "${LOG_FILE}") 2>&1

STREAM_SESSION_ID="${RUN_ID}-stream"
PROFILE_ARGS=()
DOCKER_AWS_FLAGS=()
if [[ -n "${AWS_PROFILE}" ]]; then
    PROFILE_ARGS=(--profile "${AWS_PROFILE}")
fi
if [[ -d "${HOME}/.aws" && -n "${AWS_PROFILE}" ]]; then
    DOCKER_AWS_FLAGS=(
        -v "${HOME}/.aws:/tmp/.aws:ro"
        -e "AWS_PROFILE=${AWS_PROFILE}"
        -e "AWS_SDK_LOAD_CONFIG=1"
    )
fi

if [[ "${AUTO_SHUTDOWN}" == "true" ]]; then
    echo "=== [$(date -u +%FT%TZ)] Arming OS watchdog shutdown in ${MAX_RUNTIME_MINUTES}m ==="
    sudo shutdown -h "+${MAX_RUNTIME_MINUTES}" "wiki-obs one-shot runtime ceiling reached" || true
fi

cleanup_and_shutdown() {
    local exit_code=$?
    set +e
    echo "=== [$(date -u +%FT%TZ)] Running C6 cleanup (original_rc=${exit_code}) ==="

    "${PYTHON_BIN}" scripts/stream_emr_controller.py \
        --ledger-path "${BUDGET_LEDGER_PATH}" \
        stop --session-id "${STREAM_SESSION_ID}" \
        --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" --stop-app >/dev/null 2>&1 || true

    "${PYTHON_BIN}" scripts/cost_ledger.py \
        --ledger-path "${BUDGET_LEDGER_PATH}" \
        reconcile --scope "experiment:${RUN_ID}" \
        --app-id "${BATCH_APP_ID}" --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" \
        --cancel-on-abort --fail-if-active >/dev/null 2>&1 || true

    "${PYTHON_BIN}" scripts/cost_ledger.py \
        --ledger-path "${BUDGET_LEDGER_PATH}" \
        summary --scope "experiment:${RUN_ID}" > "${OUT_DIR}/cleanup_report.json" 2>/dev/null || true

    docker compose -f streaming/docker-compose.cloud.yml down >/dev/null 2>&1 || true
    make serving-down >/dev/null 2>&1 || true

    local abs_out
    abs_out="$(cd "${OUT_DIR}" && pwd)"
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        "${DOCKER_AWS_FLAGS[@]}" \
        -v "${abs_out}:/results:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /results "s3://${BUCKET}/experiments/${RUN_ID}/" --region "${AWS_REGION}" || true

    if [[ "${AUTO_SHUTDOWN}" == "true" ]]; then
        echo "=== Auto-shutdown enabled; powering off EC2 in 10s ==="
        sleep 10
        sudo shutdown -h now || true
    fi
    return "${exit_code}"
}
trap cleanup_and_shutdown EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "=== [$(date -u +%FT%TZ)] Starting one-shot cloud suite RUN_ID=${RUN_ID} region=${AWS_REGION} budget=\$${BUDGET_USD} ==="

# 1. C0 live preflight + dry-run budget gate
"${PYTHON_BIN}" scripts/cloud_preflight.py \
    --live-aws --bucket "${BUCKET}" --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" \
    --batch-app-id "${BATCH_APP_ID}" --stream-app-id "${STREAM_APP_ID}" \
    | tee "${OUT_DIR}/c0_live_preflight.json"

"${PYTHON_BIN}" scripts/experiment_plan.py \
    --budget-usd "${BUDGET_USD}" --bucket "${BUCKET}" \
    --start-date "${START_DATE}" --end-date "${END_DATE}" \
    | tee "${OUT_DIR}/c0_experiment_plan.json"

# 2. Build runtime images & upload immutable EMR JARs/artifacts
make ingest-build spark-build replay-build serving-build
mkdir -p "${OUT_DIR}/staged_jars"
docker run --rm -u "$(id -u):$(id -g)" -v "${PWD}/${OUT_DIR}/staged_jars:/out" "${SPARK_IMG:-wiki-obs-spark:0.1}" \
    bash -lc 'cp /opt/spark/jars/spark-sql-kafka-0-10_2.12-*.jar /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-*.jar /opt/spark/jars/kafka-clients-*.jar /opt/spark/jars/commons-pool2-*.jar /out/'

abs_jars="$(cd "${OUT_DIR}/staged_jars" && pwd)"
docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
    "${DOCKER_AWS_FLAGS[@]}" \
    -v "${abs_jars}:/jars:ro" \
    docker.io/amazon/aws-cli:2.43.2 \
    s3 sync /jars "s3://${BUCKET}/jars/emr-7.8.0/" --region "${AWS_REGION}"

JOB_ROOT=$(
    "${PYTHON_BIN}" scripts/emr_artifacts.py \
        --bucket "${BUCKET}" --region "${AWS_REGION}" "${PROFILE_ARGS[@]}"
)
printf '%s\n' "${JOB_ROOT}" > "${OUT_DIR}/artifact_uri.txt"

# 3. Optional additional raw Wikimedia ingestion (when INGEST_EXTRA_START/END are set)
if [[ -n "${INGEST_EXTRA_START}" && -n "${INGEST_EXTRA_END}" ]]; then
    make ingest-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" WORKERS=4 \
        START="${INGEST_EXTRA_START}" END="${INGEST_EXTRA_END}" \
        EXTRA_ARGS="--allow-missing --manifest-out ${OUT_DIR}/extra_ingestion_manifest.json"
fi

# 4. C1 Smoke, C3 Batch Scale-Out (1/2/4 x SCALEOUT_RUNS), C5 Layout (day_lang vs day_only), Volume (E06)
export BUCKET AWS_REGION APP_ID="${BATCH_APP_ID}" EXECUTION_ROLE_ARN="${BATCH_EXECUTION_ROLE_ARN}"
export WAREHOUSE_PREFIX MAX_COMPUTE_USD SCALEOUT_RUNS BUDGET_LEDGER_PATH

for sub_mode in smoke scaleout layout volume; do
    RUN_ID="${RUN_ID}" MODE="${sub_mode}" OUT_DIR="${OUT_DIR}" \
        BUDGET_SCOPE="experiment:${RUN_ID}" bash scripts/run_distributed_emr.sh
done

# 5. Full Silver + Gold window build and O01/O02/O06 compute optimization on EMR Serverless
START_MONTH="${SILVER_START_HOUR:0:7}" END_MONTH="${END_DATE:0:7}" \
    BATCH_EXECUTORS="${BATCH_EXECUTORS:-4}" BATCH_SHUFFLE_PARTITIONS="${BATCH_SHUFFLE_PARTITIONS:-64}" \
    RUN_ID="${RUN_ID}" MODE="monthly" OUT_DIR="${OUT_DIR}" \
    BUDGET_SCOPE="experiment:${RUN_ID}" bash scripts/run_distributed_emr.sh

OPTIMIZE_START_DATE="${OPTIMIZE_START_DATE:-${START_DATE}}" OPTIMIZE_END_DATE="${OPTIMIZE_END_DATE:-${END_DATE}}" \
    RUN_ID="${RUN_ID}" MODE="optimize" OUT_DIR="${OUT_DIR}" \
    BUDGET_SCOPE="experiment:${RUN_ID}" bash scripts/run_distributed_emr.sh

# 6. C2 + C4 Streaming Replay (Private Kafka -> EMR Streaming -> E04/E05 Fault Injection & Recovery)
KAFKA_PRIVATE_IP=$(hostname -I | awk '{print $1}')
export KAFKA_PRIVATE_IP KAFKA_PRIVATE_PORT
docker compose -f streaming/docker-compose.cloud.yml up -d
sleep 10

WATCHDOG_ARGS=()
if [[ -n "${WATCHDOG_LAMBDA_ARN}" && -n "${SCHEDULER_ROLE_ARN}" ]]; then
    WATCHDOG_ARGS=(--watchdog-lambda-arn "${WATCHDOG_LAMBDA_ARN}" --scheduler-role-arn "${SCHEDULER_ROLE_ARN}")
fi

"${PYTHON_BIN}" scripts/stream_emr_controller.py \
    --ledger-path "${BUDGET_LEDGER_PATH}" \
    start \
    --session-id "${STREAM_SESSION_ID}" \
    --checkpoint-name "${RUN_ID}" \
    --topic "wiki.pageviews.${RUN_ID}" \
    --bootstrap-servers "${KAFKA_PRIVATE_IP}:${KAFKA_PRIVATE_PORT}" \
    --deadline-minutes 45 \
    --max-compute-usd 15.00 \
    --bucket "${BUCKET}" \
    --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" \
    --app-id "${STREAM_APP_ID}" \
    --execution-role-arn "${STREAM_EXECUTION_ROLE_ARN}" \
    --catalog-type hadoop \
    --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --jars-s3-prefix "s3://${BUCKET}/jars/emr-7.8.0" \
    --overall-budget-scope "experiment:${RUN_ID}" \
    --overall-budget-usd "${MAX_COMPUTE_USD}" \
    "${WATCHDOG_ARGS[@]}" | tee "${OUT_DIR}/stream_start.json"

for rate in 100 200 400; do
    make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
        START="${START_DATE}T00" END="${START_DATE}T00" \
        EXTRA_ARGS="--bootstrap-servers ${KAFKA_PRIVATE_IP}:${KAFKA_PRIVATE_PORT} --topic wiki.pageviews.${RUN_ID} --rate-limit ${rate} --max-events 20000 --run-id ${RUN_ID}-r${rate} --manifest-out ${OUT_DIR}/replay_r${rate}.json"
done

# E05 Fault-injection: mid-stream cancel + restart using the same S3 checkpoint
T_FAULT=$(date +%s)
"${PYTHON_BIN}" scripts/stream_emr_controller.py \
    --ledger-path "${BUDGET_LEDGER_PATH}" \
    stop --session-id "${STREAM_SESSION_ID}" \
    --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" | tee "${OUT_DIR}/stream_e05_stop.json"

T_RESTART=$(date +%s)
"${PYTHON_BIN}" scripts/stream_emr_controller.py \
    --ledger-path "${BUDGET_LEDGER_PATH}" \
    start \
    --session-id "${STREAM_SESSION_ID}-e05-recover" \
    --checkpoint-name "${RUN_ID}" \
    --topic "wiki.pageviews.${RUN_ID}" \
    --bootstrap-servers "${KAFKA_PRIVATE_IP}:${KAFKA_PRIVATE_PORT}" \
    --deadline-minutes 30 \
    --max-compute-usd 10.00 \
    --bucket "${BUCKET}" \
    --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" \
    --app-id "${STREAM_APP_ID}" \
    --execution-role-arn "${STREAM_EXECUTION_ROLE_ARN}" \
    --catalog-type hadoop \
    --warehouse-prefix "${STREAM_WAREHOUSE_PREFIX}" \
    --jars-s3-prefix "s3://${BUCKET}/jars/emr-7.8.0" \
    --overall-budget-scope "experiment:${RUN_ID}" \
    --overall-budget-usd "${MAX_COMPUTE_USD}" \
    "${WATCHDOG_ARGS[@]}" | tee "${OUT_DIR}/stream_e05_restart.json"

make replay-run BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START="${START_DATE}T00" END="${START_DATE}T00" \
    EXTRA_ARGS="--bootstrap-servers ${KAFKA_PRIVATE_IP}:${KAFKA_PRIVATE_PORT} --topic wiki.pageviews.${RUN_ID} --rate-limit 200 --max-events 20000 --run-id ${RUN_ID}-e05 --manifest-out ${OUT_DIR}/replay_e05.json"

sleep 25
T_CAUGHT_UP=$(date +%s)
RECOVERY_SEC=$(( T_CAUGHT_UP - T_FAULT ))

"${PYTHON_BIN}" scripts/stream_emr_controller.py \
    --ledger-path "${BUDGET_LEDGER_PATH}" \
    stop --session-id "${STREAM_SESSION_ID}-e05-recover" \
    --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" --stop-app | tee "${OUT_DIR}/stream_stop.json"

make spark-verify-stream BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CATALOG_TYPE=hadoop WAREHOUSE_PREFIX="${STREAM_WAREHOUSE_PREFIX}" \
    CHECKPOINT_NAME="${RUN_ID}" \
    EXTRA_ARGS="--recovery-seconds ${RECOVERY_SEC} --skip-checkpoint-parity --events-table lakehouse.streaming.pageviews_events --completions-table lakehouse.streaming.replay_completions" \
    | tee "${OUT_DIR}/e05_verify_stream.md"

# 7. C5 ClickHouse load, E01 Raw-vs-Preagg & Same-Engine, Q04 query suite, A04 sensitivity, event logs, SVG charts
make serving-up
sleep 10
make serving-load BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CATALOG_TYPE=glue WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX}" \
    START_DATE="${START_DATE}" END_DATE="${END_DATE}"
make serving-bench BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    TARGET_DATE="${START_DATE}" \
    EXTRA_ARGS="--mode all --output-json /tmp/e01_raw_vs_preagg.json" | tee "${OUT_DIR}/raw_vs_preagg.md"
make serving-queries START_DATE="${START_DATE}" END_DATE="${END_DATE}" | tee "${OUT_DIR}/query_suite.md"
make serving-sensitivity EXTRA_ARGS="--output-json ${OUT_DIR}/sensitivity.json --output-csv ${OUT_DIR}/sensitivity.csv"
"${PYTHON_BIN}" scripts/parse_spark_event_logs.py \
    --input "s3://${BUCKET}/emr-logs/${RUN_ID}/" \
    --region "${AWS_REGION}" "${PROFILE_ARGS[@]}" \
    --out-json "${OUT_DIR}/spark_event_logs_analysis.json" \
    --out-md "${OUT_DIR}/spark_event_logs_analysis.md" || true
"${PYTHON_BIN}" scripts/plot_experiment_charts.py --results-dir "${OUT_DIR}" --out-dir "${OUT_DIR}/charts"

echo "=== [$(date -u +%FT%TZ)] Completed one-shot cloud suite RUN_ID=${RUN_ID} ==="
