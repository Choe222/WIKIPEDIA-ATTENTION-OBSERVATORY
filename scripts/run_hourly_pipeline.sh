#!/usr/bin/env bash
set -euo pipefail

# Stateful hourly production pipeline runner with local flock guard,
# explicit EXECUTION_BACKEND separation (emr_serverless | local_spark),
# distributed S3 lease fencing, recovery journal, and structured run_summary.json.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
    PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
else
    PYTHON_BIN="${PYTHON_BIN:-python3}"
fi

: "${BUCKET:?ERROR: BUCKET is required (set in .env or environment)}"
AWS_REGION="${AWS_REGION:-ap-southeast-2}"
EXECUTION_BACKEND="${EXECUTION_BACKEND:-local_spark}"
CATALOG_TYPE="${CATALOG_TYPE:-hadoop}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse}"
TARGET_HOUR="${TARGET_HOUR:-$(date -u -d '2 hours ago' '+%Y-%m-%dT%H')}"
TARGET_DATE="${TARGET_HOUR%%T*}"
RUN_ID="${RUN_ID:-hourly-${TARGET_HOUR//:/-}-$(date -u '+%Y%m%dT%H%M%SZ')}"
LOCK_FILE="${LOCK_FILE:-/tmp/wiki-obs-hourly-${TARGET_DATE}.lock}"
OUT_DIR="${OUT_DIR:-results/hourly-runs/${RUN_ID}}"
JOURNAL_PATH="${JOURNAL_PATH:-results/hourly_journal.json}"
ALERT_WEBHOOK_URL="${ALERT_WEBHOOK_URL:-}"
DRY_RUN="${DRY_RUN:-false}"
APP_ID="${APP_ID:-}"
EXECUTION_ROLE_ARN="${EXECUTION_ROLE_ARN:-}"
CATCHUP_HORIZON_HOURS="${CATCHUP_HORIZON_HOURS:-48}"
PROBE_S3_GAPS="${PROBE_S3_GAPS:-false}"
RESUME="${RESUME:-false}"
SKIP_JOB_UPLOAD="${SKIP_JOB_UPLOAD:-false}"
NO_S3_LEASE="${NO_S3_LEASE:-false}"

mkdir -p "${OUT_DIR}"
SUMMARY_JSON="${OUT_DIR}/run_summary.json"
STARTED_EPOCH=$(date -u +%s)
STARTED_ISO=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

send_alert() {
    local stage="$1" msg="$2"
    if [[ -n "${ALERT_WEBHOOK_URL}" ]]; then
        curl -fsS -X POST -H 'Content-Type: application/json' \
            -d "{\"run_id\":\"${RUN_ID}\",\"target_hour\":\"${TARGET_HOUR}\",\"execution_backend\":\"${EXECUTION_BACKEND}\",\"stage\":\"${stage}\",\"message\":\"${msg}\"}" \
            "${ALERT_WEBHOOK_URL}" >/dev/null 2>&1 || true
    fi
}

write_summary() {
    local status="$1" failed_stage="$2"
    local finished_epoch elapsed_sec
    finished_epoch=$(date -u +%s)
    elapsed_sec=$(( finished_epoch - STARTED_EPOCH ))
    "${PYTHON_BIN}" -c '
import json, sys
payload = {
    "run_id": sys.argv[1],
    "target_hour": sys.argv[2],
    "target_date": sys.argv[3],
    "execution_backend": sys.argv[4],
    "catalog_type": sys.argv[5],
    "warehouse_prefix": sys.argv[6],
    "silver_job_run_id": None,
    "gold_job_run_id": None,
    "manifest_uri": None,
    "generation_id": None,
    "fence_token": None,
    "coverage_status": None,
    "publication_status": None,
    "started_at": sys.argv[7],
    "elapsed_seconds": int(sys.argv[8]),
    "status": sys.argv[9],
    "failed_stage": sys.argv[10] or None,
}
with open(sys.argv[11], "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2, sort_keys=True)
print(json.dumps(payload))
' "${RUN_ID}" "${TARGET_HOUR}" "${TARGET_DATE}" "${EXECUTION_BACKEND}" "${CATALOG_TYPE}" \
  "${WAREHOUSE_PREFIX}" "${STARTED_ISO}" "${elapsed_sec}" "${status}" "${failed_stage}" "${SUMMARY_JSON}"
}

# Fail fast on invalid EMR Serverless production config — NEVER fall back to local Spark
if [[ "${EXECUTION_BACKEND}" == "emr_serverless" || "${EXECUTION_BACKEND}" == "emr-serverless" ]]; then
    if [[ "${DRY_RUN}" != "true" ]]; then
        if [[ -z "${APP_ID}" || -z "${EXECUTION_ROLE_ARN}" ]]; then
            echo "ERROR: EXECUTION_BACKEND=emr_serverless requires APP_ID and EXECUTION_ROLE_ARN when DRY_RUN=false (never falling back to local[16])" >&2
            send_alert "config" "Missing APP_ID or EXECUTION_ROLE_ARN for emr_serverless"
            write_summary "FAILED" "config"
            exit 2
        fi
        if [[ "${CATALOG_TYPE}" != "glue" ]]; then
            echo "ERROR: EXECUTION_BACKEND=emr_serverless requires CATALOG_TYPE=glue (got ${CATALOG_TYPE})" >&2
            send_alert "config" "Invalid CATALOG_TYPE=${CATALOG_TYPE} for emr_serverless"
            write_summary "FAILED" "config"
            exit 2
        fi
    fi
elif [[ "${EXECUTION_BACKEND}" != "local_spark" && "${EXECUTION_BACKEND}" != "local-spark" ]]; then
    echo "ERROR: Unsupported EXECUTION_BACKEND=${EXECUTION_BACKEND} (expected emr_serverless or local_spark)" >&2
    write_summary "FAILED" "config"
    exit 2
fi

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
    echo "ERROR: Another hourly run already holds lock ${LOCK_FILE}" >&2
    send_alert "lock" "Overlapping hourly run blocked by ${LOCK_FILE}"
    write_summary "SKIPPED_LOCKED" "lock"
    exit 10
fi

ORCH_ARGS=(
    --bucket "${BUCKET}"
    --region "${AWS_REGION}"
    --backend "${EXECUTION_BACKEND}"
    --catalog-type "${CATALOG_TYPE}"
    --warehouse-prefix "${WAREHOUSE_PREFIX}"
    --target-hour "${TARGET_HOUR}"
    --run-id "${RUN_ID}"
    --out-dir "${OUT_DIR}"
    --journal-path "${JOURNAL_PATH}"
    --catchup-horizon-hours "${CATCHUP_HORIZON_HOURS}"
)

[[ -n "${APP_ID}" ]] && ORCH_ARGS+=(--app-id "${APP_ID}")
[[ -n "${EXECUTION_ROLE_ARN}" ]] && ORCH_ARGS+=(--execution-role-arn "${EXECUTION_ROLE_ARN}")
[[ "${DRY_RUN}" == "true" ]] && ORCH_ARGS+=(--dry-run)
[[ "${PROBE_S3_GAPS}" == "true" ]] && ORCH_ARGS+=(--probe-s3-gaps)
[[ "${RESUME}" == "true" ]] && ORCH_ARGS+=(--resume)
[[ "${SKIP_JOB_UPLOAD}" == "true" ]] && ORCH_ARGS+=(--skip-job-upload)
[[ "${NO_S3_LEASE}" == "true" ]] && ORCH_ARGS+=(--no-s3-lease)

set +e
"${PYTHON_BIN}" "${SCRIPT_DIR}/hourly_orchestrator.py" "${ORCH_ARGS[@]}"
rc=$?
set -e

if [[ "${rc}" -eq 10 ]]; then
    send_alert "lease" "Distributed S3 lease contention blocked ${RUN_ID}"
elif [[ "${rc}" -ne 0 ]]; then
    send_alert "orchestrator" "Hourly pipeline failed for ${TARGET_HOUR} (rc=${rc})"
fi

exit "${rc}"
