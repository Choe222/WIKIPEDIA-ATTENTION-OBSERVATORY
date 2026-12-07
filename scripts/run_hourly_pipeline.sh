#!/usr/bin/env bash
set -euo pipefail

# Stateful hourly production pipeline runner with flock overlap guard,
# strict completeness checks, atomic Gold manifest publishing, ClickHouse
# staging/partition swap, structured JSON run summary, and optional webhook alert.

: "${BUCKET:?ERROR: BUCKET is required (set in .env or environment)}"
AWS_REGION="${AWS_REGION:-ap-southeast-2}"
CATALOG_TYPE="${CATALOG_TYPE:-hadoop}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse}"
TARGET_HOUR="${TARGET_HOUR:-$(date -u -d '2 hours ago' '+%Y-%m-%dT%H')}"
TARGET_DATE="${TARGET_HOUR%%T*}"
RUN_ID="${RUN_ID:-hourly-${TARGET_HOUR//:/-}-$(date -u '+%Y%m%dT%H%M%SZ')}"
LOCK_FILE="${LOCK_FILE:-/tmp/wiki-obs-hourly-${TARGET_DATE}.lock}"
OUT_DIR="${OUT_DIR:-results/hourly-runs/${RUN_ID}}"
ALERT_WEBHOOK_URL="${ALERT_WEBHOOK_URL:-}"
DRY_RUN="${DRY_RUN:-false}"

mkdir -p "${OUT_DIR}"
SUMMARY_JSON="${OUT_DIR}/run_summary.json"
STARTED_EPOCH=$(date -u +%s)
STARTED_ISO=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

send_alert() {
    local stage="$1" msg="$2"
    if [[ -n "${ALERT_WEBHOOK_URL}" ]]; then
        curl -fsS -X POST -H 'Content-Type: application/json' \
            -d "{\"run_id\":\"${RUN_ID}\",\"target_hour\":\"${TARGET_HOUR}\",\"stage\":\"${stage}\",\"message\":\"${msg}\"}" \
            "${ALERT_WEBHOOK_URL}" >/dev/null 2>&1 || true
    fi
}

write_summary() {
    local status="$1" failed_stage="$2"
    local finished_epoch elapsed_sec
    finished_epoch=$(date -u +%s)
    elapsed_sec=$(( finished_epoch - STARTED_EPOCH ))
    python3 -c '
import json, sys
payload = {
    "run_id": sys.argv[1],
    "target_hour": sys.argv[2],
    "target_date": sys.argv[3],
    "catalog_type": sys.argv[4],
    "warehouse_prefix": sys.argv[5],
    "started_at": sys.argv[6],
    "elapsed_seconds": int(sys.argv[7]),
    "status": sys.argv[8],
    "failed_stage": sys.argv[9] or None,
}
with open(sys.argv[10], "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2, sort_keys=True)
print(json.dumps(payload))
' "${RUN_ID}" "${TARGET_HOUR}" "${TARGET_DATE}" "${CATALOG_TYPE}" "${WAREHOUSE_PREFIX}" \
  "${STARTED_ISO}" "${elapsed_sec}" "${status}" "${failed_stage}" "${SUMMARY_JSON}"
}

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
    echo "ERROR: Another hourly run already holds lock ${LOCK_FILE}" >&2
    send_alert "lock" "Overlapping hourly run blocked by ${LOCK_FILE}"
    write_summary "SKIPPED_LOCKED" "lock"
    exit 10
fi

run_stage() {
    local stage="$1"
    shift
    echo "=== [${RUN_ID}] STAGE ${stage} (${TARGET_HOUR}) ==="
    if [[ "${DRY_RUN}" == "true" ]]; then
        echo "[DRY-RUN] $*"
        return 0
    fi
    if ! "$@"; then
        echo "ERROR: Stage ${stage} failed for ${TARGET_HOUR}" >&2
        send_alert "${stage}" "Stage ${stage} failed for ${TARGET_HOUR}"
        write_summary "FAILED" "${stage}"
        exit 1
    fi
}

# 1. Hourly raw ingestion (strict completeness + domain metadata check + S3 manifest)
run_stage "ingest" make ingest-run \
    BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    START="${TARGET_HOUR}" END="${TARGET_HOUR}" \
    EXTRA_ARGS="--run-id ${RUN_ID}-ingest"

# 2. Silver atomic hourly overwrite (preserves other 23h + corrupt-row gate)
run_stage "silver" make spark-silver \
    BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CATALOG_TYPE="${CATALOG_TYPE}" WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX}" \
    START="${TARGET_HOUR}" END="${TARGET_HOUR}"

# 3. Gold rebuild for target_date with causal rolling horizon & 4-table publication manifest
run_stage "gold" make spark-gold \
    BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CATALOG_TYPE="${CATALOG_TYPE}" WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX}" \
    START_DATE="${TARGET_DATE}" END_DATE="${TARGET_DATE}" \
    EXTRA_ARGS="--run-id ${RUN_ID}"

# 4. Atomic ClickHouse serving load pinned strictly to the committed Gold manifest
run_stage "serving_load" make serving-load \
    BUCKET="${BUCKET}" AWS_REGION="${AWS_REGION}" \
    CATALOG_TYPE="${CATALOG_TYPE}" WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX}" \
    START_DATE="${TARGET_DATE}" END_DATE="${TARGET_DATE}" \
    EXTRA_ARGS="--require-manifest"

write_summary "SUCCEEDED" ""
