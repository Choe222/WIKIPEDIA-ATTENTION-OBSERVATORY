#!/usr/bin/env bash
set -euo pipefail

: "${BUCKET:?ERROR: BUCKET is required}"
AWS_REGION="${AWS_REGION:-ap-southeast-2}"
AWS_PROFILE="${AWS_PROFILE:-wiki-obs}"
APP_ID="${APP_ID:-}"
EXECUTION_ROLE_ARN="${EXECUTION_ROLE_ARN:-}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse-glue}"
RUN_ID="${RUN_ID:-emr-$(date -u +%Y%m%dT%H%M%SZ)}"
MODE="${MODE:-smoke}"                   # smoke | scaleout | full
START_MONTH="${START_MONTH:-2026-06}"   # YYYY-MM
END_MONTH="${END_MONTH:-2026-11}"       # YYYY-MM
MAX_COMPUTE_USD="${MAX_COMPUTE_USD:-25.00}"
SILVER_TIMEOUT_MIN="${SILVER_TIMEOUT_MIN:-18}"
GOLD_TIMEOUT_MIN="${GOLD_TIMEOUT_MIN:-25}"
DRY_RUN="${DRY_RUN:-false}"

# Official AWS ap-southeast-2 (Sydney) EMR Serverless ARM64 (Graviton) pricing
ARM_VCPU_USD=0.050505
ARM_MEM_USD=0.005538
STORAGE_USD=0.000133

OUT_DIR="results/${RUN_ID}"
LEDGER_CSV="${OUT_DIR}/cost_ledger.csv"
SCALE_CSV="${OUT_DIR}/batch_scaleout_distributed.csv"
mkdir -p "${OUT_DIR}"

if [[ "${DRY_RUN}" != "true" ]]; then
    : "${APP_ID:?ERROR: APP_ID is required when DRY_RUN=false}"
    : "${EXECUTION_ROLE_ARN:?ERROR: EXECUTION_ROLE_ARN is required when DRY_RUN=false}"
fi

aws_cli() {
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${HOME}/.aws:/tmp/.aws:ro" \
        -e "AWS_PROFILE=${AWS_PROFILE}" \
        -e "AWS_SDK_LOAD_CONFIG=1" \
        docker.io/amazon/aws-cli:2.43.2 "$@" --region "${AWS_REGION}"
}

spent_usd="0.0000"
planned_cap_usd="0.0000"
echo "job_name,executors,total_vcpus,timeout_min,hard_cap_usd,elapsed_sec,vcpu_hr,mem_gb_hr,storage_gb_hr,actual_usd,state" > "${LEDGER_CSV}"

calc_cap_usd() {
    local executors="$1" timeout_min="$2"
    python3 -c "
w = ${executors} + 1
rate = (w * 4) * ${ARM_VCPU_USD} + (w * 16) * ${ARM_MEM_USD}
print(f'{rate * (${timeout_min} / 60.0):.4f}')
"
}

check_budget() {
    local job_name="$1" cap_usd="$2"
    python3 -c "
spent, cap, limit = float('${spent_usd}'), float('${cap_usd}'), float('${MAX_COMPUTE_USD}')
if spent + cap > limit + 1e-6:
    raise SystemExit(f'BUDGET GUARD BLOCKED ${job_name}: spent=\${spent:.4f} + cap=\${cap:.4f} > MAX_COMPUTE_USD=\${limit:.2f}')
"
}

submit_and_wait() {
    local job_name="$1" script_s3="$2" executors="$3" shuffle_parts="$4" timeout_min="$5"
    shift 5
    local entry_args=("$@")

    local total_vcpus=$(( (executors + 1) * 4 ))
    local cap_usd
    cap_usd=$(calc_cap_usd "${executors}" "${timeout_min}")
    check_budget "${job_name}" "${cap_usd}"

    if [[ "${DRY_RUN}" == "true" ]]; then
        planned_cap_usd=$(python3 -c "print(f'{float(\"${planned_cap_usd}\") + float(\"${cap_usd}\"):.4f}')")
        spent_usd="${planned_cap_usd}"
        printf "[DRY-RUN] %-32s exec=%-2d vcpu=%-2d timeout=%3dm hard_cap=\$%s cum_cap=\$%s\n" \
            "${job_name}" "${executors}" "${total_vcpus}" "${timeout_min}" "${cap_usd}" "${planned_cap_usd}"
        echo "${job_name},${executors},${total_vcpus},${timeout_min},${cap_usd},0,0,0,0,0,DRY_RUN" >> "${LEDGER_CSV}"
        return 0
    fi

    local job_driver_json
    job_driver_json=$(python3 -c '
import json, sys
script_s3, executors, shuffle_parts = sys.argv[1], sys.argv[2], sys.argv[3]
entry_args = sys.argv[4:]
params = " ".join([
    "--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar",
    "--conf spark.driver.cores=4",
    "--conf spark.driver.memory=12g",
    "--conf spark.driver.memoryOverhead=4g",
    "--conf spark.executor.cores=4",
    "--conf spark.executor.memory=12g",
    "--conf spark.executor.memoryOverhead=4g",
    f"--conf spark.executor.instances={executors}",
    "--conf spark.dynamicAllocation.enabled=false",
    f"--conf spark.sql.shuffle.partitions={shuffle_parts}",
])
print(json.dumps({
    "sparkSubmit": {
        "entryPoint": script_s3,
        "entryPointArguments": entry_args,
        "sparkSubmitParameters": params,
    }
}))
' "${script_s3}" "${executors}" "${shuffle_parts}" "${entry_args[@]}")

    local t0 job_run_id state="SUBMITTED"
    t0=$(date +%s)
    job_run_id=$(aws_cli emr-serverless start-job-run \
        --application-id "${APP_ID}" \
        --execution-role-arn "${EXECUTION_ROLE_ARN}" \
        --name "${job_name}" \
        --execution-timeout-minutes "${timeout_min}" \
        --job-driver "${job_driver_json}" \
        --query 'jobRunId' --output text)
    echo "=== Submitted ${job_name} (id=${job_run_id}, exec=${executors}, cap=\$${cap_usd}) ==="

    while true; do
        sleep 15
        state=$(aws_cli emr-serverless get-job-run \
            --application-id "${APP_ID}" \
            --job-run-id "${job_run_id}" \
            --query 'jobRun.state' --output text)
        case "${state}" in
            SUCCESS|FAILED|CANCELLED) break ;;
        esac
    done

    local elapsed=$(( $(date +%s) - t0 ))
    local util_line
    util_line=$(aws_cli emr-serverless get-job-run \
        --application-id "${APP_ID}" \
        --job-run-id "${job_run_id}" \
        --query 'jobRun.totalResourceUtilization.[vCPUHour,memoryGBHour,storageGBHour]' \
        --output text)

    read -r vcpu_hr mem_hr stor_hr actual_usd new_spent < <(python3 -c "
parts = '${util_line}'.split()
v = float(parts[0]) if len(parts) > 0 and parts[0] != 'None' else 0.0
m = float(parts[1]) if len(parts) > 1 and parts[1] != 'None' else 0.0
s = float(parts[2]) if len(parts) > 2 and parts[2] != 'None' else 0.0
cost = v * ${ARM_VCPU_USD} + m * ${ARM_MEM_USD} + s * ${STORAGE_USD}
total = float('${spent_usd}') + cost
print(f'{v:.4f} {m:.4f} {s:.4f} {cost:.4f} {total:.4f}')
")
    spent_usd="${new_spent}"
    echo "${job_name},${executors},${total_vcpus},${timeout_min},${cap_usd},${elapsed},${vcpu_hr},${mem_hr},${stor_hr},${actual_usd},${state}" >> "${LEDGER_CSV}"
    echo "=== Finished ${job_name}: state=${state} elapsed=${elapsed}s actual=\$${actual_usd} total_spent=\$${spent_usd} ==="
    LAST_ELAPSED="${elapsed}"
    LAST_ACTUAL_USD="${actual_usd}"
    [[ "${state}" == "SUCCESS" ]]
}

month_bounds() {
    local ym="$1"
    python3 -c "
import calendar
y, m = map(int, '${ym}'.split('-'))
last_day = calendar.monthrange(y, m)[1]
print(f'{y:04d}-{m:02d}-01 {y:04d}-{m:02d}-{last_day:02d}')
"
}

iter_months() {
    python3 -c "
y, m = map(int, '${START_MONTH}'.split('-'))
ey, em = map(int, '${END_MONTH}'.split('-'))
while (y, m) <= (ey, em):
    print(f'{y:04d}-{m:02d}')
    m += 1
    if m > 12:
        y += 1; m = 1
"
}

upload_jobs() {
    [[ "${DRY_RUN}" == "true" ]] && return 0
    for f in silver_pageviews.py gold_attention_metrics.py; do
        docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
            -v "${HOME}/.aws:/tmp/.aws:ro" \
            -e "AWS_PROFILE=${AWS_PROFILE}" -e "AWS_SDK_LOAD_CONFIG=1" \
            -v "${PWD}/processing/spark/jobs/${f}:/src/${f}:ro" \
            docker.io/amazon/aws-cli:2.43.2 \
            s3 cp "/src/${f}" "s3://${BUCKET}/jobs/${f}" --region "${AWS_REGION}"
    done
}

run_smoke() {
    submit_and_wait "smoke-silver-2026-11-01" "s3://${BUCKET}/jobs/silver_pageviews.py" 3 16 10 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start 2026-11-01T00 --end 2026-11-01T23 --table lakehouse.silver.smoke_emr
    submit_and_wait "smoke-gold-2026-11-01" "s3://${BUCKET}/jobs/gold_attention_metrics.py" 3 16 10 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" --silver-table lakehouse.silver.smoke_emr \
        --start-date 2026-11-01 --end-date 2026-11-01 --min-baseline-hours 0
}

run_scaleout() {
    echo "executors,executor_vcpus,total_vcpus,shuffle_partitions,elapsed_seconds,actual_usd" > "${SCALE_CSV}"
    local specs=("1:16:45" "2:32:30" "4:64:20" "8:128:15" "16:256:12")
    for spec in "${specs[@]}"; do
        IFS=: read -r ex parts tmin <<< "${spec}"
        submit_and_wait "scaleout-7d-${ex}exec" "s3://${BUCKET}/jobs/silver_pageviews.py" "${ex}" "${parts}" "${tmin}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start 2026-11-01T00 --end 2026-11-07T23 --table lakehouse.silver.scaleout_emr
        echo "${ex},$((ex * 4)),$(((ex + 1) * 4)),${parts},${LAST_ELAPSED:-0},${LAST_ACTUAL_USD:-0}" >> "${SCALE_CSV}"
    done
}

run_monthly_batch() {
    local first=true
    for ym in $(iter_months); do
        read -r d_start d_end <<< "$(month_bounds "${ym}")"
        local h_start="${d_start}T00"
        if [[ "${first}" == "true" ]]; then
            h_start=$(date -u -d "${d_start} -7 days" +"%Y-%m-%dT00")
            first=false
        fi
        submit_and_wait "silver-${ym}" "s3://${BUCKET}/jobs/silver_pageviews.py" 16 256 "${SILVER_TIMEOUT_MIN}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start "${h_start}" --end "${d_end}T23"
    done
    for ym in $(iter_months); do
        read -r d_start d_end <<< "$(month_bounds "${ym}")"
        submit_and_wait "gold-${ym}" "s3://${BUCKET}/jobs/gold_attention_metrics.py" 16 256 "${GOLD_TIMEOUT_MIN}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start-date "${d_start}" --end-date "${d_end}"
    done
}

upload_jobs
case "${MODE}" in
    smoke)    run_smoke ;;
    scaleout) run_scaleout ;;
    full)     run_smoke; run_scaleout; run_monthly_batch ;;
    *)        echo "ERROR: unknown MODE=${MODE} (expected smoke|scaleout|full)" >&2; exit 2 ;;
esac

if [[ "${DRY_RUN}" != "true" ]]; then
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        -v "${HOME}/.aws:/tmp/.aws:ro" \
        -e "AWS_PROFILE=${AWS_PROFILE}" -e "AWS_SDK_LOAD_CONFIG=1" \
        -v "${PWD}/${OUT_DIR}:/results:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /results "s3://${BUCKET}/experiments/${RUN_ID}/" --region "${AWS_REGION}"
fi
echo "=== DONE mode=${MODE} dry_run=${DRY_RUN} ledger=${LEDGER_CSV} spent_or_cap=\$${spent_usd} (limit=\$${MAX_COMPUTE_USD}) ==="
