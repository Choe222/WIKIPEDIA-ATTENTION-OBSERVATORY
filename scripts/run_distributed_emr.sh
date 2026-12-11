#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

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
APP_ID="${APP_ID:-}"
EXECUTION_ROLE_ARN="${EXECUTION_ROLE_ARN:-}"
WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX:-iceberg-warehouse-glue}"
RUN_ID="${RUN_ID:-emr-$(date -u +%Y%m%dT%H%M%SZ)}"
MODE="${MODE:-smoke}"                   # smoke | scaleout | layout | volume | optimize | monthly | full
START_MONTH="${START_MONTH:-2026-11}"   # YYYY-MM
END_MONTH="${END_MONTH:-2026-11}"       # YYYY-MM
BATCH_EXECUTORS="${BATCH_EXECUTORS:-4}"
BATCH_SHUFFLE_PARTITIONS="${BATCH_SHUFFLE_PARTITIONS:-64}"
MAX_COMPUTE_USD="${MAX_COMPUTE_USD:-25.00}"
SILVER_TIMEOUT_MIN="${SILVER_TIMEOUT_MIN:-45}"
GOLD_TIMEOUT_MIN="${GOLD_TIMEOUT_MIN:-45}"
OPTIMIZE_START_DATE="${OPTIMIZE_START_DATE:-2026-11-01}"
OPTIMIZE_END_DATE="${OPTIMIZE_END_DATE:-2026-11-03}"
SCALEOUT_SPECS="${SCALEOUT_SPECS:-1:16:20 2:32:15 4:64:12}"
SCALEOUT_RUNS="${SCALEOUT_RUNS:-1}"
SPARK_EVENT_LOG_S3_URI="${SPARK_EVENT_LOG_S3_URI:-s3://${BUCKET}/emr-logs/${RUN_ID}/}"
LAYOUT_START_DATE="${LAYOUT_START_DATE:-2026-11-01}"
LAYOUT_END_DATE="${LAYOUT_END_DATE:-2026-11-01}"
VOLUME_WINDOWS="${VOLUME_WINDOWS:-1d:2026-11-01T00:2026-11-01T23:1 7d:2026-11-01T00:2026-11-07T23:7}"
DRY_RUN="${DRY_RUN:-false}"
BUDGET_LEDGER_PATH="${BUDGET_LEDGER_PATH:-results/budget_ledger.json}"
DAILY_SCOPE="daily:$(date -u +%Y-%m-%d)"
EXPERIMENT_SCOPE="experiment:${RUN_ID}"
BUDGET_SCOPE="${BUDGET_SCOPE:-}"
CANCEL_ON_ABORT="${CANCEL_ON_ABORT:-true}"

# Official AWS ap-southeast-2 (Sydney) EMR Serverless ARM64 (Graviton) pricing
ARM_VCPU_USD=0.050505
ARM_MEM_USD=0.005538
STORAGE_USD=0.000133

OUT_DIR="${OUT_DIR:-results/${RUN_ID}}"
LEDGER_CSV="${OUT_DIR}/cost_ledger.csv"
SCALE_CSV="${OUT_DIR}/batch_scaleout_distributed.csv"
RUN_SUMMARY_JSON="${OUT_DIR}/run_summary.json"
COST_LEDGER_PY="${SCRIPT_DIR}/cost_ledger.py"
mkdir -p "${OUT_DIR}"

if [[ "${DRY_RUN}" != "true" ]]; then
    : "${APP_ID:?ERROR: APP_ID is required when DRY_RUN=false}"
    : "${EXECUTION_ROLE_ARN:?ERROR: EXECUTION_ROLE_ARN is required when DRY_RUN=false}"
fi

SCOPE_ARGS=()
if [[ -n "${BUDGET_SCOPE}" ]]; then
    SCOPE_ARGS=(--scope "${BUDGET_SCOPE}")
    PRIMARY_SCOPE="${BUDGET_SCOPE}"
else
    SCOPE_ARGS=(--scope "${EXPERIMENT_SCOPE}" --scope "${DAILY_SCOPE}")
    PRIMARY_SCOPE="${EXPERIMENT_SCOPE}"
fi

_docker_aws_env() {
    AWS_DOCKER_FLAGS=()
    if [[ -d "${HOME}/.aws" && -n "${AWS_PROFILE}" ]]; then
        AWS_DOCKER_FLAGS=(
            -v "${HOME}/.aws:/tmp/.aws:ro"
            -e "AWS_PROFILE=${AWS_PROFILE}"
            -e "AWS_SDK_LOAD_CONFIG=1"
        )
    fi
}

aws_cli() {
    _docker_aws_env
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        "${AWS_DOCKER_FLAGS[@]}" \
        docker.io/amazon/aws-cli:2.43.2 "$@" --region "${AWS_REGION}"
}

planned_cap_usd="0.0000"
total_reserved_or_spent_usd="0.0000"
LAST_ELAPSED=0
LAST_ESTIMATED_USD="unknown"

echo "job_run_id,job_name,executors,total_vcpus,timeout_min,hard_cap_usd,elapsed_sec,util_vcpu_hr,util_mem_gb_hr,util_stor_gb_hr,billed_vcpu_hr,billed_mem_gb_hr,billed_stor_gb_hr,estimated_usd,pre_credit_estimated_usd,billed_usd,usage_status,published_days,usd_per_published_day,rows_written,state" > "${LEDGER_CSV}"

calc_cap_usd() {
    local executors="$1" timeout_min="$2"
    "${PYTHON_BIN}" -c "
w = ${executors} + 1
rate = (w * 4) * ${ARM_VCPU_USD} + (w * 16) * ${ARM_MEM_USD}
print(f'{rate * (${timeout_min} / 60.0):.4f}')
"
}

check_budget() {
    local job_name="$1" cap_usd="$2"
    local dry_args=()
    if [[ "${DRY_RUN}" == "true" ]]; then
        dry_args=(--dry-run --planned-usd "${planned_cap_usd}")
    fi
    "${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
        check-budget "${SCOPE_ARGS[@]}" \
        --cap-usd "${cap_usd}" \
        --max-compute-usd "${MAX_COMPUTE_USD}" \
        --job-name "${job_name}" \
        "${dry_args[@]}" >/dev/null
}

cleanup_on_exit() {
    local exit_code=$?
    if [[ "${DRY_RUN}" != "true" ]]; then
        local cancel_flag=()
        if [[ "${exit_code}" -ne 0 && "${CANCEL_ON_ABORT}" == "true" ]]; then
            cancel_flag=(--cancel-on-abort)
        fi
        "${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
            reconcile --scope "${PRIMARY_SCOPE}" --app-id "${APP_ID}" \
            --region "${AWS_REGION}" --profile "${AWS_PROFILE}" \
            "${cancel_flag[@]}" --fail-if-active >/dev/null || {
                echo "WARNING: Active or orphan remote EMR jobs remain in scope ${PRIMARY_SCOPE}" >&2
                if [[ "${exit_code}" -eq 0 ]]; then
                    exit_code=4
                fi
            }
        if [[ -n "${DAILY_SCOPE}" && "${DAILY_SCOPE}" != "${PRIMARY_SCOPE}" ]]; then
            "${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
                reconcile --scope "${DAILY_SCOPE}" --app-id "${APP_ID}" \
                --region "${AWS_REGION}" --profile "${AWS_PROFILE}" \
                "${cancel_flag[@]}" --fail-if-active >/dev/null || {
                    echo "WARNING: Active or orphan remote EMR jobs remain in scope ${DAILY_SCOPE}" >&2
                    if [[ "${exit_code}" -eq 0 ]]; then
                        exit_code=4
                    fi
                }
        fi
        "${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
            summary --scope "${PRIMARY_SCOPE}" > "${RUN_SUMMARY_JSON}" || true
    fi
    return "${exit_code}"
}

trap cleanup_on_exit EXIT

if [[ "${DRY_RUN}" != "true" ]]; then
    echo "=== Reconciling any prior orphan EMR jobs in ${DAILY_SCOPE} ==="
    "${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
        reconcile --scope "${DAILY_SCOPE}" --app-id "${APP_ID}" \
        --region "${AWS_REGION}" --profile "${AWS_PROFILE}" >/dev/null || true
fi

submit_and_wait() {
    local job_name="$1" script_s3="$2" executors="$3" shuffle_parts="$4" timeout_min="$5" published_days="$6"
    shift 6
    local entry_args=("$@")

    local total_vcpus=$(( (executors + 1) * 4 ))
    local cap_usd
    cap_usd=$(calc_cap_usd "${executors}" "${timeout_min}")
    check_budget "${job_name}" "${cap_usd}"

    if [[ "${DRY_RUN}" == "true" ]]; then
        planned_cap_usd=$("${PYTHON_BIN}" -c "print(f'{float(\"${planned_cap_usd}\") + float(\"${cap_usd}\"):.4f}')")
        total_reserved_or_spent_usd="${planned_cap_usd}"
        printf "[DRY-RUN] %-32s exec=%-2d vcpu=%-2d timeout=%3dm hard_cap=\$%s cum_cap=\$%s\n" \
            "${job_name}" "${executors}" "${total_vcpus}" "${timeout_min}" "${cap_usd}" "${planned_cap_usd}"
        echo "dry-run-${job_name},${job_name},${executors},${total_vcpus},${timeout_min},${cap_usd},0,unknown,unknown,unknown,unknown,unknown,unknown,unknown,unknown,unknown,unknown,${published_days},unknown,,DRY_RUN" >> "${LEDGER_CSV}"
        LAST_ELAPSED=0
        LAST_ESTIMATED_USD="unknown"
        return 0
    fi

    local job_driver_json
    job_driver_json=$("${PYTHON_BIN}" -c '
import json, sys
script_s3, executors, shuffle_parts = sys.argv[1], sys.argv[2], sys.argv[3]
entry_args = sys.argv[4:]
params = " ".join([
    "--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar",
    "--py-files " + script_s3.rsplit("/", 1)[0] + "/common.zip",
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
    local request_json
    request_json=$("${PYTHON_BIN}" -c '
import json, sys
app, role, name, timeout, driver, log_uri = sys.argv[1:]
req = dict(
    applicationId=app,
    executionRoleArn=role,
    name=name,
    executionTimeoutMinutes=int(timeout),
    jobDriver=json.loads(driver),
)
if log_uri:
    req["configurationOverrides"] = {
        "monitoringConfiguration": {
            "s3MonitoringConfiguration": {"logUri": log_uri}
        }
    }
print(json.dumps(req))
' "${APP_ID}" "${EXECUTION_ROLE_ARN}" "${job_name}" "${timeout_min}" "${job_driver_json}" "${SPARK_EVENT_LOG_S3_URI}")
    job_run_id=$("${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
        submit-job "${SCOPE_ARGS[@]}" --request-json "${request_json}" \
        --cap-usd "${cap_usd}" --max-compute-usd "${MAX_COMPUTE_USD}" \
        --region "${AWS_REGION}" --profile "${AWS_PROFILE}")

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
    local job_run_json total_util_json billed_util_json
    job_run_json=$(aws_cli emr-serverless get-job-run \
        --application-id "${APP_ID}" \
        --job-run-id "${job_run_id}" \
        --query 'jobRun' \
        --output json)

    {
        IFS= read -r total_util_json
        IFS= read -r billed_util_json
    } < <("${PYTHON_BIN}" -c '
import json, sys
data = json.loads(sys.stdin.read() or "{}")
print(json.dumps(data.get("totalResourceUtilization"), separators=(",", ":")))
print(json.dumps(data.get("billedResourceUtilization"), separators=(",", ":")))
' <<< "${job_run_json}")

    local rec_json
    rec_json=$("${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
        record-finished "${SCOPE_ARGS[@]}" \
        --job-run-id "${job_run_id}" \
        --state "${state}" \
        --elapsed-sec "${elapsed}" \
        --total-util-json "${total_util_json}" \
        --billed-util-json "${billed_util_json}" \
        --cap-usd "${cap_usd}" \
        --published-days "${published_days}")

    local csv_row est_usd usage_status billed_usd
    read -r csv_row est_usd billed_usd usage_status < <("${PYTHON_BIN}" -c '
import json, sys
r = json.loads(sys.argv[1])
cols = [
    r.get("job_run_id", ""),
    r.get("job_name", ""),
    r.get("executors", 0),
    r.get("total_vcpus", 0),
    r.get("timeout_min", 0),
    r.get("hard_cap_usd", 0),
    r.get("elapsed_sec", 0),
    r.get("util_vcpu_hr", "unknown"),
    r.get("util_mem_gb_hr", "unknown"),
    r.get("util_stor_gb_hr", "unknown"),
    r.get("billed_vcpu_hr", "unknown"),
    r.get("billed_mem_gb_hr", "unknown"),
    r.get("billed_stor_gb_hr", "unknown"),
    r.get("estimated_usd", "unknown"),
    r.get("pre_credit_estimated_usd", "unknown"),
    r.get("billed_usd", "unknown"),
    r.get("usage_status", "unknown"),
    "" if r.get("published_days") is None else r.get("published_days"),
    r.get("usd_per_published_day", "unknown"),
    "" if r.get("rows_written") is None else r.get("rows_written"),
    r.get("state", ""),
]
print(",".join(str(c) for c in cols), r.get("estimated_usd", "unknown"), r.get("billed_usd", "unknown"), r.get("usage_status", "unknown"))
' "${rec_json}")

    echo "${csv_row}" >> "${LEDGER_CSV}"
    total_reserved_or_spent_usd=$("${PYTHON_BIN}" "${COST_LEDGER_PY}" --ledger-path "${BUDGET_LEDGER_PATH}" \
        summary --scope "${PRIMARY_SCOPE}" | "${PYTHON_BIN}" -c 'import json,sys; print(json.load(sys.stdin)["reserved_or_spent_usd"])')

    echo "=== Finished ${job_name}: state=${state} elapsed=${elapsed}s estimated=\$${est_usd} billed=\$${billed_usd} usage=${usage_status} scope_committed=\$${total_reserved_or_spent_usd} ==="
    LAST_ELAPSED="${elapsed}"
    LAST_ESTIMATED_USD="${est_usd}"
    [[ "${state}" == "SUCCESS" ]]
}

month_bounds() {
    local ym="$1"
    "${PYTHON_BIN}" -c "
import calendar
y, m = map(int, '${ym}'.split('-'))
last_day = calendar.monthrange(y, m)[1]
print(f'{y:04d}-{m:02d}-01 {y:04d}-{m:02d}-{last_day:02d} {last_day}')
"
}

iter_months() {
    "${PYTHON_BIN}" -c "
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
    local dry_args=()
    [[ "${DRY_RUN}" == "true" ]] && dry_args=(--dry-run)
    JOB_ROOT=$("${PYTHON_BIN}" "${SCRIPT_DIR}/emr_artifacts.py" \
        --bucket "${BUCKET}" --repo-root "${REPO_ROOT}" \
        --region "${AWS_REGION}" --profile "${AWS_PROFILE}" "${dry_args[@]}")
    printf '%s\n' "${JOB_ROOT}" > "${OUT_DIR}/artifact_uri.txt"
}

run_smoke() {
    submit_and_wait "smoke-silver-2026-11-01" "${JOB_ROOT}/silver_pageviews.py" 3 16 10 1 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start 2026-11-01T00 --end 2026-11-01T23 --table lakehouse.silver.smoke_emr
    submit_and_wait "smoke-gold-2026-11-01" "${JOB_ROOT}/gold_attention_metrics.py" 3 16 10 1 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" --silver-table lakehouse.silver.smoke_emr \
        --start-date 2026-11-01 --end-date 2026-11-01 --min-baseline-hours 0
}

run_scaleout() {
    echo "executors,run_index,executor_vcpus,total_vcpus,shuffle_partitions,elapsed_seconds,speedup,parallel_efficiency,estimated_usd" > "${SCALE_CSV}"
    read -r -a specs <<< "${SCALEOUT_SPECS}"
    local baseline_t1=0
    local run_idx
    for run_idx in $(seq 1 "${SCALEOUT_RUNS}"); do
        for spec in "${specs[@]}"; do
            IFS=: read -r ex parts tmin <<< "${spec}"
            submit_and_wait "scaleout-7d-${ex}exec-r${run_idx}" "${JOB_ROOT}/silver_pageviews.py" "${ex}" "${parts}" "${tmin}" 7 \
                --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
                --warehouse-prefix "${WAREHOUSE_PREFIX}" \
                --start 2026-11-01T00 --end 2026-11-07T23 --table lakehouse.silver.scaleout_emr
            local elapsed_val="${LAST_ELAPSED:-0}"
            if [[ "${ex}" -eq 1 && "${elapsed_val}" -gt 0 && "${baseline_t1}" -eq 0 ]]; then
                baseline_t1="${elapsed_val}"
            fi
            read -r speedup_str eff_str < <("${PYTHON_BIN}" -c '
import sys
t1, tn, ex = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
if t1 > 0 and tn > 0 and ex > 0:
    sp = t1 / tn
    ef = sp / ex
    print(f"{sp:.3f} {ef:.3f}")
else:
    print("unknown unknown")
' "${baseline_t1}" "${elapsed_val}" "${ex}")
            echo "${ex},${run_idx},$((ex * 4)),$(((ex + 1) * 4)),${parts},${elapsed_val},${speedup_str},${eff_str},${LAST_ESTIMATED_USD:-unknown}" >> "${SCALE_CSV}"
        done
    done
}

run_layout() {
    local layout_write_csv="${OUT_DIR}/storage_layout_write.csv"
    echo "layout,table,elapsed_seconds,estimated_usd" > "${layout_write_csv}"

    submit_and_wait "layout-silver-day-lang" "${JOB_ROOT}/silver_pageviews.py" 2 32 "${SILVER_TIMEOUT_MIN}" 1 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start "${LAYOUT_START_DATE}T00" --end "${LAYOUT_END_DATE}T23" \
        --table lakehouse.silver.layout_day_lang --partition-layout day_lang
    local t_lang="${LAST_ELAPSED:-0}"
    echo "day_lang,lakehouse.silver.layout_day_lang,${t_lang},${LAST_ESTIMATED_USD:-unknown}" >> "${layout_write_csv}"

    submit_and_wait "layout-silver-day-only" "${JOB_ROOT}/silver_pageviews.py" 2 32 "${SILVER_TIMEOUT_MIN}" 1 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --start "${LAYOUT_START_DATE}T00" --end "${LAYOUT_END_DATE}T23" \
        --table lakehouse.silver.layout_day_only --partition-layout day_only
    local t_only="${LAST_ELAPSED:-0}"
    echo "day_only,lakehouse.silver.layout_day_only,${t_only},${LAST_ESTIMATED_USD:-unknown}" >> "${layout_write_csv}"

    submit_and_wait "layout-bench-read" "${JOB_ROOT}/benchmark_storage_layout.py" 2 32 "${SILVER_TIMEOUT_MIN}" 1 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --day-lang-table lakehouse.silver.layout_day_lang \
        --day-only-table lakehouse.silver.layout_day_only \
        --start-date "${LAYOUT_START_DATE}" --end-date "${LAYOUT_END_DATE}" \
        --runs 3 --write-seconds-day-lang "${t_lang}" --write-seconds-day-only "${t_only}"
}

run_volume() {
    local volume_csv="${OUT_DIR}/volume_scaling.csv"
    echo "window_label,start_hour,end_hour,days,executors,elapsed_seconds,estimated_usd" > "${volume_csv}"
    read -r -a win_specs <<< "${VOLUME_WINDOWS}"
    for win_spec in "${win_specs[@]}"; do
        IFS=: read -r label w_start w_end w_days <<< "${win_spec}"
        submit_and_wait "volume-silver-${label}" "${JOB_ROOT}/silver_pageviews.py" 2 32 "${SILVER_TIMEOUT_MIN}" "${w_days}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start "${w_start}" --end "${w_end}" --table lakehouse.silver.volume_bench_emr
        echo "${label},${w_start},${w_end},${w_days},2,${LAST_ELAPSED:-0},${LAST_ESTIMATED_USD:-unknown}" >> "${volume_csv}"
    done
}

run_monthly_batch() {
    local first=true
    for ym in $(iter_months); do
        read -r d_start d_end n_days <<< "$(month_bounds "${ym}")"
        local h_start="${d_start}T00"
        if [[ "${first}" == "true" ]]; then
            h_start=$(date -u -d "${d_start} -7 days" +"%Y-%m-%dT00")
            first=false
        fi
        submit_and_wait "silver-${ym}" "${JOB_ROOT}/silver_pageviews.py" "${BATCH_EXECUTORS}" "${BATCH_SHUFFLE_PARTITIONS}" "${SILVER_TIMEOUT_MIN}" "${n_days}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start "${h_start}" --end "${d_end}T23"
    done
    for ym in $(iter_months); do
        read -r d_start d_end n_days <<< "$(month_bounds "${ym}")"
        submit_and_wait "gold-${ym}" "${JOB_ROOT}/gold_attention_metrics.py" "${BATCH_EXECUTORS}" "${BATCH_SHUFFLE_PARTITIONS}" "${GOLD_TIMEOUT_MIN}" "${n_days}" \
            --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
            --warehouse-prefix "${WAREHOUSE_PREFIX}" \
            --start-date "${d_start}" --end-date "${d_end}"
    done
}

run_optimize() {
    submit_and_wait "optimize-aqe-parts" "${JOB_ROOT}/benchmark_compute_optimization.py" 2 64 "${SILVER_TIMEOUT_MIN}" 3 \
        --bucket "${BUCKET}" --region "${AWS_REGION}" --catalog-type glue \
        --warehouse-prefix "${WAREHOUSE_PREFIX}" \
        --table lakehouse.silver.pageviews_hourly \
        --start-date "${OPTIMIZE_START_DATE}" --end-date "${OPTIMIZE_END_DATE}" --runs 3
}

upload_jobs
case "${MODE}" in
    smoke)    run_smoke ;;
    scaleout) run_scaleout ;;
    layout)   run_layout ;;
    volume)   run_volume ;;
    optimize) run_optimize ;;
    monthly)  run_monthly_batch ;;
    full)     run_smoke; run_scaleout; run_layout; run_volume; run_optimize; run_monthly_batch ;;
    *)        echo "ERROR: unknown MODE=${MODE} (expected smoke|scaleout|layout|volume|optimize|monthly|full)" >&2; exit 2 ;;
esac

if [[ "${DRY_RUN}" != "true" ]]; then
    _docker_aws_env
    abs_out_dir="$(cd "${OUT_DIR}" && pwd)"
    docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp \
        "${AWS_DOCKER_FLAGS[@]}" \
        -v "${abs_out_dir}:/results:ro" \
        docker.io/amazon/aws-cli:2.43.2 \
        s3 sync /results "s3://${BUCKET}/experiments/${RUN_ID}/" --region "${AWS_REGION}"
fi
echo "=== DONE mode=${MODE} dry_run=${DRY_RUN} ledger=${LEDGER_CSV} committed_or_cap=\$${total_reserved_or_spent_usd} (limit=\$${MAX_COMPUTE_USD}) ==="
