#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

CONTAINER_RT="${CONTAINER_RT:-docker}"
SPARK_BASE_IMG="${SPARK_BASE_IMG:-wiki-obs-spark:0.1}"
SERVING_BASE_IMG="${SERVING_BASE_IMG:-wiki-obs-serving:0.1}"
SPARK_TEST_IMG="${SPARK_TEST_IMG:-wiki-obs-spark-test:0.1}"
SERVING_TEST_IMG="${SERVING_TEST_IMG:-wiki-obs-serving-test:0.1}"
CH_SERVER_IMG="${CH_SERVER_IMG:-clickhouse/clickhouse-server:24.8-alpine}"

REBUILD=false
BUILD_ONLY=false
REPORT_JSON=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rebuild)
            REBUILD=true
            shift
            ;;
        --build-only)
            BUILD_ONLY=true
            shift
            ;;
        --report-json)
            REPORT_JSON="${2:?--report-json requires a path}"
            shift 2
            ;;
        -h|--help)
            cat <<'EOF'
Usage: scripts/run_local_tests.sh [--rebuild] [--build-only] [--report-json PATH]

Runs the full local test gate without cloud credentials:
  1. Host unit/contract tests (.venv/bin/python -m pytest)
  2. Spark + Iceberg integration tests inside wiki-obs-spark-test:0.1 (0 skips required)
  3. Live ClickHouse integration tests inside wiki-obs-serving-test:0.1 against an isolated ClickHouse container (0 skips required)
EOF
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
    PYTHON_BIN="${REPO_ROOT}/.venv/bin/python"
else
    PYTHON_BIN="$(command -v python3)"
fi

TEST_NET="wiki-obs-test-net-$$"
CH_CONTAINER="wiki-obs-clickhouse-test-$$"
TMP_DIR="$(mktemp -d)"

cleanup() {
    local rc=$?
    "${CONTAINER_RT}" rm -f "${CH_CONTAINER}" >/dev/null 2>&1 || true
    "${CONTAINER_RT}" network rm "${TEST_NET}" >/dev/null 2>&1 || true
    rm -rf "${TMP_DIR}"
    return "${rc}"
}
trap cleanup EXIT

ensure_image() {
    local image="$1"
    local build_cmd="$2"
    if [[ "${REBUILD}" == "true" ]] || ! "${CONTAINER_RT}" image inspect "${image}" >/dev/null 2>&1; then
        echo "=== Building ${image} ==="
        eval "${build_cmd}"
    fi
}

UID_GID="$(id -u):$(id -g)"

ensure_image "${SPARK_BASE_IMG}" \
    "${CONTAINER_RT} build --build-arg UID=$(id -u) --build-arg GID=$(id -g) -f ./processing/spark/Dockerfile -t ${SPARK_BASE_IMG} ."
ensure_image "${SERVING_BASE_IMG}" \
    "${CONTAINER_RT} build -f ./serving/Dockerfile -t ${SERVING_BASE_IMG} ."
ensure_image "${SPARK_TEST_IMG}" \
    "${CONTAINER_RT} build -f ./processing/spark/Dockerfile.test -t ${SPARK_TEST_IMG} ./processing/spark"
ensure_image "${SERVING_TEST_IMG}" \
    "${CONTAINER_RT} build -f ./serving/Dockerfile.test -t ${SERVING_TEST_IMG} ./serving"

if [[ "${BUILD_ONLY}" == "true" ]]; then
    echo "Test images ready: ${SPARK_TEST_IMG}, ${SERVING_TEST_IMG}"
    exit 0
fi

HOST_LOG="${TMP_DIR}/host.log"
SPARK_LOG="${TMP_DIR}/spark.log"
CH_LOG="${TMP_DIR}/clickhouse.log"

host_rc=0
spark_rc=0
ch_rc=0

echo "=== [1/3] Running host unit/contract tests ==="
set +e
"${PYTHON_BIN}" -m pytest -v -rs \
    --ignore=tests/test_silver_and_gold_spark.py \
    --ignore=tests/test_clickhouse_live_integration.py \
    tests/ 2>&1 | tee "${HOST_LOG}"
host_rc=${PIPESTATUS[0]}
set -e

echo "=== [2/3] Running Spark + Iceberg integration tests (${SPARK_TEST_IMG}) ==="
set +e
"${CONTAINER_RT}" run --rm \
    -u "${UID_GID}" \
    -e HOME=/tmp \
    -e PYTHONDONTWRITEBYTECODE=1 \
    -v "${REPO_ROOT}:/workspace:ro" \
    -w /workspace \
    "${SPARK_TEST_IMG}" \
    pytest -v -rs --basetemp=/tmp/pytest -o cache_dir=/tmp/.pytest_cache \
    tests/test_silver_and_gold_spark.py 2>&1 | tee "${SPARK_LOG}"
spark_rc=${PIPESTATUS[0]}
set -e

echo "=== [3/3] Starting isolated ClickHouse test container (${CH_CONTAINER}) ==="
"${CONTAINER_RT}" network create "${TEST_NET}" >/dev/null
"${CONTAINER_RT}" run -d --rm \
    --name "${CH_CONTAINER}" \
    --network "${TEST_NET}" \
    -e CLICKHOUSE_DB=wiki_obs \
    -e CLICKHOUSE_USER=wiki_obs \
    -e CLICKHOUSE_PASSWORD= \
    -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
    "${CH_SERVER_IMG}" >/dev/null

echo "Waiting for ClickHouse readiness..."
"${CONTAINER_RT}" run --rm \
    --network "${TEST_NET}" \
    -u "${UID_GID}" \
    -e HOME=/tmp \
    "${SERVING_TEST_IMG}" \
    python -c "
import time, urllib.request
url = 'http://${CH_CONTAINER}:8123/ping'
for _ in range(45):
    try:
        with urllib.request.urlopen(url, timeout=1.0) as r:
            if r.status == 200:
                print('ClickHouse ready')
                raise SystemExit(0)
    except Exception:
        time.sleep(1.0)
raise SystemExit('ClickHouse did not become ready in time')
"

echo "=== Running Live ClickHouse integration tests (${SERVING_TEST_IMG}) ==="
set +e
"${CONTAINER_RT}" run --rm \
    --network "${TEST_NET}" \
    -u "${UID_GID}" \
    -e HOME=/tmp \
    -e PYTHONDONTWRITEBYTECODE=1 \
    -e CH_HOST="${CH_CONTAINER}" \
    -e CH_PORT=8123 \
    -e CH_USER=wiki_obs \
    -e CH_PASSWORD= \
    -v "${REPO_ROOT}:/workspace:ro" \
    -w /workspace \
    "${SERVING_TEST_IMG}" \
    pytest -v -rs --basetemp=/tmp/pytest -o cache_dir=/tmp/.pytest_cache \
    tests/test_clickhouse_live_integration.py 2>&1 | tee "${CH_LOG}"
ch_rc=${PIPESTATUS[0]}
set -e

HOST_PYTHON_VER="$("${PYTHON_BIN}" --version 2>&1 || echo "unknown")"
HOST_PYTEST_VER="$("${PYTHON_BIN}" -m pytest --version 2>&1 | head -n 1 || echo "unknown")"
DOCKER_VER="$("${CONTAINER_RT}" --version 2>&1 || echo "unknown")"

"${PYTHON_BIN}" - \
    "${HOST_LOG}" "${host_rc}" \
    "${SPARK_LOG}" "${spark_rc}" \
    "${CH_LOG}" "${ch_rc}" \
    "${REPORT_JSON}" \
    "${HOST_PYTHON_VER}" "${HOST_PYTEST_VER}" "${DOCKER_VER}" \
    "${SPARK_TEST_IMG}" "${SERVING_TEST_IMG}" "${CH_SERVER_IMG}" <<'PY'
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

args = sys.argv[1:]
suites_raw = [
    ("host_unit_and_contracts", Path(args[0]), int(args[1]), True),
    ("spark_iceberg_integration", Path(args[2]), int(args[3]), True),
    ("clickhouse_live_integration", Path(args[4]), int(args[5]), True),
]
report_path = args[6]
host_python_ver = args[7]
host_pytest_ver = args[8]
docker_ver = args[9]
spark_test_img = args[10]
serving_test_img = args[11]
ch_server_img = args[12]


def parse_counts(text: str) -> dict[str, int]:
    counts = {"passed": 0, "failed": 0, "skipped": 0, "errors": 0}
    summary_line = ""
    for line in reversed(text.splitlines()):
        if re.search(r"\b(passed|failed|skipped|error|errors)\b", line) and "===" in line:
            summary_line = line
            break
    if not summary_line:
        return counts
    for key, pat in (
        ("passed", r"(\d+)\s+passed"),
        ("failed", r"(\d+)\s+failed"),
        ("skipped", r"(\d+)\s+skipped"),
        ("errors", r"(\d+)\s+errors?"),
    ):
        m = re.search(pat, summary_line)
        if m:
            counts[key] = int(m.group(1))
    return counts


def parse_platform_line(text: str) -> str:
    for line in text.splitlines():
        if line.startswith("platform "):
            return line.strip()
    return "unknown"


def parse_failures(text: str) -> list[str]:
    failures: list[str] = []
    for line in text.splitlines():
        m = re.match(r"^(?:FAILED|ERROR)\s+(.+?)(?:\s+-\s+.*)?$", line.strip())
        if m:
            failures.append(m.group(1).strip())
    return failures


def collect_git_provenance() -> dict[str, str]:
    def _run_git(cmd: list[str]) -> str:
        res = subprocess.run(cmd, capture_output=True, text=True, check=False)
        return res.stdout.strip() if res.returncode == 0 else "unknown"

    branch = _run_git(["git", "rev-parse", "--abbrev-ref", "HEAD"])
    head_sha = _run_git(["git", "rev-parse", "HEAD"])

    hasher = hashlib.sha256()
    diff_res = subprocess.run(["git", "diff", "HEAD"], capture_output=True, check=False)
    if diff_res.returncode == 0:
        hasher.update(diff_res.stdout)
    untracked_res = subprocess.run(
        ["git", "ls-files", "--others", "--exclude-standard"],
        capture_output=True,
        text=True,
        check=False,
    )
    if untracked_res.returncode == 0:
        for rel_path in sorted(line.strip() for line in untracked_res.stdout.splitlines() if line.strip()):
            hasher.update(rel_path.encode("utf-8"))
            p = Path(rel_path)
            if p.is_file():
                hasher.update(p.read_bytes())

    return {
        "branch": branch,
        "head_sha": head_sha,
        "working_tree_diff_sha256": hasher.hexdigest(),
    }


results = []
total_counts = {"passed": 0, "failed": 0, "errors": 0, "skipped": 0}
unresolved_failures: set[str] = set()
suite_logs: dict[str, str] = {}
overall_ok = True
print("\n=== Local Test Gate Summary ===")
for name, log_path, rc, forbid_skips in suites_raw:
    text = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
    suite_logs[name] = text
    c = parse_counts(text)
    for k in total_counts:
        total_counts[k] += c[k]
    unresolved_failures.update(parse_failures(text))
    skip_violation = forbid_skips and c["skipped"] > 0
    suite_ok = (rc == 0) and (c["failed"] == 0) and (c["errors"] == 0) and (c["passed"] > 0) and not skip_violation
    if not suite_ok:
        overall_ok = False
    status = "PASS" if suite_ok else "FAIL"
    print(
        f"  {name:<28} {status}  "
        f"passed={c['passed']} failed={c['failed']} errors={c['errors']} skipped={c['skipped']} rc={rc}"
    )
    results.append({
        "suite": name,
        "status": status,
        "exit_code": rc,
        "forbid_skips": forbid_skips,
        **c,
    })

if report_path:
    out = Path(report_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git": collect_git_provenance(),
        "test_commands": {
            "host_unit_and_contracts": (
                f"{sys.executable} -m pytest -v -rs "
                "--ignore=tests/test_silver_and_gold_spark.py "
                "--ignore=tests/test_clickhouse_live_integration.py tests/"
            ),
            "spark_iceberg_integration": (
                f"docker run --rm {spark_test_img} "
                "pytest -v -rs tests/test_silver_and_gold_spark.py"
            ),
            "clickhouse_live_integration": (
                f"docker run --rm {serving_test_img} "
                "pytest -v -rs tests/test_clickhouse_live_integration.py"
            ),
        },
        "runtime_versions": {
            "host_python": host_python_ver,
            "host_pytest": host_pytest_ver,
            "docker_version": docker_ver,
            "spark_test_image": f"{spark_test_img} ({parse_platform_line(suite_logs['spark_iceberg_integration'])})",
            "serving_test_image": f"{serving_test_img} ({parse_platform_line(suite_logs['clickhouse_live_integration'])})",
            "clickhouse_server_image": ch_server_img,
        },
        "overall_passed": overall_ok,
        "total_counts": total_counts,
        "suites": results,
        "unresolved_failures": sorted(unresolved_failures),
        "scope": {
            "verified": "local_unit_contracts_spark_iceberg_and_live_clickhouse",
            "cloud_network_acceptance": "PENDING_CLOUD",
            "cloud_budget_approved": False,
        },
    }
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

raise SystemExit(0 if overall_ok else 1)
PY
