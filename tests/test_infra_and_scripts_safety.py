from __future__ import annotations

import os
from pathlib import Path
import subprocess

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_bootstrap_terraform_protects_bucket_and_active_checkpoints():
    main_tf = (REPO_ROOT / "infra/bootstrap/main.tf").read_text(encoding="utf-8")
    vars_tf = (REPO_ROOT / "infra/bootstrap/variables.tf").read_text(encoding="utf-8")

    # Bucket must not hardcode force_destroy = true
    assert "force_destroy = true" not in main_tf
    assert "force_destroy = var.force_destroy" in main_tf
    assert 'variable "force_destroy"' in vars_tf
    assert "default     = false" in vars_tf

    # Blanket TTL must not expire active checkpoints/ prefix
    assert 'prefix = "checkpoints/"' not in main_tf
    assert 'prefix = "checkpoints-retired/"' in main_tf


def test_makefile_separates_safe_stop_from_destructive_reset_and_passes_catalog():
    mk = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")

    # serving-down & stream-down must NOT wipe volumes (-v)
    serving_down_block = mk.split("serving-down:")[1].split("serving-reset:")[0]
    assert "down -v" not in serving_down_block
    stream_down_block = mk.split("stream-down:")[1].split("stream-reset:")[0]
    assert "down -v" not in stream_down_block

    # Destructive reset targets require explicit CONFIRM_RESET=YES guard
    assert 'CONFIRM_RESET' in mk

    # serving-load passes catalog-type, warehouse-prefix, and EXTRA_ARGS
    serving_load_block = mk.split("serving-load:")[1].split("serving-bench:")[0]
    assert "--catalog-type $(CATALOG_TYPE)" in serving_load_block
    assert "--warehouse-prefix $(WAREHOUSE_PREFIX)" in serving_load_block
    assert "$(EXTRA_ARGS)" in serving_load_block


def test_kafka_compose_declares_persistent_volume():
    compose = (REPO_ROOT / "streaming/docker-compose.yml").read_text(encoding="utf-8")
    assert "kafka_data:/tmp/kraft-combined-logs" in compose
    assert "KAFKA_LOG_DIRS" in compose


def test_hourly_pipeline_runner_syntax_and_dry_run(tmp_path):
    script = REPO_ROOT / "scripts/run_hourly_pipeline.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0

    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "TARGET_HOUR": "2026-11-16T16",
        "DRY_RUN": "true",
        "LOCK_FILE": str(tmp_path / "test.lock"),
        "OUT_DIR": str(tmp_path / "out"),
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert '"status": "SUCCEEDED"' in (tmp_path / "out/run_summary.json").read_text(encoding="utf-8")

    # Holding the flock must prevent an overlapping hourly run (exit code 10)
    lock_file = tmp_path / "overlap.lock"
    holder = subprocess.Popen(["flock", str(lock_file), "sleep", "5"])
    try:
        # Brief sync via subshell lock check until holder acquires
        env_locked = {**env, "LOCK_FILE": str(lock_file), "OUT_DIR": str(tmp_path / "out_locked")}
        # Wait up to 2s for holder to acquire lock
        import time

        for _ in range(20):
            probe = subprocess.run(["flock", "-n", str(lock_file), "true"], check=False)
            if probe.returncode != 0:
                break
            time.sleep(0.1)
        res_locked = subprocess.run(
            ["bash", str(script)], env=env_locked, capture_output=True, text=True, check=False
        )
        assert res_locked.returncode == 10
        assert '"status": "SKIPPED_LOCKED"' in (tmp_path / "out_locked/run_summary.json").read_text(
            encoding="utf-8"
        )
    finally:
        holder.terminate()
        holder.wait(timeout=5)
