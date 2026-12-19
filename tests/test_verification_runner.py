"""Offline unit & safety-guard tests for scripts/verification_runner.py (task.md §3)."""
from __future__ import annotations

import json
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.verification_runner import (
    TrialSpec,
    cleanup_scratch,
    compute_cost_estimates,
    generate_matrix,
    is_protected_prefix,
    main as runner_main,
    summarize_results,
    validate_snapshot_pin,
    validate_trial_matrix,
)


def _sample_trial(tid: str = "T1", target: str = "scratch/r1/T1/warehouse", snap: str = "3351016906220432964") -> TrialSpec:
    return TrialSpec(
        trial_id=tid,
        experiment_group="S8",
        hypothesis="h",
        workload="w",
        input_window="win",
        input_manifest_hash="abc",
        pinned_snapshot_id=snap,
        workers=1,
        exec_cores=4,
        exec_mem="7500m",
        shuffle_partitions=64,
        aqe_enabled=True,
        target_prefix=target,
        block_id=1,
        block_order="1-2-4",
        warmup_policy="fresh",
        timeout_seconds=900,
        validity_rule="ok",
        output_dir=f"experiments/r1/{tid}",
        estimated_minutes=5.0,
        scope_tier="batch_minimal",
    )


def test_matrix_generation_and_snapshot_string_pinning(tmp_path: Path) -> None:
    trials = generate_matrix("verify-test-run", seed=42)
    assert len(trials) >= 70
    validate_trial_matrix(trials, "verify-test-run")
    costs = compute_cost_estimates(trials)
    assert costs["tiers"]["offline"]["estimated_compute_usd"] == 0.0
    assert costs["tiers"]["batch_minimal"]["estimated_compute_usd"] > 0.0


def test_refuses_float_snapshot_and_colliding_or_protected_prefixes() -> None:
    with pytest.raises(ValueError, match="never float"):
        validate_snapshot_pin(3351016906220432964.0)

    assert is_protected_prefix("raw/pageviews/year=2026") is True
    assert is_protected_prefix("iceberg-warehouse-k3s-v2/silver/pageviews_hourly") is True
    assert is_protected_prefix("manifests/serving/active_pins.json") is True
    assert is_protected_prefix("scratch/r1/T1/warehouse") is False

    # Colliding target prefixes rejected
    t1 = _sample_trial("T1", "scratch/r1/shared/warehouse")
    t2 = _sample_trial("T2", "scratch/r1/shared/warehouse")
    with pytest.raises(ValueError, match="Colliding"):
        validate_trial_matrix([t1, t2], "r1")

    # Protected prefix rejected
    t_bad = _sample_trial("T3", "iceberg-warehouse-k3s-v2/silver/pageviews_hourly")
    with pytest.raises(ValueError, match="protected"):
        validate_trial_matrix([t_bad], "r1")


def test_cloud_budget_gate_and_dry_run(tmp_path: Path) -> None:
    rc_plan = runner_main(["plan", "--run-id", "r_gate", "--out-dir", str(tmp_path)])
    assert rc_plan == 0

    # Dry run passes without cloud confirmation
    assert runner_main(["run", "--run-id", "r_gate", "--out-dir", str(tmp_path), "--dry-run"]) == 0

    # Real run blocked without --confirm-cloud / budget / hours
    assert runner_main(["run", "--run-id", "r_gate", "--out-dir", str(tmp_path)]) == 3

    # Over-budget hours blocked
    assert (
        runner_main(
            [
                "run",
                "--run-id",
                "r_gate",
                "--out-dir",
                str(tmp_path),
                "--confirm-cloud",
                "--budget-usd",
                "1.0",
                "--max-hours",
                "10.0",
            ]
        )
        == 3
    )


def test_cleanup_isolated_to_run_id_only(tmp_path: Path) -> None:
    scratch_root = tmp_path / "scratch"
    r1_dir = scratch_root / "run-a" / "trial-1"
    r2_dir = scratch_root / "run-b" / "trial-1"
    r1_dir.mkdir(parents=True)
    r2_dir.mkdir(parents=True)
    (r1_dir / "temp.parquet").write_text("x", encoding="utf-8")
    (r2_dir / "keep.parquet").write_text("y", encoding="utf-8")

    cleanup_scratch(scratch_root, "run-a", dry_run=False)
    assert not (scratch_root / "run-a").exists()
    assert (r2_dir / "keep.parquet").exists()

    with pytest.raises(ValueError, match="Unsafe run_id"):
        cleanup_scratch(scratch_root, "../run-b", dry_run=False)


def test_summarize_excludes_pilots_warmups_and_failed_runs() -> None:
    trials = [
        {"trial_id": "p1", "experiment_group": "S8", "workers": 1, "status": "verified_pass", "is_pilot": True, "elapsed_seconds": 999.0},
        {"trial_id": "w1", "experiment_group": "S8", "workers": 1, "status": "verified_pass", "is_warmup": True, "elapsed_seconds": 888.0},
        {"trial_id": "f1", "experiment_group": "S8", "workers": 4, "status": "failed", "elapsed_seconds": 10.0},
        {"trial_id": "r1_w1", "experiment_group": "S8", "workers": 1, "status": "verified_pass", "elapsed_seconds": 120.0},
        {"trial_id": "r2_w1", "experiment_group": "S8", "workers": 1, "status": "verified_pass", "elapsed_seconds": 130.0},
        {"trial_id": "r1_w4", "experiment_group": "S8", "workers": 4, "status": "verified_pass", "elapsed_seconds": 60.0},
    ]
    res = summarize_results(trials)
    assert res["failed_trials"] == ["f1"]
    by_w = {r["workers"]: r for r in res["summary"]}
    assert by_w[1]["median_s"] == 125.0
    assert by_w[4]["median_s"] == 60.0
    assert by_w[4]["speedup_vs_w1"] == round(125.0 / 60.0, 4)
