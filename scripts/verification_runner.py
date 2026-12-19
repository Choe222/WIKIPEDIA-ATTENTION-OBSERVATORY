#!/usr/bin/env python3
"""Controlled experiment matrix planner, safety guard, and runner (task.md §3–§9).

Cloud execution (`pilot` / `run` without `--dry-run`) is strictly blocked unless
`--confirm-cloud --budget-usd <X> --max-hours <Y>` are explicitly provided.
"""
from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import random
import statistics
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

PROTECTED_PREFIXES = (
    "raw/",
    "iceberg-warehouse-k3s-v2/",
    "iceberg-warehouse-k3s-v2-stream/",
    "manifests/ingestion/",
    "manifests/serving/active_pins.json",
    "checkpoints/stream_pageviews/",
)

PINNED_SNAPSHOTS = {
    "silver_pageviews_hourly": "3351016906220432964",
    "silver_layout_day_only": "7446828999621025567",
    "silver_layout_day_lang": "719978174619760685",
    "gold_pageviews_daily": "8427015957958753584",
    "gold_hourly_traffic_summary": "3324198232899120864",
    "gold_pageviews_hourly_top": "1596499363782658600",
    "gold_attention_bursts": "3168080773481894369",
}

LINODE_4NODE_HOURLY_USD = 0.576  # 4 x g6-standard-6 ($0.144/hr each)
S3_BASE_MONTHLY_USD = 5.0


@dataclass
class TrialSpec:
    trial_id: str
    experiment_group: str
    hypothesis: str
    workload: str
    input_window: str
    input_manifest_hash: str
    pinned_snapshot_id: str
    workers: int
    exec_cores: int
    exec_mem: str
    shuffle_partitions: int
    aqe_enabled: bool
    target_prefix: str
    block_id: int
    block_order: str
    warmup_policy: str
    timeout_seconds: int
    validity_rule: str
    output_dir: str
    estimated_minutes: float
    scope_tier: str
    status: str = "planned"


def validate_snapshot_pin(snapshot_id: Any) -> str:
    if isinstance(snapshot_id, float) or isinstance(snapshot_id, bool):
        raise ValueError(f"Snapshot ID must be an exact string/int, never float/bool: {snapshot_id!r}")
    s = str(snapshot_id).strip()
    if not s or not s.isdigit():
        raise ValueError(f"Invalid pinned snapshot ID: {snapshot_id!r}")
    return s


def is_protected_prefix(prefix: str) -> bool:
    norm = prefix.lstrip("/")
    return any(norm == p.rstrip("/") or norm.startswith(p) for p in PROTECTED_PREFIXES)


def validate_trial_matrix(trials: list[TrialSpec], run_id: str) -> None:
    seen_ids: set[str] = set()
    seen_targets: set[str] = set()
    for t in trials:
        if t.trial_id in seen_ids:
            raise ValueError(f"Duplicate trial_id: {t.trial_id}")
        seen_ids.add(t.trial_id)

        if is_protected_prefix(t.target_prefix):
            raise ValueError(f"Refusing protected target_prefix: {t.target_prefix}")
        if f"scratch/{run_id}/" not in t.target_prefix and t.experiment_group != "A04_8A" and t.experiment_group != "E02_READ":
            raise ValueError(f"Target prefix must live under scratch/{run_id}/: {t.target_prefix}")
        if t.target_prefix in seen_targets and t.experiment_group not in ("E02_READ", "E01_Q", "A04_8A"):
            raise ValueError(f"Colliding target_prefix across mutable trials: {t.target_prefix}")
        seen_targets.add(t.target_prefix)

        for part in t.pinned_snapshot_id.split(","):
            validate_snapshot_pin(part)


def build_balanced_worker_blocks(seed: int = 20261218, num_blocks: int = 3) -> list[list[int]]:
    base_orders = [[1, 2, 4], [2, 4, 1], [4, 1, 2]]
    rng = random.Random(seed)
    blocks = []
    for idx in range(num_blocks):
        order = list(base_orders[idx % len(base_orders)])
        if idx >= 3:
            rng.shuffle(order)
        blocks.append(order)
    return blocks


def generate_matrix(run_id: str, seed: int = 20261218) -> list[TrialSpec]:
    trials: list[TrialSpec] = []
    input_hash_ref = hashlib.sha256(b"wiki-obs-888h-20261025T00-20261130T23").hexdigest()[:16]
    blocks = build_balanced_worker_blocks(seed=seed, num_blocks=3)
    rng = random.Random(seed)

    # Pair S8 (8h) & S (192h) in same blocks, alternating size order per block
    for b_idx, w_order in enumerate(blocks, 1):
        size_pair = [("S8", "2026-11-01T00..07", 4.0), ("S", "2026-11-01T00..08T23", 12.0)]
        if b_idx % 2 == 0:
            size_pair = list(reversed(size_pair))
        order_str = "-".join(str(w) for w in w_order)
        for grp, win, est_m in size_pair:
            for w in w_order:
                tid = f"{grp}_b{b_idx}_w{w}"
                trials.append(
                    TrialSpec(
                        trial_id=tid,
                        experiment_group=grp,
                        hypothesis=f"{grp}: worker scaling 1/2/4 at p=64 on empty target",
                        workload=f"silver_pageviews.py ({'8h' if grp == 'S8' else '192h'})",
                        input_window=win,
                        input_manifest_hash=input_hash_ref,
                        pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                        workers=w,
                        exec_cores=4,
                        exec_mem="7500m",
                        shuffle_partitions=64,
                        aqe_enabled=True,
                        target_prefix=f"scratch/{run_id}/{tid}/warehouse",
                        block_id=b_idx,
                        block_order=f"{grp}:{order_str}",
                        warmup_policy="fresh_spark_app_per_trial",
                        timeout_seconds=900 if grp == "S8" else 2400,
                        validity_rule="zero_corrupt_rows,exact_hour_full_outer_join_ok",
                        output_dir=f"experiments/{run_id}/{tid}",
                        estimated_minutes=est_m * (4.0 / max(w, 1) * 0.45 + 0.55),
                        scope_tier="batch_minimal" if w in (1, 4) else "batch_full",
                    )
                )

    # V (E06 volume scaling at 4 workers: 24h, 72h; 192h reused from S_b*_w4)
    for b_idx in range(1, 4):
        vols = [("24h", "2026-11-01T00..23", 4.5), ("72h", "2026-11-01T00..03T23", 7.5)]
        if b_idx % 2 == 0:
            vols = list(reversed(vols))
        for v_lbl, win, est_m in vols:
            tid = f"V_{v_lbl}_b{b_idx}_w4"
            trials.append(
                TrialSpec(
                    trial_id=tid,
                    experiment_group="V",
                    hypothesis="E06 volume scaling 24h/72h/192h at 4 workers, p=64, empty target",
                    workload=f"silver_pageviews.py ({v_lbl})",
                    input_window=win,
                    input_manifest_hash=input_hash_ref,
                    pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    workers=4,
                    exec_cores=4,
                    exec_mem="7500m",
                    shuffle_partitions=64,
                    aqe_enabled=True,
                    target_prefix=f"scratch/{run_id}/{tid}/warehouse",
                    block_id=b_idx,
                    block_order="24h-72h" if b_idx % 2 else "72h-24h",
                    warmup_policy="fresh_spark_app_per_trial",
                    timeout_seconds=1800,
                    validity_rule="exact_row_view_parity_vs_silver_ref",
                    output_dir=f"experiments/{run_id}/{tid}",
                    estimated_minutes=est_m,
                    scope_tier="batch_minimal",
                )
            )

    # G (Gold 4 tables 16-20/11 reading pinned Silver from 02/11)
    for b_idx, w_order in enumerate(blocks, 1):
        order_str = "-".join(str(w) for w in w_order)
        for w in w_order:
            tid = f"G_b{b_idx}_w{w}"
            trials.append(
                TrialSpec(
                    trial_id=tid,
                    experiment_group="G",
                    hypothesis="Gold 5d recompute (16-20/11 + 14d history) across 1/2/4 workers",
                    workload="gold_attention_metrics.py (DISK_ONLY, p=128)",
                    input_window="2026-11-02..2026-11-20 (emit 16..20)",
                    input_manifest_hash=input_hash_ref,
                    pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    workers=w,
                    exec_cores=4,
                    exec_mem="7500m",
                    shuffle_partitions=128,
                    aqe_enabled=True,
                    target_prefix=f"scratch/{run_id}/{tid}/warehouse",
                    block_id=b_idx,
                    block_order=order_str,
                    warmup_policy="fresh_spark_app_per_trial",
                    timeout_seconds=3600,
                    validity_rule="4_gold_tables_parity_vs_pinned_gold_or_oom_recorded",
                    output_dir=f"experiments/{run_id}/{tid}",
                    estimated_minutes=14.0 * (4.0 / w * 0.7 + 0.3),
                    scope_tier="batch_minimal" if w in (1, 4) else "batch_full",
                )
            )

    # F (End-to-end raw -> Silver -> Gold -> ClickHouse -> Dashboard UI read)
    for b_idx, w_order in enumerate(blocks, 1):
        order_str = "-".join(str(w) for w in w_order)
        for w in w_order:
            tid = f"F_b{b_idx}_w{w}"
            trials.append(
                TrialSpec(
                    trial_id=tid,
                    experiment_group="F",
                    hypothesis="End-to-end time to UI cutoff 16-20/11 over pre-staged <=15/11 Silver",
                    workload="silver + gold + load_clickhouse + dashboard_query",
                    input_window="2026-11-16..2026-11-20 (pre-staged <=15/11)",
                    input_manifest_hash=input_hash_ref,
                    pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    workers=w,
                    exec_cores=4,
                    exec_mem="7500m",
                    shuffle_partitions=128,
                    aqe_enabled=True,
                    target_prefix=f"scratch/{run_id}/{tid}/warehouse",
                    block_id=b_idx,
                    block_order=order_str,
                    warmup_policy="fresh_spark_app_and_isolated_ch_db",
                    timeout_seconds=4500,
                    validity_rule="ui_cutoff_matches_2026-11-20T23_and_totals_verified",
                    output_dir=f"experiments/{run_id}/{tid}",
                    estimated_minutes=22.0 * (4.0 / w * 0.65 + 0.35),
                    scope_tier="batch_minimal" if w == 4 else "batch_full",
                )
            )

    # M (Optional MERGE vs empty on 24h)
    for b_idx in range(1, 4):
        tid = f"M_merge_24h_b{b_idx}_w4"
        trials.append(
            TrialSpec(
                trial_id=tid,
                experiment_group="M",
                hypothesis="MERGE into pre-populated 24h target vs empty append (V_24h)",
                workload="silver_pageviews.py (MERGE 24h)",
                input_window="2026-11-01T00..23",
                input_manifest_hash=input_hash_ref,
                pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                workers=4,
                exec_cores=4,
                exec_mem="7500m",
                shuffle_partitions=64,
                aqe_enabled=True,
                target_prefix=f"scratch/{run_id}/{tid}/warehouse",
                block_id=b_idx,
                block_order="merge",
                warmup_policy="pre_populated_target_outside_clock",
                timeout_seconds=1800,
                validity_rule="exact_row_view_parity_no_dupes",
                output_dir=f"experiments/{run_id}/{tid}",
                estimated_minutes=6.5,
                scope_tier="extended",
            )
        )

    # E02 (AB/BA on existing 72h layout snapshots)
    for pair_idx in range(1, 6):
        ab = "day_only->day_lang" if pair_idx % 2 else "day_lang->day_only"
        tid = f"E02_pair{pair_idx}"
        trials.append(
            TrialSpec(
                trial_id=tid,
                experiment_group="E02_READ",
                hypothesis="AB/BA partition pruning latency + real read bytes on existing 72h snapshots",
                workload="benchmark_storage_layout.py (EN, VI, All; narrow & full filter)",
                input_window="2026-11-01..2026-11-03",
                input_manifest_hash=input_hash_ref,
                pinned_snapshot_id=f"{PINNED_SNAPSHOTS['silver_layout_day_only']},{PINNED_SNAPSHOTS['silver_layout_day_lang']}",
                workers=4,
                exec_cores=4,
                exec_mem="7500m",
                shuffle_partitions=32,
                aqe_enabled=True,
                target_prefix=f"scratch/{run_id}/e02_readonly_metrics",
                block_id=pair_idx,
                block_order=ab,
                warmup_policy="1_warmup_per_query_then_AB_BA",
                timeout_seconds=900,
                validity_rule="query_result_sha256_equal_across_layouts",
                output_dir=f"experiments/{run_id}/{tid}",
                estimated_minutes=2.5,
                scope_tier="serving_and_replay",
            )
        )

    # O06 (AQE x shuffle partitions, hashing every timed run)
    o06_cfgs = [(False, 16), (False, 64), (False, 200), (True, 16), (True, 64), (True, 200)]
    for b_idx in range(1, 4):
        shuffled = list(o06_cfgs)
        rng.shuffle(shuffled)
        order_str = ",".join(f"{'aqe' if a else 'noaqe'}_p{p}" for a, p in shuffled)
        tid = f"O06_b{b_idx}"
        trials.append(
            TrialSpec(
                trial_id=tid,
                experiment_group="O06",
                hypothesis="AQE on/off x p=16/64/200 with per-run result hashing & executed plan capture",
                workload="benchmark_compute_optimization.py",
                input_window="2026-11-01..2026-11-03",
                input_manifest_hash=input_hash_ref,
                pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                workers=4,
                exec_cores=4,
                exec_mem="7500m",
                shuffle_partitions=64,
                aqe_enabled=True,
                target_prefix=f"scratch/{run_id}/{tid}/metrics",
                block_id=b_idx,
                block_order=order_str,
                warmup_policy="1_warmup_then_timed_runs_all_hashed",
                timeout_seconds=1200,
                validity_rule="all_timed_runs_sha256_match_baseline",
                output_dir=f"experiments/{run_id}/{tid}",
                estimated_minutes=9.0,
                scope_tier="extended",
            )
        )

    # E01 & Q (ClickHouse isolated load + 1-client & 4-client >=100 req/cell)
    for cl_mode in ("1client", "4clients"):
        tid = f"E01_Q_{cl_mode}"
        trials.append(
            TrialSpec(
                trial_id=tid,
                experiment_group="E01_Q",
                hypothesis="Same-engine detail vs preagg + Q01-Q06 p95 under 1 vs 4 concurrent clients",
                workload=f"load_clickhouse + run_query_suite ({cl_mode}, >=100 req/cell)",
                input_window="2026-11-01..2026-11-30",
                input_manifest_hash=input_hash_ref,
                pinned_snapshot_id=",".join(
                    [
                        PINNED_SNAPSHOTS["gold_pageviews_daily"],
                        PINNED_SNAPSHOTS["gold_hourly_traffic_summary"],
                        PINNED_SNAPSHOTS["gold_pageviews_hourly_top"],
                        PINNED_SNAPSHOTS["gold_attention_bursts"],
                    ]
                ),
                workers=1,
                exec_cores=4,
                exec_mem="n/a",
                shuffle_partitions=0,
                aqe_enabled=False,
                target_prefix=f"scratch/{run_id}/clickhouse_isolated",
                block_id=1 if cl_mode == "1client" else 2,
                block_order=cl_mode,
                warmup_policy="controlled_cache_on_and_off",
                timeout_seconds=1200,
                validity_rule="exact_same_engine_row_parity_and_100_req_per_cell",
                output_dir=f"experiments/{run_id}/{tid}",
                estimated_minutes=8.0,
                scope_tier="serving_and_replay",
            )
        )

    # P08 (2 consecutive hours 01/11 00-01 UTC at exact 1x valid-event rate + speedup run)
    for b_idx in range(1, 4):
        tid = f"P08_2h_b{b_idx}"
        trials.append(
            TrialSpec(
                trial_id=tid,
                experiment_group="P08",
                hypothesis="2 consecutive unsampled hours full-outer-join parity + ACK->commit->publish->UI latency",
                workload="replay_producer + stream_pageviews (15s trig, 30k cap) + stream_publisher",
                input_window="2026-11-01T00..01 (2h unsampled)",
                input_manifest_hash=input_hash_ref,
                pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                workers=3,
                exec_cores=4,
                exec_mem="6g",
                shuffle_partitions=12,
                aqe_enabled=True,
                target_prefix=f"scratch/{run_id}/{tid}/stream",
                block_id=b_idx,
                block_order="1x_then_speedup",
                warmup_policy="fresh_topic_ckpt_table_journal",
                timeout_seconds=7800,
                validity_rule="full_outer_join_2h_exact_and_checkpoint_parity_pass",
                output_dir=f"experiments/{run_id}/{tid}",
                estimated_minutes=75.0 if b_idx == 1 else 25.0,  # b1 includes 2h real-time 1x or separate speedup
                scope_tier="serving_and_replay",
            )
        )

    # E04 Continuous (3 blocks x 3 rates: light, near-threshold, overload)
    for b_idx in range(1, 4):
        rates = [250, 550, 800]
        rng.shuffle(rates)
        order_str = "-".join(str(r) for r in rates)
        for rps in rates:
            tid = f"E04_cont_b{b_idx}_r{rps}"
            trials.append(
                TrialSpec(
                    trial_id=tid,
                    experiment_group="E04_CONT",
                    hypothesis="Continuous-rate lag slope (5 warmup + >=15 measurement batches, >=15 min)",
                    workload=f"replay_producer ({rps} ev/s) + stream_pageviews (15s trig, 30k cap)",
                    input_window="2026-11-01T00..05 continuous",
                    input_manifest_hash=input_hash_ref,
                    pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    workers=3,
                    exec_cores=4,
                    exec_mem="6g",
                    shuffle_partitions=12,
                    aqe_enabled=True,
                    target_prefix=f"scratch/{run_id}/{tid}/stream",
                    block_id=b_idx,
                    block_order=order_str,
                    warmup_policy="5_warmup_batches_locked_by_slowest_pilot",
                    timeout_seconds=2400,
                    validity_rule="kafka_endOffset_vs_spark_endOffset_vector_complete",
                    output_dir=f"experiments/{run_id}/{tid}",
                    estimated_minutes=22.0,
                    scope_tier="serving_and_replay",
                )
            )

    # E05 Fault Recovery (3 blocks x control, worker, driver, broker_pvc)
    faults = ["control", "worker", "driver", "broker_pvc"]
    for b_idx in range(1, 4):
        f_order = list(faults)
        rng.shuffle(f_order)
        order_str = "-".join(f_order)
        for flt in f_order:
            tid = f"E05_b{b_idx}_{flt}"
            trials.append(
                TrialSpec(
                    trial_id=tid,
                    experiment_group="E05",
                    hypothesis=f"Controlled single fault ({flt}) at active batch with full checkpoint parity",
                    workload=f"stream_pageviews + verify_streaming_recovery (NO --skip-checkpoint-parity)",
                    input_window="2026-11-01T00..01 (stable rate from E04)",
                    input_manifest_hash=input_hash_ref,
                    pinned_snapshot_id=PINNED_SNAPSHOTS["silver_pageviews_hourly"],
                    workers=3,
                    exec_cores=4,
                    exec_mem="6g",
                    shuffle_partitions=12,
                    aqe_enabled=True,
                    target_prefix=f"scratch/{run_id}/{tid}/stream",
                    block_id=b_idx,
                    block_order=order_str,
                    warmup_policy="fault_after_commit_0_during_active_task",
                    timeout_seconds=1800,
                    validity_rule="zero_dupes_zero_missing_keys_and_checkpoint_parity_ok",
                    output_dir=f"experiments/{run_id}/{tid}",
                    estimated_minutes=14.0,
                    scope_tier="serving_and_replay",
                )
            )

    # A04 / 8A (Offline completed)
    trials.append(
        TrialSpec(
            trial_id="A04_8A_offline",
            experiment_group="A04_8A",
            hypothesis="Independent M0 audit + EN/VI stratified M0 vs (50,50) vs M1 + synthetic spike test",
            workload="scripts/verify_m0_independent.py + scripts/run_8a_en_vi_analysis.py",
            input_window="2026-10-25..2026-11-30",
            input_manifest_hash=input_hash_ref,
            pinned_snapshot_id=f"{PINNED_SNAPSHOTS['silver_pageviews_hourly']},{PINNED_SNAPSHOTS['gold_attention_bursts']}",
            workers=0,
            exec_cores=0,
            exec_mem="local",
            shuffle_partitions=0,
            aqe_enabled=False,
            target_prefix=f"results/verification-offline",
            block_id=1,
            block_order="offline",
            warmup_policy="n/a",
            timeout_seconds=1800,
            validity_rule="m0_matches_published_gold_and_synthetic_suite_pass",
            output_dir="results/verification-offline",
            estimated_minutes=10.0,
            scope_tier="offline",
            status="completed_offline",
        )
    )

    validate_trial_matrix(trials, run_id)
    return trials


def compute_cost_estimates(trials: list[TrialSpec]) -> dict[str, Any]:
    tiers_def = {
        "offline": ("Offline only (0A/0B, log reanalysis, 8A, runner tests, slides, local demo prep)", {"offline"}),
        "batch_minimal": ("Batch tối thiểu (12 S8/S @1w&4w + 6 V + 6 G @1w&4w + 3 F @4w = 27 runs + 2 pilot)", {"batch_minimal"}),
        "batch_full": ("Batch đầy đủ (18 S8/S + 6 V + 9 G + 9 F = 42 runs + 2 pilot)", {"batch_minimal", "batch_full"}),
        "serving_and_replay": ("Phục vụ và replay (E02 5 pairs + E01_Q + P08 3x + E04 9x + E05 12x)", {"serving_and_replay"}),
        "extended": ("Mở rộng (M 3x MERGE + O06 3x)", {"extended"}),
    }

    tier_reports: dict[str, Any] = {}
    for key, (desc, allowed_tiers) in tiers_def.items():
        subset = [t for t in trials if t.scope_tier in allowed_tiers]
        if key == "offline":
            tier_reports[key] = {
                "description": desc,
                "trial_count": len(subset),
                "compute_hours": 0.0,
                "estimated_compute_usd": 0.0,
                "uncertainty_range_usd": [0.0, 0.0],
            }
            continue
        exec_mins = sum(t.estimated_minutes for t in subset)
        # Add provisioning + image build + cleanup overhead (~45 min per cluster session) + 20% idle/teardown buffer
        pilot_mins = 35.0 if key in ("batch_minimal", "batch_full") else (25.0 if key == "serving_and_replay" else 0.0)
        total_mins = (exec_mins + pilot_mins + 45.0) * 1.2
        hours = round(total_mins / 60.0, 2)
        cost = round(hours * LINODE_4NODE_HOURLY_USD, 2)
        tier_reports[key] = {
            "description": desc,
            "trial_count": len(subset),
            "estimated_exec_minutes": round(exec_mins, 1),
            "total_cluster_hours_with_overhead": hours,
            "hourly_rate_4x_g6_standard_6_usd": LINODE_4NODE_HOURLY_USD,
            "estimated_compute_usd": cost,
            "uncertainty_range_usd": [round(cost * 0.75, 2), round(cost * 1.35, 2)],
            "recommended_watchdog_ttl_hours": round(hours * 1.5, 1),
        }

    return {
        "pricing_basis": {
            "cluster": "4 x Linode g6-standard-6 (6 vCPU / 16 GiB RAM each, sg-sin-2)",
            "compute_rate_usd_per_hour": LINODE_4NODE_HOURLY_USD,
            "object_storage_base_usd_per_month": S3_BASE_MONTHLY_USD,
            "note": "Scratch data (<30 GB) remains inside existing 250 GB base object storage quota unless exceeded.",
        },
        "tiers": tier_reports,
    }


def build_dry_run_script(run_id: str, trials: list[TrialSpec]) -> str:
    lines = [
        "#!/usr/bin/env bash",
        "# Dry-run command plan generated by scripts/verification_runner.py",
        "# DO NOT execute without explicit cloud budget & time authorization.",
        "set -euo pipefail",
        f"RUN_ID={run_id}",
        'BUCKET="${BUCKET:?Set BUCKET}"',
        'REGION="${REGION:-sg-sin-1}"',
        "",
    ]
    for t in trials[:12]:
        lines.append(f"# [{t.trial_id}] {t.hypothesis}")
        lines.append(
            f"#   workers={t.workers} shuffle={t.shuffle_partitions} aqe={t.aqe_enabled} "
            f"target=s3a://${{BUCKET}}/{t.target_prefix} pin={t.pinned_snapshot_id}"
        )
    lines.append("")
    lines.append(f"# Total planned matrix trials: {len(trials)}")
    lines.append(f"# To inspect cost estimate: cat results/verification-offline/cost_estimate.md")
    lines.append(
        f"# To run pilot after user approval: .venv/bin/python scripts/verification_runner.py pilot --run-id {run_id} --confirm-cloud --budget-usd <USD> --max-hours <H>"
    )
    return "\n".join(lines) + "\n"


def summarize_results(trials: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate valid measured trials (excluding pilot/warmup/invalid) by (group, workers)."""
    grouped: dict[tuple[str, int], list[float]] = {}
    failed: list[str] = []
    for tr in trials:
        status = tr.get("status")
        if status == "failed" or tr.get("is_pilot") or tr.get("is_warmup"):
            if status == "failed":
                failed.append(str(tr.get("trial_id")))
            continue
        if status == "verified_pass" and tr.get("elapsed_seconds") is not None:
            grouped.setdefault((str(tr["experiment_group"]), int(tr["workers"])), []).append(float(tr["elapsed_seconds"]))

    summary_rows = []
    baselines: dict[str, float] = {}
    for (grp, w), vals in sorted(grouped.items()):
        med = statistics.median(vals)
        if w == 1:
            baselines[grp] = med
        summary_rows.append(
            {
                "experiment_group": grp,
                "workers": w,
                "n": len(vals),
                "samples_s": vals,
                "median_s": round(med, 3),
                "min_s": min(vals),
                "max_s": max(vals),
            }
        )
    for row in summary_rows:
        b = baselines.get(row["experiment_group"])
        if b and row["median_s"] > 0:
            sp = b / row["median_s"]
            row["speedup_vs_w1"] = round(sp, 4)
            row["efficiency"] = round(sp / max(row["workers"], 1), 4)
            row["abs_diff_s"] = round(b - row["median_s"], 3)
    return {"summary": summary_rows, "failed_trials": failed}


def cleanup_scratch(scratch_root: Path, run_id: str, dry_run: bool = True) -> list[str]:
    """Delete ONLY scratch/<run_id>/ directories; refuse protected paths."""
    if not run_id or "/" in run_id or ".." in run_id:
        raise ValueError(f"Unsafe run_id for cleanup: {run_id!r}")
    target = (scratch_root / run_id).resolve()
    base = scratch_root.resolve()
    if target == base or base not in target.parents:
        raise ValueError(f"Refusing cleanup outside scratch_root: {target}")
    rel = f"scratch/{run_id}/"
    if is_protected_prefix(rel):
        raise ValueError(f"Protected prefix cannot be cleaned: {rel}")
    removed: list[str] = []
    if target.exists():
        for p in sorted(target.rglob("*"), reverse=True):
            removed.append(str(p))
            if not dry_run:
                if p.is_file() or p.is_symlink():
                    p.unlink()
                elif p.is_dir():
                    p.rmdir()
        removed.append(str(target))
        if not dry_run:
            target.rmdir()
    return removed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    for name in ("plan", "pilot", "run", "verify", "summarize", "resume", "cleanup"):
        p = sub.add_parser(name)
        p.add_argument("--run-id", required=True)
        p.add_argument("--out-dir", type=Path, default=Path("results/verification-offline"))
        if name in ("pilot", "run"):
            p.add_argument("--confirm-cloud", action="store_true")
            p.add_argument("--budget-usd", type=float, default=0.0)
            p.add_argument("--max-hours", type=float, default=0.0)
            p.add_argument("--dry-run", action="store_true")
        if name == "plan":
            p.add_argument("--seed", type=int, default=20261218)
        if name == "cleanup":
            p.add_argument("--scratch-root", type=Path, default=Path("scratch"))
            p.add_argument("--execute", action="store_true")

    args = parser.parse_args(argv)

    if args.cmd == "plan":
        args.out_dir.mkdir(parents=True, exist_ok=True)
        trials = generate_matrix(args.run_id, seed=args.seed)
        costs = compute_cost_estimates(trials)

        csv_path = args.out_dir / "experiment_matrix.csv"
        fields = list(asdict(trials[0]).keys())
        with csv_path.open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            for t in trials:
                w.writerow(asdict(t))

        plan_doc = {
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "run_id": args.run_id,
            "seed": args.seed,
            "pinned_snapshots": PINNED_SNAPSHOTS,
            "total_trials": len(trials),
            "trials": [asdict(t) for t in trials],
        }
        (args.out_dir / "plan.json").write_text(json.dumps(plan_doc, indent=2) + "\n", encoding="utf-8")
        (args.out_dir / "cost_estimate.json").write_text(json.dumps(costs, indent=2) + "\n", encoding="utf-8")

        md = [
            "# Cloud Verification Plan & Cost Estimate",
            "",
            f"- **Run ID:** `{args.run_id}` | **Total matrix trials:** {len(trials)} (plus `A04_8A_offline` completed locally)",
            f"- **Pricing basis:** 4 × Linode `g6-standard-6` = `${LINODE_4NODE_HOURLY_USD}/hr` (`$0.144/hr` per VM) + S3 base `${S3_BASE_MONTHLY_USD}/mo`.",
            "",
            "| Scope Tier | Trials | Est. Cluster Hours (incl. overhead) | Est. Compute Cost (USD) | Uncertainty Range | Watchdog TTL (h) |",
            "|---|---:|---:|---:|---|---:|",
        ]
        for k, v in costs["tiers"].items():
            md.append(
                f"| `{k}` | {v['trial_count']} | {v.get('total_cluster_hours_with_overhead', 0.0)} | "
                f"${v['estimated_compute_usd']:.2f} | ${v['uncertainty_range_usd'][0]:.2f}–${v['uncertainty_range_usd'][1]:.2f} | "
                f"{v.get('recommended_watchdog_ttl_hours', 0.0)} |"
            )
        (args.out_dir / "cost_estimate.md").write_text("\n".join(md) + "\n", encoding="utf-8")

        dry_sh = args.out_dir / "dry_run_commands.sh"
        dry_sh.write_text(build_dry_run_script(args.run_id, trials), encoding="utf-8")
        dry_sh.chmod(0o755)

        print(json.dumps({"ok": True, "trials": len(trials), "csv": str(csv_path)}, indent=2))
        return 0

    if args.cmd in ("pilot", "run"):
        plan_file = args.out_dir / "plan.json"
        if not plan_file.exists():
            print("ERROR: Run `plan` first to lock experiment matrix.", file=sys.stderr)
            return 2
        plan = json.loads(plan_file.read_text(encoding="utf-8"))
        if plan.get("run_id") != args.run_id:
            print(f"ERROR: Locked plan run_id={plan.get('run_id')} != {args.run_id}", file=sys.stderr)
            return 2
        if args.dry_run:
            print(json.dumps({"ok": True, "mode": args.cmd, "dry_run": True, "trials": plan["total_trials"]}))
            return 0
        if not args.confirm_cloud or args.budget_usd <= 0 or args.max_hours <= 0:
            print(
                "BLOCKED: Cloud provisioning requires explicit --confirm-cloud, --budget-usd > 0, and --max-hours > 0.",
                file=sys.stderr,
            )
            return 3
        max_est = args.max_hours * LINODE_4NODE_HOURLY_USD
        if max_est > args.budget_usd:
            print(
                f"BLOCKED: max_hours ({args.max_hours}h -> ${max_est:.2f}) exceeds budget_usd (${args.budget_usd:.2f}).",
                file=sys.stderr,
            )
            return 3
        print("Cloud preflight passed; no cloud cluster driver attached in offline runner.", file=sys.stderr)
        return 4

    if args.cmd == "resume":
        plan_file = args.out_dir / "plan.json"
        plan = json.loads(plan_file.read_text(encoding="utf-8"))
        pending = [t["trial_id"] for t in plan["trials"] if t.get("status") not in ("verified_pass", "completed_offline")]
        failed = [t["trial_id"] for t in plan["trials"] if t.get("status") == "failed"]
        print(json.dumps({"run_id": args.run_id, "pending": len(pending), "preserved_failed_logs": failed}))
        return 0

    if args.cmd == "summarize":
        plan_file = args.out_dir / "plan.json"
        plan = json.loads(plan_file.read_text(encoding="utf-8"))
        res = summarize_results(plan["trials"])
        print(json.dumps(res, indent=2))
        return 0

    if args.cmd == "verify":
        print(json.dumps({"run_id": args.run_id, "status": "ready", "verifier": "scripts/verification_checks.py"}))
        return 0

    if args.cmd == "cleanup":
        removed = cleanup_scratch(args.scratch_root, args.run_id, dry_run=not args.execute)
        print(json.dumps({"run_id": args.run_id, "dry_run": not args.execute, "paths": removed}))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
