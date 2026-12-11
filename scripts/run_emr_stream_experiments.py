#!/usr/bin/env python3
"""EMR Serverless E04 (streaming rate sweep) & E05 (fault injection/recovery) experiment harness."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
import sys
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(round((pct / 100.0) * (len(ordered) - 1)))
    idx = max(0, min(idx, len(ordered) - 1))
    return float(ordered[idx])


def evaluate_rate_stage(
    stage_name: str,
    target_rps: float,
    speedup_factor: float,
    trigger_seconds: int,
    samples: list[dict[str, Any]],
) -> dict[str, Any]:
    """Summarize E04 micro-batch rate, Kafka consumer lag, and end-to-end replay latency.

    Each sample dict supports:
      - input_rps, processed_rps, duration_ms, kafka_lag_records
      - e2e_latency_ms (or replay_ingest_ts + output_available_ts ISO/epoch floats)
    """
    if trigger_seconds < 1:
        raise ValueError("trigger_seconds must be >= 1")
    trig_ms = float(trigger_seconds) * 1000.0
    input_rps_vals = [float(s.get("input_rps", 0.0)) for s in samples]
    proc_rps_vals = [float(s.get("processed_rps", 0.0)) for s in samples]
    dur_vals = [float(s.get("duration_ms", 0.0)) for s in samples]
    lag_vals = [int(s.get("kafka_lag_records", 0)) for s in samples]

    e2e_vals: list[float] = []
    for s in samples:
        if "e2e_latency_ms" in s and s["e2e_latency_ms"] is not None:
            e2e_vals.append(float(s["e2e_latency_ms"]))
        elif "replay_ingest_ts" in s and "output_available_ts" in s:
            e2e_vals.append(
                max(0.0, (float(s["output_available_ts"]) - float(s["replay_ingest_ts"])) * 1000.0)
            )

    falling_behind = sum(1 for d in dur_vals if d > trig_ms)
    lag_diverging = (
        len(lag_vals) >= 3 and lag_vals[-1] > lag_vals[0] and lag_vals[-1] > int(max(target_rps, 1.0) * trigger_seconds)
    )
    sustainable = bool(samples) and falling_behind == 0 and not lag_diverging

    return {
        "stage": stage_name,
        "target_rps": float(target_rps),
        "speedup_factor": float(speedup_factor),
        "trigger_seconds": int(trigger_seconds),
        "batches": len(samples),
        "median_input_rps": round(statistics.median(input_rps_vals), 3) if input_rps_vals else 0.0,
        "median_processed_rps": round(statistics.median(proc_rps_vals), 3) if proc_rps_vals else 0.0,
        "max_duration_ms": round(max(dur_vals), 2) if dur_vals else 0.0,
        "max_kafka_lag_records": max(lag_vals) if lag_vals else 0,
        "median_e2e_latency_ms": round(statistics.median(e2e_vals), 2) if e2e_vals else 0.0,
        "p95_e2e_latency_ms": round(_percentile(e2e_vals, 95.0), 2) if e2e_vals else 0.0,
        "falling_behind_batches": falling_behind,
        "lag_diverging": lag_diverging,
        "sustainable": sustainable,
    }


def compute_recovery_metrics(
    fault_ts: datetime | float,
    restart_ts: datetime | float,
    caught_up_ts: datetime | float,
    reconciliation: dict[str, Any],
) -> dict[str, Any]:
    """Compute E05 recovery duration, catch-up duration, and reconciliation pass/fail."""
    def _to_epoch(v: datetime | float) -> float:
        if isinstance(v, datetime):
            dt = v if v.tzinfo is not None else v.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        return float(v)

    t_fault = _to_epoch(fault_ts)
    t_restart = _to_epoch(restart_ts)
    t_caught_up = _to_epoch(caught_up_ts)
    recovery_sec = max(0.0, t_caught_up - t_fault)
    catchup_sec = max(0.0, t_caught_up - t_restart)

    missing_windows = int(reconciliation.get("missing_windows", 0))
    duplicate_keys = int(reconciliation.get("duplicate_keys", 0))
    checksum_match = bool(reconciliation.get("checksum_match", missing_windows == 0 and duplicate_keys == 0))
    passed = missing_windows == 0 and duplicate_keys == 0 and checksum_match

    return {
        "fault_ts": t_fault,
        "restart_ts": t_restart,
        "caught_up_ts": t_caught_up,
        "recovery_seconds": round(recovery_sec, 3),
        "catchup_seconds": round(catchup_sec, 3),
        "missing_windows": missing_windows,
        "duplicate_keys": duplicate_keys,
        "checksum_match": checksum_match,
        "passed": passed,
    }


def build_stream_experiment_plan(
    *,
    rates: list[float],
    speedup_factors: list[float],
    deadline_minutes: int,
    executors: int,
    fault_events: int,
    trigger_seconds: int = 10,
) -> dict[str, Any]:
    """Construct the structured C4 (E04 rate sweep + E05 fault recovery) cloud experiment plan."""
    if len(speedup_factors) < len(rates):
        padded_factors = list(speedup_factors) + [1.0] * (len(rates) - len(speedup_factors))
    else:
        padded_factors = list(speedup_factors[: len(rates)])

    e04_stages = [
        {
            "stage": f"e04_r{i + 1}_{int(rps)}rps",
            "target_rps": float(rps),
            "speedup_factor": float(factor),
            "min_stable_triggers": 5,
            "trigger_seconds": int(trigger_seconds),
        }
        for i, (rps, factor) in enumerate(zip(rates, padded_factors))
    ]
    return {
        "dry_run": True,
        "creates_resources": False,
        "executors": int(executors),
        "deadline_minutes": int(deadline_minutes),
        "reuse_single_emr_session": True,
        "e04_rate_sweep": e04_stages,
        "e05_fault_recovery": {
            "unprocessed_events_before_kill": int(fault_events),
            "fault_mode": "cancel_and_restart_same_checkpoint",
            "requires_new_records_not_in_sink": True,
            "verification_job": "processing/spark/jobs/verify_streaming_recovery.py",
        },
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rates", default="100,200,400", help="Comma-separated replay rates (events/s)")
    parser.add_argument("--speedup-factors", default="1,2,4", help="Comma-separated replay speedup multipliers")
    parser.add_argument("--executors", type=int, default=2, help="EMR Serverless executor count")
    parser.add_argument("--deadline-minutes", type=int, default=30, help="Hard session deadline (minutes)")
    parser.add_argument("--trigger-seconds", type=int, default=10, help="Micro-batch trigger interval (seconds)")
    parser.add_argument("--fault-events", type=int, default=50000, help="Unprocessed events replayed for E05 kill/restart")
    parser.add_argument("--out-dir", default="", help="Optional output directory for plan/summary JSON")
    parser.add_argument("--dry-run", action="store_true", help="Print plan without touching AWS or Kafka")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    rates = [float(x.strip()) for x in args.rates.split(",") if x.strip()]
    factors = [float(x.strip()) for x in args.speedup_factors.split(",") if x.strip()]
    plan = build_stream_experiment_plan(
        rates=rates,
        speedup_factors=factors,
        deadline_minutes=args.deadline_minutes,
        executors=args.executors,
        fault_events=args.fault_events,
        trigger_seconds=args.trigger_seconds,
    )
    if args.out_dir:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "stream_experiment_plan.json").write_text(
            json.dumps(plan, indent=2) + "\n", encoding="utf-8"
        )
    print(json.dumps(plan, indent=2))
    if not args.dry_run:
        sys.stderr.write(
            "Live E04/E05 orchestration requires active Kafka EC2 + approved EMR budget; "
            "run with --dry-run offline or orchestrate via make stream-emr-start/stop.\n"
        )
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
