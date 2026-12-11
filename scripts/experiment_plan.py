#!/usr/bin/env python3
"""Dry-run C0-C6 cloud experiment planner & conservative credit quota estimator (no AWS calls)."""
from __future__ import annotations

import argparse
import json
import math
import sys
from typing import Any

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.cost_ledger import ARM_MEM_USD, ARM_VCPU_USD  # noqa: E402

# Section 10 proportional budget guidance inside the 80% planned ceiling
QUOTA_SHARES: dict[str, float] = {
    "smoke_network": 0.10,
    "batch_scaling": 0.20,
    "stream_recovery": 0.25,
    "olap_demo": 0.10,
    "infra_support": 0.15,
}
RESERVE_SHARE = 0.20
PLANNED_MAX_SHARE = 0.80


def _worker_hourly_usd(executors: int) -> float:
    workers = executors + 1  # driver + executors, fixed 4 vCPU / 16 GiB shape
    return (workers * 4) * ARM_VCPU_USD + (workers * 16) * ARM_MEM_USD


def _stage_cap_usd(executors: int, max_minutes: int) -> float:
    return round(_worker_hourly_usd(executors) * (max_minutes / 60.0), 4)


def build_experiment_plan(
    *,
    budget_usd: float,
    bucket: str,
    start_date: str,
    end_date: str,
    ec2_hourly_usd: float = 0.048,
    ec2_hours: float = 2.0,
) -> dict[str, Any]:
    """Build a bounded C0-C6 cloud plan enforcing 20% reserve and 80% planned cap."""
    if not math.isfinite(budget_usd) or budget_usd <= 0:
        raise ValueError("--budget-usd must be a positive finite number (never auto-assumed)")
    if not bucket:
        raise ValueError("--bucket is required")

    planned_ceiling = round(budget_usd * PLANNED_MAX_SHARE, 4)
    reserve_usd = round(budget_usd * RESERVE_SHARE, 4)

    stages = [
        {
            "stage": "C0_preflight",
            "category": "smoke_network",
            "executors": 0,
            "max_minutes": 0,
            "estimated_upper_usd": 0.0,
            "notes": "Read-only IAM/VPC/broker/artifact checks; no EMR compute.",
        },
        {
            "stage": "C1_batch_smoke",
            "category": "smoke_network",
            "executors": 2,
            "max_minutes": 15,
            "estimated_upper_usd": _stage_cap_usd(2, 15),
            "notes": f"1 day Silver+Gold smoke on s3://{bucket}, 2 executors + driver (4vCPU/16GiB).",
        },
        {
            "stage": "C2_stream_smoke",
            "category": "stream_recovery",
            "executors": 2,
            "max_minutes": 15,
            "estimated_upper_usd": _stage_cap_usd(2, 15),
            "notes": "Bounded 1h Kafka->EMR->Iceberg->ClickHouse->UI smoke, 15m deadline.",
        },
        {
            "stage": "C3_batch_scaling_1_2_4",
            "category": "batch_scaling",
            "executors": [1, 2, 4],
            "max_minutes": [20, 15, 12],
            "estimated_upper_usd": round(
                _stage_cap_usd(1, 20) + _stage_cap_usd(2, 15) + _stage_cap_usd(4, 12), 4
            ),
            "notes": f"Fixed 4vCPU/16GiB shape across 1/2/4 executors on window {start_date}..{end_date}.",
        },
        {
            "stage": "C4_stream_rate_and_recovery",
            "category": "stream_recovery",
            "executors": 2,
            "max_minutes": 30,
            "rate_ramp_rps": [100, 200, 400],
            "estimated_upper_usd": _stage_cap_usd(2, 30),
            "notes": "Single reused session: 100 rec/s baseline, double after >=5 stable triggers, kill/restart.",
        },
        {
            "stage": "C5_olap_and_layout",
            "category": "olap_demo",
            "executors": 2,
            "max_minutes": 12,
            "estimated_upper_usd": _stage_cap_usd(2, 12),
            "notes": "Small-window day_lang vs day_only + ClickHouse detail vs preagg benchmark.",
        },
        {
            "stage": "C6_demo_and_support_ec2",
            "category": "infra_support",
            "executors": 0,
            "max_minutes": int(ec2_hours * 60),
            "estimated_upper_usd": round(ec2_hourly_usd * ec2_hours, 4),
            "notes": "Support EC2/EBS/logs/S3 requests + final cleanup verification.",
        },
    ]

    by_cat: dict[str, float] = {k: 0.0 for k in QUOTA_SHARES}
    for st in stages:
        by_cat[st["category"]] = round(by_cat[st["category"]] + float(st["estimated_upper_usd"]), 4)

    total_planned = round(sum(by_cat.values()), 4)
    category_limits = {k: round(budget_usd * share, 4) for k, share in QUOTA_SHARES.items()}
    over_categories = [
        k for k, spent in by_cat.items() if spent > category_limits[k] + 1e-6
    ]
    within_planned_ceiling = total_planned <= planned_ceiling + 1e-6
    within_category_quotas = len(over_categories) == 0

    return {
        "dry_run": True,
        "creates_resources": False,
        "bucket": bucket,
        "window": {"start_date": start_date, "end_date": end_date},
        "budget_usd": round(budget_usd, 4),
        "reserve_usd_20pct": reserve_usd,
        "planned_ceiling_usd_80pct": planned_ceiling,
        "estimated_total_upper_usd": total_planned,
        "category_estimates_usd": by_cat,
        "category_limits_usd": category_limits,
        "over_quota_categories": over_categories,
        "within_planned_ceiling": within_planned_ceiling,
        "within_category_quotas": within_category_quotas,
        "approved_to_run": within_planned_ceiling and within_category_quotas,
        "stages": stages,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--budget-usd", type=float, required=True, help="Explicit user-approved cloud budget (USD)")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--ec2-hourly-usd", type=float, default=0.048)
    parser.add_argument("--ec2-hours", type=float, default=2.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    plan = build_experiment_plan(
        budget_usd=args.budget_usd,
        bucket=args.bucket,
        start_date=args.start_date,
        end_date=args.end_date,
        ec2_hourly_usd=args.ec2_hourly_usd,
        ec2_hours=args.ec2_hours,
    )
    print(json.dumps(plan, indent=2, sort_keys=True))
    return 0 if plan["approved_to_run"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
