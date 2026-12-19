#!/usr/bin/env python3
"""Aggregate verified cloud trial JSONs into reproducible summary tables and markdown.

Separates pilots from main replicates, excludes OOM/timeout/failed trials from completion
medians, computes S8 block-order sensitivity (block 1 = 1->4->2 interleaved vs b2/b3),
reports T2/T4 (and T1/T4 only where complete pairs exist), and preserves negative results.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import statistics
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RUN_ID = "verify-2026-cloud"
DEFAULT_PLAN = ROOT / "results/verification-offline/plan.json"


def _stats(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0, "values": [], "median": None, "min": None, "max": None}
    sv = sorted(float(v) for v in vals)
    return {
        "n": len(sv),
        "values": [round(v, 3) for v in vals],
        "median": round(statistics.median(sv), 3),
        "min": round(min(sv), 3),
        "max": round(max(sv), 3),
    }


def _agg_event_metrics(rec: dict[str, Any]) -> dict[str, Any]:
    ev_logs = rec.get("spark_event_logs") or []
    if not ev_logs:
        return {}
    first = ev_logs[0]
    return {
        "executors": first.get("executor_count"),
        "hosts": first.get("distinct_host_count"),
        "tasks": first.get("total_tasks"),
        "failed_tasks": first.get("failed_tasks"),
        "input_bytes": first.get("input_bytes"),
        "output_bytes": first.get("output_bytes"),
        "shuffle_read_bytes": first.get("shuffle_read_bytes"),
        "shuffle_write_bytes": first.get("shuffle_write_bytes"),
        "disk_spill_bytes": first.get("disk_spill_bytes"),
        "memory_spill_bytes": first.get("memory_spill_bytes"),
        "max_straggler_ratio": first.get("max_straggler_ratio"),
    }


def aggregate_run(results_dir: Path, plan_path: Path = DEFAULT_PLAN) -> dict[str, Any]:
    trials_dir = results_dir / "trials"
    plan_doc = json.loads(plan_path.read_text(encoding="utf-8")) if plan_path.exists() else {"trials": []}
    planned_by_group: dict[str, int] = {}
    for t in plan_doc.get("trials", []):
        g = t.get("experiment_group", "OTHER")
        if g == "F" and t.get("scope_tier") != "batch_minimal":
            continue
        planned_by_group[g] = planned_by_group.get(g, 0) + 1

    records: dict[str, dict[str, Any]] = {}
    if trials_dir.exists():
        for p in sorted(trials_dir.glob("*.json")):
            records[p.stem] = json.loads(p.read_text(encoding="utf-8"))

    counts_by_group: dict[str, dict[str, int]] = {}
    for tid, rec in records.items():
        grp = rec.get("experiment_group") or ("PILOT" if tid.startswith("pilot_") else "OTHER")
        c = counts_by_group.setdefault(
            grp,
            {
                "planned": planned_by_group.get(grp, 0),
                "attempted": 0,
                "verified_pass": 0,
                "skipped_oom_bound": 0,
                "failed_oom": 0,
                "failed_other": 0,
            },
        )
        st = rec.get("status", "")
        if st == "skipped_after_w1_oom_bound":
            c["skipped_oom_bound"] += 1
        elif st == "verified_pass":
            c["attempted"] += 1
            c["verified_pass"] += 1
        elif st in ("failed_oom_feasibility", "failed_feasibility_bound"):
            c["attempted"] += 1
            c["failed_oom"] += 1
        else:
            c["attempted"] += 1
            c["failed_other"] += 1

    def _batch_group_summary(grp: str, *, workers_filter: tuple[int, ...] = (1, 2, 4), exclude_block1: bool = False) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for w in workers_filter:
            matching = [
                r for r in records.values()
                if r.get("experiment_group") == grp
                and int(r.get("workers", 0)) == w
                and (not exclude_block1 or int(r.get("block_id", 0)) != 1)
            ]
            valid = [
                r for r in sorted(matching, key=lambda x: int(x.get("block_id", 0)))
                if r.get("status") == "verified_pass" and r.get("elapsed_seconds") is not None
            ]
            el_vals = [float(r["elapsed_seconds"]) for r in valid]
            par_vals = [float(r["parity_elapsed_seconds"]) for r in valid if r.get("parity_elapsed_seconds") is not None]
            out[f"w{w}"] = {
                "runtime_s": _stats(el_vals),
                "parity_s": _stats(par_vals),
                "trial_ids": [r["trial_id"] for r in valid],
                "failed_ids": [r["trial_id"] for r in matching if r.get("status") != "verified_pass"],
                "event_metrics": [_agg_event_metrics(r) | {"trial_id": r["trial_id"]} for r in matching],
            }
        # Compute T1/T4 and T2/T4 only if medians exist for both sides
        m1 = out.get("w1", {}).get("runtime_s", {}).get("median")
        m2 = out.get("w2", {}).get("runtime_s", {}).get("median")
        m4 = out.get("w4", {}).get("runtime_s", {}).get("median")
        out["speedup_T2_T4"] = round(m2 / m4, 3) if (m2 and m4) else None
        out["speedup_T1_T4"] = round(m1 / m4, 3) if (m1 and m4) else None
        return out

    s8_all = _batch_group_summary("S8")
    s8_b23 = _batch_group_summary("S8", exclude_block1=True)
    s_all = _batch_group_summary("S")
    g_all = _batch_group_summary("G")

    # V (24h vs 72h at 4w)
    v_24 = [r for r in sorted(records.values(), key=lambda x: str(x["trial_id"])) if r.get("experiment_group") == "V" and "24h" in str(r["trial_id"]) and r.get("status") == "verified_pass"]
    v_72 = [r for r in sorted(records.values(), key=lambda x: str(x["trial_id"])) if r.get("experiment_group") == "V" and "72h" in str(r["trial_id"]) and r.get("status") == "verified_pass"]

    # F (4w stage breakdown)
    f_recs = [r for r in sorted(records.values(), key=lambda x: str(x["trial_id"])) if r.get("experiment_group") == "F" and r.get("status") == "verified_pass"]
    f_summary = {
        "trial_ids": [r["trial_id"] for r in f_recs],
        "silver_s": _stats([float((r.get("stage_breakdown_seconds") or {}).get("silver_16_20")) for r in f_recs if (r.get("stage_breakdown_seconds") or {}).get("silver_16_20") is not None]),
        "gold_s": _stats([float((r.get("stage_breakdown_seconds") or {}).get("gold_16_20")) for r in f_recs if (r.get("stage_breakdown_seconds") or {}).get("gold_16_20") is not None]),
        "clickhouse_load_s": _stats([float((r.get("stage_breakdown_seconds") or {}).get("load_clickhouse")) for r in f_recs if (r.get("stage_breakdown_seconds") or {}).get("load_clickhouse") is not None]),
        "wall_compute_sum_s": _stats([float(r["elapsed_seconds"]) for r in f_recs if r.get("elapsed_seconds") is not None]),
        "measurement_label": sorted({str(r.get("measurement_scope") or r.get("measurement_label") or "") for r in f_recs}),
    }

    # Pilots kept strictly separate
    pilots = [
        {
            "trial_id": r["trial_id"],
            "workers": r.get("workers"),
            "status": r.get("status"),
            "elapsed_seconds": r.get("elapsed_seconds"),
            "placement": r.get("placement"),
        }
        for r in sorted(records.values(), key=lambda x: str(x["trial_id"]))
        if r["trial_id"].startswith("pilot_")
    ]

    # E02
    e02_rec = records.get("E02_ABBA_5pairs") or records.get("E02_READ_ABBA")
    e02_detail: dict[str, Any] = {}
    if e02_rec and e02_rec.get("result_file"):
        rf = Path(e02_rec["result_file"])
        if not rf.exists():
            rf = results_dir / "e02_abba_results.json"
        if rf.exists():
            e02_detail = json.loads(rf.read_text(encoding="utf-8"))
    elif (results_dir / "e02_abba_results.json").exists():
        e02_detail = json.loads((results_dir / "e02_abba_results.json").read_text(encoding="utf-8"))

    # E01_Q
    e01_rec = records.get("E01_Q_SERVING") or (
        json.loads((results_dir / "e01_serving_full.json").read_text(encoding="utf-8"))
        if (results_dir / "e01_serving_full.json").exists()
        else None
    )
    e01_cell_stats: list[dict[str, Any]] = []
    if e01_rec:
        for c in e01_rec.get("concurrency_q_suite") or []:
            req = int(c.get("requests") or 0)
            errs = int(c.get("errors") or 0)
            samps = sorted(float(v) for v in (c.get("samples_ms") or []))
            succ = len(samps)
            hits = int(c.get("query_cache_hits") or 0)
            e01_cell_stats.append({
                "language": c.get("language"),
                "query": c.get("query"),
                "clients": c.get("clients"),
                "query_cache": bool(c.get("query_cache")),
                "requests": req,
                "success_count": succ,
                "error_count": errs,
                "success_rate_pct": round(100.0 * succ / max(req, 1), 2),
                "error_rate_pct": round(100.0 * errs / max(req, 1), 2),
                "cache_hit_rate_pct": round(100.0 * hits / max(succ, 1), 2) if c.get("query_cache") else 0.0,
                "p50_ms": c.get("p50_ms"),
                "p95_ms": c.get("p95_ms"),
                "min_ms": round(min(samps), 3) if samps else None,
                "max_ms": round(max(samps), 3) if samps else None,
            })

    # P08
    p08_recs = [
        records[k] for k in sorted(records) if k.startswith("P08_2h_b")
    ]
    p08_cal = (
        json.loads((results_dir / "p08_calibration.json").read_text(encoding="utf-8"))
        if (results_dir / "p08_calibration.json").exists()
        else {}
    )

    recovery_retests = []
    for path in sorted(results_dir.glob("p08_b*_checkpoint_recovery_retest.json")):
        retest = json.loads(path.read_text(encoding="utf-8"))
        recovery_retests.append({key: retest.get(key) for key in (
            "trial_id", "retest_needed", "passed", "replayed_producer",
            "checkpoint_parity_rc", "all_hours_exact_parity", "manifests_valid_and_distinct",
        )})
    atomic_path = results_dir / "clickhouse_atomic_fault_retest.json"
    atomic_retest = json.loads(atomic_path.read_text(encoding="utf-8")) if atomic_path.exists() else None

    # E04
    e04_recs = [records[k] for k in sorted(records) if k.startswith("E04_cont_")]

    # E05
    e05_recs = [records[k] for k in sorted(records) if k.startswith("E05_")]

    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": results_dir.name,
        "trial_counts_by_group": counts_by_group,
        "pilots": pilots,
        "S8": s8_all,
        "S8_sensitivity_excl_block1": s8_b23,
        "S": s_all,
        "V": {
            "24h_w4": _stats([float(r["elapsed_seconds"]) for r in v_24 if r.get("elapsed_seconds") is not None]),
            "72h_w4": _stats([float(r["elapsed_seconds"]) for r in v_72 if r.get("elapsed_seconds") is not None]),
        },
        "G": g_all,
        "F": f_summary,
        "E02_READ_ABBA": {"trial": e02_rec, "detail": e02_detail},
        "E01_Q_SERVING": e01_rec,
        "E01_Q_OVERLOAD_STATS": e01_cell_stats,
        "P08": {"calibration": p08_cal, "trials": p08_recs, "recovery_retests": recovery_retests},
        "atomic_retest": atomic_retest,
        "E04_CONT": e04_recs,
        "E05": e05_recs,
    }
    return summary


def to_markdown(summary: dict[str, Any]) -> str:
    lines = [
        f"# Cloud Verification Summary ({summary['run_id']})",
        f"- Generated UTC: {summary['generated_at_utc']}",
        "",
        "## Trial Accounting by Group",
        "| Group | Planned | Attempted | Verified Pass | Skipped (w=1 OOM bound) | Failed OOM | Failed Other |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for grp, c in sorted(summary["trial_counts_by_group"].items()):
        lines.append(
            f"| {grp} | {c['planned']} | {c['attempted']} | {c['verified_pass']} | {c['skipped_oom_bound']} | {c['failed_oom']} | {c['failed_other']} |"
        )

    lines.extend(["", "## Batch Scaling Summary (Non-OOM Completed Medians)"])
    for name, key in [("S8 (All blocks)", "S8"), ("S8 (Blocks 2-3 sensitivity)", "S8_sensitivity_excl_block1"), ("S (192h)", "S"), ("G (Gold 5d)", "G")]:
        d = summary[key]
        lines.append(f"### {name}")
        for w in ("w1", "w2", "w4"):
            st = d[w]["runtime_s"]
            med = f"{st['median']}s" if st["median"] is not None else "None"
            mn = f"{st['min']}s" if st["min"] is not None else "None"
            mx = f"{st['max']}s" if st["max"] is not None else "None"
            lines.append(f"- `{w}`: n={st['n']}, values={st['values']}, median={med} (min={mn}, max={mx}), failed={d[w]['failed_ids']}")
        lines.append(f"- `T2/T4` speedup = {d['speedup_T2_T4']} | `T1/T4` speedup = {d['speedup_T1_T4']}")

    lines.extend([
        "",
        "### Pilots (Excluded from Replicate Medians)",
    ])
    for p in summary["pilots"]:
        lines.append(f"- `{p['trial_id']}` (w={p['workers']}): status={p['status']}, elapsed={p['elapsed_seconds']}s")

    lines.extend([
        "",
        "### V (24h vs 72h, 4 workers)",
        f"- 24h: {summary['V']['24h_w4']}",
        f"- 72h: {summary['V']['72h_w4']}",
        "",
        "### F (End-to-End 4 workers, separate stages)",
        f"- Labels: {summary['F']['measurement_label']}",
        f"- Silver: {summary['F']['silver_s']}",
        f"- Gold: {summary['F']['gold_s']}",
        f"- ClickHouse Load: {summary['F']['clickhouse_load_s']}",
        f"- Wall Compute Sum: {summary['F']['wall_compute_sum_s']}",
    ])

    e02 = summary.get("E02_READ_ABBA") or {}
    if e02.get("trial"):
        tr = e02["trial"]
        lines.extend(["", f"## E02 AB/BA Read Layout ({tr.get('status')})", f"- elapsed={tr.get('elapsed_seconds')}s, snapshots_immutable={tr.get('snapshots_immutable')}, all_parity_ok={tr.get('all_parity_ok')}"])
        abba = (e02.get("detail") or {}).get("abba_suite") or {}
        if abba:
            lines.append(f"- abba summary keys: {sorted(abba.keys())}")

    e01 = summary.get("E01_Q_SERVING")
    if e01:
        lines.extend(["", f"## E01 + Q-Suite Baseline ({e01.get('status')})", f"- generation_30d={e01.get('generation_30d')}, load_30d_seconds={e01.get('load_30d_seconds')}, checks={e01.get('checks')}"])
        for cell in e01.get("same_engine_cells") or []:
            lines.append(f"  - same_engine: {cell}")
        q_cells = e01.get("concurrency_q_suite") or []
        if q_cells:
            lines.extend([
                "",
                "| Lang | Query | Clients | Cache | Requests | Success | Errors | Success% | Error% | CacheHit% | p50(succ) ms | p95(succ) ms |",
                "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            ])
            for c in q_cells:
                req = int(c.get("requests") or 0)
                errs = int(c.get("errors") or 0)
                succ_list = c.get("samples_ms") or []
                succ = len(succ_list)
                hits = int(c.get("query_cache_hits") or 0)
                s_pct = round(100.0 * succ / max(req, 1), 2)
                e_pct = round(100.0 * errs / max(req, 1), 2)
                h_pct = round(100.0 * hits / max(succ, 1), 2) if c.get("query_cache") else 0.0
                lines.append(
                    f"| {c.get('language')} | {c.get('query')} | {c.get('clients')} | {int(bool(c.get('query_cache')))} | {req} | {succ} | {errs} | {s_pct} | {e_pct} | {h_pct} | {c.get('p50_ms')} | {c.get('p95_ms')} |"
                )

    p08 = (summary.get("P08") or {}).get("trials") or []
    if p08:
        lines.extend(["", "## P08 2h Parity & Replay Manifests"])
        for pr in p08:
            lines.append(f"- `{pr['trial_id']}` ({pr.get('mode')}): status={pr.get('status')}, manifests_valid_and_distinct={pr.get('manifests_valid_and_distinct')}, ckpt_rc={pr.get('checkpoint_parity_rc')}")

    for test in (summary.get("P08") or {}).get("recovery_retests", []):
        if test["retest_needed"]:
            lines.append(
                f"- Recovery `{test['trial_id']}` passed={test['passed']}, "
                f"producer_replayed={test['replayed_producer']}, checkpoint_rc={test['checkpoint_parity_rc']}, "
                f"exact_parity={test['all_hours_exact_parity']}, manifests_ok={test['manifests_valid_and_distinct']}"
            )
    atomic = summary.get("atomic_retest")
    if atomic is not None:
        lines.extend(["", "## Atomic publication retest",
                      f"- passed={atomic.get('passed')}, injected={atomic.get('failed_pre_commit')}, "
                      f"previous_generation_preserved={atomic.get('mid_active_preserved')}"])

    e04 = summary.get("E04_CONT") or []
    if e04:
        lines.extend(["", "## E04 Continuous Stability"])
        for er in e04:
            lines.append(f"- `{er['trial_id']}` (rps={er.get('target_rps')}, b={er.get('block_id')}): status={er.get('status')}, ack={er.get('effective_ack_rps')}, slope={er.get('lag_slope_ev_per_s')}, batches={er.get('measure_nonempty_batches')}")

    e05 = summary.get("E05") or []
    if e05:
        lines.extend(["", "## E05 Fault Recovery"])
        for fr in e05:
            lines.append(f"- `{fr['trial_id']}` ({fr.get('fault_kind')}, b={fr.get('block_id')}): status={fr.get('status')}, target_rps={fr.get('stable_rps')}, rate_class={fr.get('rate_classification')}, trace_to_final_commit_s={fr.get('trace_to_final_commit_s')}, fault_to_final_commit_s={fr.get('recovery_to_commit_s')}, censored={fr.get('censored')}")

    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-id", default=DEFAULT_RUN_ID)
    ap.add_argument("--plan", default=str(DEFAULT_PLAN))
    args = ap.parse_args()

    res_dir = ROOT / "results" / args.run_id
    summary = aggregate_run(res_dir, Path(args.plan))
    out_json = res_dir / "summary_tables.json"
    out_md = res_dir / "summary_tables.md"
    out_json.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    out_md.write_text(to_markdown(summary), encoding="utf-8")
    print(f"Wrote {out_json} and {out_md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
