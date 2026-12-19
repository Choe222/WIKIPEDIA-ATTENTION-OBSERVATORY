#!/usr/bin/env python3
"""Offline Section 8A EN/VI Scale, Sensitivity, M0 vs M1 & Synthetic Spike Analysis.

Strictly read-only against S3 (uses Silver snapshot 3351016906220432964 and Gold
attention_bursts snapshot 3168080773481894369). Never mutates production tables or serving.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import zlib
from typing import Any

import duckdb
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from processing.common.s3a import create_s3_client


START_EPOCH = int(datetime(2026, 10, 25, 0, tzinfo=timezone.utc).timestamp())
NOV1_EPOCH = int(datetime(2026, 11, 1, 0, tzinfo=timezone.utc).timestamp())
NOV7_START = int(datetime(2026, 11, 7, 0, tzinfo=timezone.utc).timestamp())
NOV8_START = int(datetime(2026, 11, 8, 0, tzinfo=timezone.utc).timestamp())
NOV16_EPOCH = int(datetime(2026, 11, 16, 0, tzinfo=timezone.utc).timestamp())
DEC1_EPOCH = int(datetime(2026, 12, 1, 0, tzinfo=timezone.utc).timestamp())

EN_SAMPLE_MOD = 256  # 1/256 deterministic sample via md5(page_title) LIKE '00%' (~62.8k pages, weight=256)
VI_BUCKETS = 16
EN_BUCKETS = 4


def _en_in_sample(title: str) -> bool:
    return hashlib.md5(title.encode("utf-8")).hexdigest().startswith("00")


def make_s3(endpoint: str, region: str):
    return create_s3_client(region, endpoint=endpoint, connect_timeout=10, read_timeout=60, max_attempts=3)


def _load_queries_as_dicts(path: Path) -> dict[str, list[dict[str, Any]]]:
    raw_list = json.loads(path.read_text(encoding="utf-8"))["queries"]
    return {q["query"]: [dict(zip(q["columns"], r)) for r in q["rows"]] for q in raw_list}


def analyze_query_suites_and_csvs(cloud_final_dir: Path) -> dict[str, Any]:
    en_q = _load_queries_as_dicts(cloud_final_dir / "query_suite_en.json")
    vi_q = _load_queries_as_dicts(cloud_final_dir / "query_suite_vi.json")

    # Check Q02 and Q05 deduplication
    q02_equal = en_q["q02_weekly_traffic_pattern"] == vi_q["q02_weekly_traffic_pattern"]
    q05_equal = en_q["q05_language_normalized_comparison"] == vi_q["q05_language_normalized_comparison"]

    q03_en = en_q["q03_long_tail_concentration"][0]
    q03_vi = vi_q["q03_long_tail_concentration"][0]

    q04_en_rows = en_q["q04_attention_bursts_by_type"]
    q04_vi_rows = vi_q["q04_attention_bursts_by_type"]
    burst_en = sum(int(r["page_hour_count"]) for r in q04_en_rows)
    burst_vi = sum(int(r["page_hour_count"]) for r in q04_vi_rows)

    # Drop Nov 7 analysis on Q05 daily rows
    q05_rows = en_q["q05_language_normalized_comparison"]
    by_lang_days: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for r in q05_rows:
        by_lang_days[r["language"]].append((r["event_date"], int(r["total_views"])))

    drop_nov7 = {}
    for lang, items in by_lang_days.items():
        all_vals = [v for _, v in items]
        no7_vals = [v for d, v in items if d != "2026-11-07"]
        mean_all = sum(all_vals) / len(all_vals)
        mean_no7 = sum(no7_vals) / len(no7_vals)
        nov7_views = next(v for d, v in items if d == "2026-11-07")
        # Weekday means with & without Nov 7
        wd_all: dict[str, list[int]] = defaultdict(list)
        wd_no7: dict[str, list[int]] = defaultdict(list)
        for d, v in items:
            wd = datetime.strptime(d, "%Y-%m-%d").strftime("%A")
            wd_all[wd].append(v)
            if d != "2026-11-07":
                wd_no7[wd].append(v)
        sat_all = sum(wd_all["Saturday"]) / len(wd_all["Saturday"])
        sat_no7 = sum(wd_no7["Saturday"]) / len(wd_no7["Saturday"])
        mon_all = sum(wd_all["Monday"]) / len(wd_all["Monday"])
        drop_nov7[lang] = {
            "month_daily_mean_all": round(mean_all, 2),
            "month_daily_mean_no_nov7": round(mean_no7, 2),
            "nov7_views": nov7_views,
            "nov7_index_all": round(100.0 * nov7_views / mean_all, 2),
            "saturday_mean_all": round(sat_all, 2),
            "saturday_mean_no_nov7": round(sat_no7, 2),
            "monday_mean": round(mon_all, 2),
            "saturday_below_monday_without_nov7": sat_no7 < mon_all,
        }

    # Sensitivity CSV check at z=3.0, r=2.0
    import csv
    sens_summary = {}
    for lang in ("en", "vi"):
        with (cloud_final_dir / f"sensitivity_168h_{lang}.csv").open(encoding="utf-8") as fh:
            rows = [r for r in csv.DictReader(fh) if float(r["z_threshold"]) == 3.0 and float(r["ratio_threshold"]) == 2.0]
        by_mv = {int(r["min_views"]): r for r in rows}
        h100 = int(by_mv[100]["burst_hours"])
        h50 = int(by_mv[50]["burst_hours"])
        sens_summary[lang] = {
            "min_views_100": {"burst_hours": h100, "distinct_episodes": int(by_mv[100]["distinct_episodes"])},
            "min_views_50": {"burst_hours": h50, "distinct_episodes": int(by_mv[50]["distinct_episodes"])},
            "pct_change_hours_100_to_50": round(100.0 * (h50 - h100) / h100, 2),
        }

    return {
        "q02_identical_across_exports": q02_equal,
        "q05_identical_across_exports": q05_equal,
        "nov_2026_summary_table": {
            "en": {
                "total_views": int(q03_en["total_views"]),
                "distinct_pages": int(q03_en["total_pages"]),
                "m0_burst_page_hours": burst_en,
                "top10_share_pct": float(q03_en["top_10_share_pct"]),
                "top100_share_pct": float(q03_en["top_100_share_pct"]),
                "top1000_share_pct": float(q03_en["top_1000_share_pct"]),
                "top1pct_share_pct": float(q03_en["top_1pct_share_pct"]),
            },
            "vi": {
                "total_views": int(q03_vi["total_views"]),
                "distinct_pages": int(q03_vi["total_pages"]),
                "m0_burst_page_hours": burst_vi,
                "top10_share_pct": float(q03_vi["top_10_share_pct"]),
                "top100_share_pct": float(q03_vi["top_100_share_pct"]),
                "top1000_share_pct": float(q03_vi["top_1000_share_pct"]),
                "top1pct_share_pct": float(q03_vi["top_1pct_share_pct"]),
            },
            "ratios_en_over_vi": {
                "views": round(int(q03_en["total_views"]) / int(q03_vi["total_views"]), 2),
                "distinct_pages": round(int(q03_en["total_pages"]) / int(q03_vi["total_pages"]), 2),
                "m0_burst_page_hours": round(burst_en / burst_vi, 2),
            },
        },
        "drop_nov7_sensitivity": drop_nov7,
        "initial_peak_biased_sensitivity_z3_r2": sens_summary,
    }


def _baseline_tier(warmup_mean: float, warmup_hours: int) -> str:
    if warmup_hours == 0:
        return "0_unseen_warmup"
    if warmup_mean <= 5.0:
        return "1_(0,5]"
    if warmup_mean <= 20.0:
        return "2_(5,20]"
    if warmup_mean <= 50.0:
        return "3_(20,50]"
    if warmup_mean <= 100.0:
        return "4_(50,100]"
    if warmup_mean <= 500.0:
        return "5_(100,500]"
    return "6_gt500"


def prepare_silver_and_gold_caches(
    s3, bucket: str, silver_files: list[dict[str, Any]], gold_burst_keys: list[str], cache_dir: Path
) -> None:
    cache_dir.mkdir(parents=True, exist_ok=True)
    done_marker = cache_dir / "_COMPLETE_V1"
    if done_marker.exists():
        print("Using cached 8A Silver & Gold extracts in", cache_dir, flush=True)
        return

    # Gold bursts cache (only ~19.9 MB across 60 files)
    gold_path = cache_dir / "gold_bursts_sample.tsv"
    if not gold_path.exists():
        print("Downloading Gold attention_bursts (60 files, ~20 MB)...", flush=True)
        with gold_path.open("w", encoding="utf-8") as gfh:
            for k in sorted(gold_burst_keys):
                raw = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
                tbl = pq.read_table(
                    io.BytesIO(raw),
                    columns=[
                        "event_hour", "language", "page_title", "hourly_views",
                        "episode_id", "burst_duration_hours", "episode_count", "attention_type",
                    ],
                )
                hrs = tbl["event_hour"].to_pylist()
                langs = tbl["language"].to_pylist()
                titles = tbl["page_title"].to_pylist()
                views = tbl["hourly_views"].to_pylist()
                ep_ids = tbl["episode_id"].to_pylist()
                durs = tbl["burst_duration_hours"].to_pylist()
                ep_cnts = tbl["episode_count"].to_pylist()
                atypes = tbl["attention_type"].to_pylist()
                for h, l, t, v, eid, d, ec, at in zip(hrs, langs, titles, views, ep_ids, durs, ep_cnts, atypes):
                    if l == "en" and not _en_in_sample(t):
                        continue
                    ep = int(h.timestamp())
                    safe_t = t.replace("\t", " ").replace("\n", " ")
                    gfh.write(f"{l}\t{ep}\t{int(v)}\t{int(eid)}\t{int(d)}\t{int(ec)}\t{at}\t{safe_t}\n")

    # Separate VI and EN Silver files
    vi_files = sorted([f["key"] for f in silver_files if (f.get("partition") or {}).get("language") == "vi"])
    en_files = sorted([f["key"] for f in silver_files if (f.get("partition") or {}).get("language") == "en"])

    vi_done = cache_dir / "_VI_COMPLETE"
    if not vi_done.exists():
        print(f"Streaming {len(vi_files)} VI Silver Parquet files (100% population) into {VI_BUCKETS} buckets...", flush=True)
        vi_handles = [(cache_dir / f"vi_b{b}.tsv").open("w", encoding="utf-8") for b in range(VI_BUCKETS)]
        try:
            for idx, k in enumerate(vi_files, 1):
                raw = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
                tbl = pq.read_table(io.BytesIO(raw), columns=["event_hour", "page_title", "view_count"])
                agg: dict[tuple[str, int], int] = {}
                for h, t, v in zip(tbl["event_hour"].to_pylist(), tbl["page_title"].to_pylist(), tbl["view_count"].to_pylist()):
                    ep = int(h.timestamp())
                    agg[(t, ep)] = agg.get((t, ep), 0) + int(v)
                for (t, ep), v in agg.items():
                    b = zlib.crc32(t.encode("utf-8")) % VI_BUCKETS
                    safe_t = t.replace("\t", " ").replace("\n", " ")
                    vi_handles[b].write(f"{ep}\t{v}\t{safe_t}\n")
                if idx % 10 == 0 or idx == len(vi_files):
                    print(f"  VI files {idx}/{len(vi_files)}", flush=True)
        finally:
            for fh in vi_handles:
                fh.close()
        vi_done.write_text("ok\n", encoding="utf-8")

    en_done = cache_dir / "_EN_COMPLETE"
    if not en_done.exists():
        print(f"Streaming {len(en_files)} EN Silver Parquet files via DuckDB C++ (1/256 md5 sample -> {EN_BUCKETS} buckets)...", flush=True)

        def _fetch_and_filter_en(key: str) -> list[tuple[int, int, str]]:
            local_s3 = make_s3("https://sg-sin-1.linodeobjects.com", "sg-sin-1")
            with tempfile.NamedTemporaryFile(suffix=".parquet", delete=True) as tmp:
                local_s3.download_fileobj(bucket, key, tmp)
                tmp.flush()
                con = duckdb.connect(":memory:")
                try:
                    con.execute("SET threads=2")
                    rows = con.execute(
                        "SELECT CAST(epoch(event_hour) AS BIGINT), CAST(SUM(view_count) AS BIGINT), page_title "
                        "FROM read_parquet(?) WHERE md5(page_title) LIKE '00%' GROUP BY 1, 3",
                        [tmp.name],
                    ).fetchall()
                finally:
                    con.close()
            return [(int(ep), int(v), str(t)) for ep, v, t in rows]

        en_handles = [(cache_dir / f"en_b{b}.tsv").open("w", encoding="utf-8") for b in range(EN_BUCKETS)]
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                for idx, rows in enumerate(pool.map(_fetch_and_filter_en, en_files), 1):
                    for ep, v, t in rows:
                        b = zlib.crc32(t.encode("utf-8")) % EN_BUCKETS
                        safe_t = t.replace("\t", " ").replace("\n", " ")
                        en_handles[b].write(f"{ep}\t{v}\t{safe_t}\n")
                    if idx % 15 == 0 or idx == len(en_files):
                        print(f"  EN files {idx}/{len(en_files)}", flush=True)
        finally:
            for fh in en_handles:
                fh.close()
        en_done.write_text("ok\n", encoding="utf-8")

    done_marker.write_text("ok\n", encoding="utf-8")


def evaluate_series_m0(
    series: list[tuple[int, int]],
    *,
    min_views: int,
    lookback_sec: int = 168 * 3600,
    horizon_sec: int = 168 * 3600,
    min_baseline_hours: int = 24,
    z_threshold: float = 3.0,
    ratio_threshold: float = 2.0,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Run causal M0 on one page's sorted [(epoch, views)] series and return bursts + Nov stats."""
    bursts: list[dict[str, Any]] = []
    eligible_nov1_15 = 0
    eligible_nov16_30 = 0
    eligible_no_nov7 = 0
    total_nov1_15 = 0
    total_nov16_30 = 0
    zr_only_nov1_15 = 0
    zr_only_nov16_30 = 0
    zr_only_no_nov7 = 0

    for idx, (ep, views) in enumerate(series):
        # Compute causal baseline across Nov [NOV1_EPOCH, DEC1_EPOCH) BEFORE any candidate filter
        hist = [v for prev_ep, v in series[:idx] if ep - lookback_sec <= prev_ep <= ep - 3600]
        n_obs = len(hist)
        if n_obs > 0:
            mean = sum(hist) / n_obs
            std = math.sqrt(sum((v - mean) ** 2 for v in hist) / n_obs)
        else:
            mean = 0.0
            std = 0.0
        z = (views - mean) / max(std, 10.0)
        ratio = (views + 1.0) / (mean + 1.0)
        is_elig = n_obs >= min_baseline_hours
        passes_zr = is_elig and z >= z_threshold and ratio >= ratio_threshold

        if NOV1_EPOCH <= ep < DEC1_EPOCH:
            if ep < NOV16_EPOCH:
                total_nov1_15 += 1
                if is_elig:
                    eligible_nov1_15 += 1
                if passes_zr and 50 <= views < 100:
                    zr_only_nov1_15 += 1
            else:
                total_nov16_30 += 1
                if is_elig:
                    eligible_nov16_30 += 1
                if passes_zr and 50 <= views < 100:
                    zr_only_nov16_30 += 1
            if not (NOV7_START <= ep < NOV8_START):
                if is_elig:
                    eligible_no_nov7 += 1
                if passes_zr and 50 <= views < 100:
                    zr_only_no_nov7 += 1

        if is_elig and views >= min_views and z >= z_threshold and ratio >= ratio_threshold:
            bursts.append(
                {
                    "event_epoch": ep,
                    "hourly_views": views,
                    "z_score": z,
                    "growth_ratio": ratio,
                }
            )

    ep_starts: list[tuple[int, int]] = []
    seq = 0
    cur_start = 0
    prev_ep: int | None = None
    for b in bursts:
        ep = b["event_epoch"]
        if prev_ep is None or (ep - prev_ep) > 7200:
            seq += 1
            cur_start = ep
        ep_starts.append((ep, seq))
        ep_count = len({s for ts, s in ep_starts if ep - horizon_sec <= ts <= ep})
        dur_h = (ep - cur_start) // 3600 + 1
        cls = "recurring" if ep_count >= 2 else ("sustained" if dur_h >= 24 else "short_lived")
        b["episode_id"] = cur_start // 3600
        b["burst_duration_hours"] = dur_h
        b["episode_count"] = ep_count
        b["attention_type"] = cls
        prev_ep = ep

    counts = {
        "total_nov1_15": total_nov1_15,
        "total_nov16_30": total_nov16_30,
        "eligible_nov1_15": eligible_nov1_15,
        "eligible_nov16_30": eligible_nov16_30,
        "eligible_no_nov7": eligible_no_nov7,
        "zr_50_99_nov1_15": zr_only_nov1_15,
        "zr_50_99_nov16_30": zr_only_nov16_30,
        "zr_50_99_no_nov7": zr_only_no_nov7,
    }
    return bursts, counts


def run_bucketed_evaluation(cache_dir: Path) -> dict[str, Any]:
    # Load published Gold bursts for M0 parity gate
    gold_expected: dict[tuple[str, str, int], tuple[int, int, int, int, str]] = {}
    with (cache_dir / "gold_bursts_sample.tsv").open(encoding="utf-8") as fh:
        for line in fh:
            l, ep_s, v_s, eid_s, dur_s, ec_s, at, title = line.rstrip("\n").split("\t", 7)
            gold_expected[(l, title, int(ep_s))] = (int(v_s), int(eid_s), int(dur_s), int(ec_s), at)

    recomputed_m0_for_gold: dict[tuple[str, str, int], tuple[int, int, int, int, str]] = {}

    metrics: dict[str, dict[str, dict[str, Any]]] = {"en": {}, "vi": {}}
    synth_candidates: dict[tuple[str, str], list[tuple[str, list[tuple[int, int]]]]] = defaultdict(list)

    for lang, n_buckets, weight in (("vi", VI_BUCKETS, 1.0), ("en", EN_BUCKETS, float(EN_SAMPLE_MOD))):
        lang_agg: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
        for b in range(n_buckets):
            bpath = cache_dir / f"{lang}_b{b}.tsv"
            pages: dict[str, dict[int, int]] = defaultdict(dict)
            with bpath.open(encoding="utf-8") as fh:
                for line in fh:
                    ep_s, v_s, title = line.rstrip("\n").split("\t", 2)
                    ep = int(ep_s)
                    v = int(v_s)
                    pages[title][ep] = pages[title].get(ep, 0) + v

            for title, ep_map in pages.items():
                series = sorted(ep_map.items())
                warmup_vals = [v for ep, v in series if ep < NOV1_EPOCH]
                warmup_mean = (sum(warmup_vals) / len(warmup_vals)) if warmup_vals else 0.0
                tier = _baseline_tier(warmup_mean, len(warmup_vals))

                # Collect up to 80 pages per (lang, tier) for synthetic spike injection
                if tier in ("1_(0,5]", "2_(5,20]", "3_(20,50]", "4_(50,100]") and len(synth_candidates[(lang, tier)]) < 80:
                    nov1_15_obs = sum(1 for ep, _ in series if NOV1_EPOCH <= ep < NOV16_EPOCH)
                    if len(warmup_vals) + nov1_15_obs >= 24:
                        synth_candidates[(lang, tier)].append((title, series))

                bursts_100, cnts = evaluate_series_m0(series, min_views=100)
                bursts_50, _ = evaluate_series_m0(series, min_views=50)

                for br in bursts_100:
                    if NOV1_EPOCH <= br["event_epoch"] < DEC1_EPOCH:
                        recomputed_m0_for_gold[(lang, title, br["event_epoch"])] = (
                            br["hourly_views"], br["episode_id"], br["burst_duration_hours"],
                            br["episode_count"], br["attention_type"],
                        )

                t_acc = lang_agg[tier]
                t_acc["pages"] += weight
                for k_cnt, v_cnt in cnts.items():
                    t_acc[k_cnt] += v_cnt * weight

                for lbl, br_list in (("m0_100", bursts_100), ("m50", bursts_50)):
                    nov_b = [x for x in br_list if NOV1_EPOCH <= x["event_epoch"] < DEC1_EPOCH]
                    b_1_15 = [x for x in nov_b if x["event_epoch"] < NOV16_EPOCH]
                    b_16_30 = [x for x in nov_b if x["event_epoch"] >= NOV16_EPOCH]
                    b_no7 = [x for x in nov_b if not (NOV7_START <= x["event_epoch"] < NOV8_START)]
                    t_acc[f"{lbl}_alerts_nov1_15"] += len(b_1_15) * weight
                    t_acc[f"{lbl}_alerts_nov16_30"] += len(b_16_30) * weight
                    t_acc[f"{lbl}_alerts_no_nov7"] += len(b_no7) * weight
                    t_acc[f"{lbl}_episodes_nov"] += len({x["episode_id"] for x in nov_b}) * weight

                # Count new episodes (0 M0 burst hours) and merged episodes (>=2 distinct M0 episode_ids) at min_views=50
                nov_100_by_ep = {x["event_epoch"]: x["episode_id"] for x in bursts_100 if NOV1_EPOCH <= x["event_epoch"] < DEC1_EPOCH}
                eps_50_to_m0_ids: dict[int, set[int]] = defaultdict(set)
                eps_50_all: set[int] = set()
                for x in bursts_50:
                    if NOV1_EPOCH <= x["event_epoch"] < DEC1_EPOCH:
                        eid50 = x["episode_id"]
                        eps_50_all.add(eid50)
                        if x["event_epoch"] in nov_100_by_ep:
                            eps_50_to_m0_ids[eid50].add(nov_100_by_ep[x["event_epoch"]])
                new_eps_50 = sum(1 for eid50 in eps_50_all if len(eps_50_to_m0_ids[eid50]) == 0)
                merged_eps_50 = sum(1 for eid50 in eps_50_all if len(eps_50_to_m0_ids[eid50]) >= 2)
                t_acc["m50_new_episodes_nov"] += new_eps_50 * weight
                t_acc["m50_merged_episodes_nov"] += merged_eps_50 * weight

            pages.clear()

        metrics[lang] = {tier: dict(vals) for tier, vals in sorted(lang_agg.items())}

    # Check M0 Validation Gate vs published Gold
    gold_keys = set(gold_expected.keys())
    recomp_keys = set(recomputed_m0_for_gold.keys())
    missing_in_recomp = len(gold_keys - recomp_keys)
    extra_in_recomp = len(recomp_keys - gold_keys)
    attr_mismatches = 0
    sample_diffs = []
    for k in sorted(gold_keys & recomp_keys):
        if gold_expected[k] != recomputed_m0_for_gold[k]:
            attr_mismatches += 1
            if len(sample_diffs) < 10:
                sample_diffs.append({"key": list(k), "gold": list(gold_expected[k]), "recomputed": list(recomputed_m0_for_gold[k])})

    m0_gate = {
        "gold_overlap_rows": len(gold_keys),
        "recomputed_rows": len(recomp_keys),
        "missing_in_recomputed": missing_in_recomp,
        "extra_in_recomputed": extra_in_recomp,
        "attribute_mismatches": attr_mismatches,
        "exact_m0_match": (missing_in_recomp == 0 and extra_in_recomp == 0 and attr_mismatches == 0),
        "sample_diffs": sample_diffs,
    }

    # Synthetic spike injection experiment across matched baseline tiers
    target_ep = int(datetime(2026, 11, 18, 12, tzinfo=timezone.utc).timestamp())
    synth_results: list[dict[str, Any]] = []
    for (lang, tier), candidates in sorted(synth_candidates.items()):
        for mult in (4.0, 8.0):
            for dur in (1, 6):
                tested = 0
                det_100 = 0
                det_50 = 0
                orig_det_100 = 0
                orig_det_50 = 0
                for title, series in candidates:
                    ep_map = dict(series)
                    hist = [v for ep, v in series if target_ep - 168 * 3600 <= ep <= target_ep - 3600]
                    if len(hist) < 24:
                        continue
                    tested += 1
                    mean = sum(hist) / len(hist)
                    inj_views = max(1, int(round(mean * mult)))
                    # Baseline (original uninjected) at target_ep..target_ep+(dur-1)h
                    b100_orig, _ = evaluate_series_m0(series, min_views=100)
                    b50_orig, _ = evaluate_series_m0(series, min_views=50)
                    win = {target_ep + h * 3600 for h in range(dur)}
                    if any(x["event_epoch"] in win for x in b100_orig):
                        orig_det_100 += 1
                    if any(x["event_epoch"] in win for x in b50_orig):
                        orig_det_50 += 1

                    inj_map = dict(ep_map)
                    for h in range(dur):
                        t_h = target_ep + h * 3600
                        inj_map[t_h] = inj_map.get(t_h, 0) + inj_views
                    inj_series = sorted(inj_map.items())
                    b100_inj, _ = evaluate_series_m0(inj_series, min_views=100)
                    b50_inj, _ = evaluate_series_m0(inj_series, min_views=50)
                    if any(x["event_epoch"] in win for x in b100_inj):
                        det_100 += 1
                    if any(x["event_epoch"] in win for x in b50_inj):
                        det_50 += 1
                if tested > 0:
                    synth_results.append(
                        {
                            "language": lang,
                            "baseline_tier": tier,
                            "multiplier": mult,
                            "duration_hours": dur,
                            "tested_pages": tested,
                            "orig_detected_m100": orig_det_100,
                            "orig_detected_m50": orig_det_50,
                            "injected_detected_m100": det_100,
                            "injected_detected_m50": det_50,
                            "recall_m100_pct": round(100.0 * det_100 / tested, 1),
                            "recall_m50_pct": round(100.0 * det_50 / tested, 1),
                        }
                    )

    return {
        "m0_validation_gate_vs_gold": m0_gate,
        "by_language_and_tier": metrics,
        "synthetic_spike_injection": synth_results,
    }


def summarize_policies(eval_res: dict[str, Any]) -> dict[str, Any]:
    by_lt = eval_res["by_language_and_tier"]
    totals: dict[str, dict[str, float]] = {}
    for lang in ("en", "vi"):
        t = defaultdict(float)
        for tier_vals in by_lt[lang].values():
            for k, v in tier_vals.items():
                t[k] += v
        elig_all = t["eligible_nov1_15"] + t["eligible_nov16_30"]
        elig_no7 = t["eligible_no_nov7"]
        m0_all = t["m0_100_alerts_nov1_15"] + t["m0_100_alerts_nov16_30"]
        m50_all = t["m50_alerts_nov1_15"] + t["m50_alerts_nov16_30"]
        totals[lang] = {
            **dict(t),
            "eligible_nov_all": elig_all,
            "m0_alerts_nov_all": m0_all,
            "m50_alerts_nov_all": m50_all,
            "m0_per_10k_elig_nov1_15": round(10000.0 * t["m0_100_alerts_nov1_15"] / max(t["eligible_nov1_15"], 1.0), 4),
            "m0_per_10k_elig_nov16_30": round(10000.0 * t["m0_100_alerts_nov16_30"] / max(t["eligible_nov16_30"], 1.0), 4),
            "m50_per_10k_elig_nov1_15": round(10000.0 * t["m50_alerts_nov1_15"] / max(t["eligible_nov1_15"], 1.0), 4),
            "m50_per_10k_elig_nov16_30": round(10000.0 * t["m50_alerts_nov16_30"] / max(t["eligible_nov16_30"], 1.0), 4),
            "m0_alerts_per_day": round(m0_all / 30.0, 1),
            "m50_alerts_per_day": round(m50_all / 30.0, 1),
            "m0_per_10k_elig_no_nov7": round(10000.0 * t["m0_100_alerts_no_nov7"] / max(elig_no7, 1.0), 4),
            "m50_per_10k_elig_no_nov7": round(10000.0 * t["m50_alerts_no_nov7"] / max(elig_no7, 1.0), 4),
        }

    policies = {
        "M0_100_100": {
            "en_alerts_nov": round(totals["en"]["m0_alerts_nov_all"]),
            "vi_alerts_nov": round(totals["vi"]["m0_alerts_nov_all"]),
            "total_alerts_nov": round(totals["en"]["m0_alerts_nov_all"] + totals["vi"]["m0_alerts_nov_all"]),
        },
        "Global_50_50": {
            "en_alerts_nov": round(totals["en"]["m50_alerts_nov_all"]),
            "vi_alerts_nov": round(totals["vi"]["m50_alerts_nov_all"]),
            "total_alerts_nov": round(totals["en"]["m50_alerts_nov_all"] + totals["vi"]["m50_alerts_nov_all"]),
        },
        "M1_100_50": {
            "en_alerts_nov": round(totals["en"]["m0_alerts_nov_all"]),
            "vi_alerts_nov": round(totals["vi"]["m50_alerts_nov_all"]),
            "total_alerts_nov": round(totals["en"]["m0_alerts_nov_all"] + totals["vi"]["m50_alerts_nov_all"]),
        },
    }
    return {"language_totals": totals, "policies": policies}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=os.getenv("BUCKET", ""))
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "https://sg-sin-1.linodeobjects.com"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "sg-sin-1"))
    parser.add_argument("--cloud-final-dir", type=Path, default=Path("docs/cloud-final"))
    parser.add_argument("--silver-index", type=Path, default=Path("results/verification-offline/silver_active_files_index.json"))
    parser.add_argument("--cache-dir", type=Path, default=Path("results/cache/8a_traces"))
    parser.add_argument("--out-dir", type=Path, default=Path("results/verification-offline"))
    args = parser.parse_args()
    if not args.bucket.strip():
        parser.error("--bucket or BUCKET env var is required")

    from scripts.verify_s3_readability import audit_iceberg_table

    q_part = analyze_query_suites_and_csvs(args.cloud_final_dir)
    silver_files = json.loads(args.silver_index.read_text(encoding="utf-8"))
    s3 = make_s3(args.endpoint, args.region)
    gold_audit = audit_iceberg_table(s3, args.bucket, "iceberg-warehouse-k3s-v2/gold/attention_bursts")
    assert gold_audit["current_snapshot_id"] == "3168080773481894369", gold_audit["current_snapshot_id"]
    gold_burst_keys = [d["key"] for d in gold_audit["active_data_files"]]
    prepare_silver_and_gold_caches(s3, args.bucket, silver_files, gold_burst_keys, args.cache_dir)

    eval_res = run_bucketed_evaluation(args.cache_dir)
    pol_summary = summarize_policies(eval_res)

    full_report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "sampling_design": {
            "vi": "100% population (all 49 VI Silver Parquet files, weight=1.0)",
            "en": f"Deterministic hash sample md5(page_title) LIKE '00%' (~0.39%, weight={EN_SAMPLE_MOD}.0 across all 146 EN Silver Parquet files)",
            "periods": {"exploration": "2026-11-01..2026-11-15", "holdout": "2026-11-16..2026-11-30", "warmup_context": "2026-10-25..2026-10-31"},
        },
        "query_suites_and_csv": q_part,
        **eval_res,
        **pol_summary,
    }

    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "8a_en_vi_analysis.json").write_text(
        json.dumps(full_report, indent=2) + "\n", encoding="utf-8"
    )

    t_en = pol_summary["language_totals"]["en"]
    t_vi = pol_summary["language_totals"]["vi"]
    pols = pol_summary["policies"]
    gate = eval_res["m0_validation_gate_vs_gold"]
    md = [
        "# Section 8A Offline EN/VI Scale, Sensitivity & M0 vs M1 Analysis",
        "",
        "## 1. M0 Validation Gate vs Published `gold.attention_bursts`",
        f"- Overlap checked: **{gate['gold_overlap_rows']:,}** Gold rows vs **{gate['recomputed_rows']:,}** recomputed M0 rows -> `missing={gate['missing_in_recomputed']}`, `extra={gate['extra_in_recomputed']}`, `attr_mismatches={gate['attribute_mismatches']}`, `exact_m0_match={gate['exact_m0_match']}`.",
        "",
        "## 2. Policy Comparison (Full Nov 2026, Stratified EN weight=256 + 100% VI)",
        "| Policy | EN Alerts (est.) | VI Alerts (exact) | Total Alerts |",
        "|---|---:|---:|---:|",
        f"| `M0 (100, 100)` | {pols['M0_100_100']['en_alerts_nov']:,} | {pols['M0_100_100']['vi_alerts_nov']:,} | {pols['M0_100_100']['total_alerts_nov']:,} |",
        f"| `Global-50 (50, 50)` | {pols['Global_50_50']['en_alerts_nov']:,} | {pols['Global_50_50']['vi_alerts_nov']:,} | {pols['Global_50_50']['total_alerts_nov']:,} |",
        f"| `M1 (100, 50)` | {pols['M1_100_50']['en_alerts_nov']:,} | {pols['M1_100_50']['vi_alerts_nov']:,} | {pols['M1_100_50']['total_alerts_nov']:,} |",
        "",
        "## 3. Rate per 10,000 Eligible Page-Hours (Exploration 01-15 vs Holdout 16-30)",
        f"- **EN**: M0 `{t_en['m0_per_10k_elig_nov1_15']}` (01–15) / `{t_en['m0_per_10k_elig_nov16_30']}` (16–30) -> at min_views=50: `{t_en['m50_per_10k_elig_nov1_15']}` / `{t_en['m50_per_10k_elig_nov16_30']}`",
        f"- **VI**: M0 `{t_vi['m0_per_10k_elig_nov1_15']}` (01–15) / `{t_vi['m0_per_10k_elig_nov16_30']}` (16–30) -> at min_views=50: `{t_vi['m50_per_10k_elig_nov1_15']}` / `{t_vi['m50_per_10k_elig_nov16_30']}`",
    ]
    (args.out_dir / "8a_en_vi_analysis.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(json.dumps({"m0_gate": gate, "policies": pols}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
