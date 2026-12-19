#!/usr/bin/env python3
"""Separate isolated Q03 pre-aggregation experiment on ClickHouse without mutating wiki_obs baseline."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import statistics
import sys
import uuid
import time
from typing import Any

import clickhouse_connect


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from serving.migrations import resolve_active_generation

Q03_BASELINE_SQL = (ROOT / "serving/queries/q03_long_tail_concentration.sql").read_text(
    encoding="utf-8"
).rstrip().rstrip(";")

Q03_PREAGG_SQL = """
WITH ranked AS (
    SELECT
        page_title,
        total_views AS page_views,
        row_number() OVER (ORDER BY total_views DESC, page_title ASC) AS rk
    FROM {exp_db}.q03_page_totals_30d FINAL
    WHERE language = %(language)s
),
totals AS (
    SELECT count() AS total_pages_cnt, sum(page_views) AS grand_total_views FROM ranked
)
SELECT
    totals.total_pages_cnt AS total_pages,
    totals.grand_total_views AS total_views,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 10) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_10_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 100) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_100_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 1000) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1000_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= greatest(1, toUInt64(ceil(totals.total_pages_cnt * 0.01)))) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1pct_share_pct
FROM ranked
CROSS JOIN totals
GROUP BY totals.total_pages_cnt, totals.grand_total_views
"""


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--exp-db", default="wiki_obs_q03_preagg_exp")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    exp_db = args.exp_db
    if not re.fullmatch(r"wiki_obs_q03_[a-zA-Z0-9_]+", exp_db):
        ap.error("--exp-db must name an isolated wiki_obs_q03_* database")
    run_tag = uuid.uuid4().hex
    ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
    created = False
    try:
        gen = resolve_active_generation(ch, database="wiki_obs")
        if not gen or gen["start_date"] > "2026-11-01" or gen["end_date"] < "2026-11-30":
            raise RuntimeError("No active batch generation covering November 2026")
        gen_id, pref = gen["generation_id"], gen["table_prefix"]
        ch.command(f"CREATE DATABASE {exp_db}")
        created = True
        ch.command(
            f"""
            CREATE TABLE {exp_db}.q03_page_totals_30d (
                language LowCardinality(String),
                page_title String,
                total_views UInt64
            ) ENGINE = SummingMergeTree(total_views)
            ORDER BY (language, page_title)
            """
        )

        t0 = time.monotonic()
        ch.command(
            f"""
            INSERT INTO {exp_db}.q03_page_totals_30d
            SELECT language, page_title, sum(total_views) AS total_views
            FROM wiki_obs.{pref}gold_pageviews_daily
            WHERE event_date >= toDate('2026-11-01') AND event_date <= toDate('2026-11-30')
            GROUP BY language, page_title
            """
        )
        ch.command(f"OPTIMIZE TABLE {exp_db}.q03_page_totals_30d FINAL")
        build_s = round(time.monotonic() - t0, 3)

        size_row = ch.query(
            f"SELECT sum(rows), sum(bytes_on_disk) FROM system.parts WHERE database='{exp_db}' AND table='q03_page_totals_30d' AND active"
        ).first_row
        detail_size_row = ch.query(
            f"SELECT sum(rows), sum(bytes_on_disk) FROM system.parts WHERE database='wiki_obs' AND table='{pref}gold_pageviews_daily' AND active"
        ).first_row

        parity: dict[str, Any] = {}
        for lang in ("en", "vi"):
            params = {"language": lang, "start_date": "2026-11-01", "end_date": "2026-11-30"}
            base_r = ch.query(Q03_BASELINE_SQL.format(database="wiki_obs", table_prefix=pref) + " SETTINGS use_query_cache=0", parameters=params).first_row
            pre_r = ch.query(Q03_PREAGG_SQL.format(exp_db=exp_db) + " SETTINGS use_query_cache=0", parameters=params).first_row
            parity[lang] = {
                "baseline_row": [list(base_r)] if base_r else [],
                "preagg_row": [list(pre_r)] if pre_r else [],
                "exact_match": bool(base_r) and base_r == pre_r,
            }

        cells: list[dict[str, Any]] = []
        for lang in ("en", "vi"):
            params = {"language": lang}
            if not parity[lang]["exact_match"]:
                continue
            expected_hash = hashlib.sha256(json.dumps(parity[lang]["baseline_row"][0], default=str).encode("utf-8")).hexdigest()[:16]
            for cache_on in (False, True):
                sql = Q03_PREAGG_SQL.format(exp_db=exp_db) + f" SETTINGS use_query_cache={1 if cache_on else 0}"
                for clients in (1, 4):
                    t_w = time.monotonic()
                    ch.query(sql, parameters=params)
                    warm_ms = (time.monotonic() - t_w) * 1000.0
                    n_req = 100 if (cache_on or warm_ms < 1000.0) else max(5, clients * 2)
                    tag = f"q03_preagg_exp_{run_tag}_{lang}_c{clients}_qc{int(cache_on)}"
                    errs = 0
                    mismatches = 0

                    def _run_one(_i: int) -> float:
                        nonlocal errs, mismatches
                        cli = clickhouse_connect.get_client(
                            host="127.0.0.1", port=8123, username="wiki_obs", database=exp_db,
                            settings={"log_comment": tag},
                        )
                        try:
                            ts = time.monotonic()
                            res = cli.query(sql, parameters=params).first_row
                            dt = (time.monotonic() - ts) * 1000.0
                            if hashlib.sha256(json.dumps(list(res or []), default=str).encode("utf-8")).hexdigest()[:16] != expected_hash:
                                mismatches += 1
                            return dt
                        except Exception:
                            errs += 1
                            return -1.0
                        finally:
                            cli.close()

                    tw0 = time.monotonic()
                    with ThreadPoolExecutor(max_workers=clients) as ex:
                        lats = [v for v in ex.map(_run_one, range(n_req)) if v >= 0.0]
                    wall_s = time.monotonic() - tw0
                    ch.command("SYSTEM FLUSH LOGS")
                    ql = ch.query(
                        "SELECT countIf(type='QueryFinish'), countIf(type IN ('ExceptionWhileProcessing','ExceptionBeforeStart')), "
                        "countIf(ProfileEvents['QueryCacheHits'] > 0) "
                        "FROM system.query_log WHERE log_comment=%(tag)s AND type IN ('QueryFinish','ExceptionWhileProcessing','ExceptionBeforeStart')",
                        parameters={"tag": tag},
                    ).first_row
                    lats_s = sorted(lats)
                    succ = len(lats_s)
                    cells.append({
                        "language": lang,
                        "clients": clients,
                        "query_cache": cache_on,
                        "requests": n_req,
                        "success_count": succ,
                        "error_count": errs,
                        "ch_log_finish": int(ql[0]),
                        "ch_log_errors": int(ql[1]),
                        "mismatches": mismatches,
                        "success_rate_pct": round(100.0 * succ / max(n_req, 1), 2),
                        "error_rate_pct": round(100.0 * errs / max(n_req, 1), 2),
                        "cache_hit_rate_pct": round(100.0 * int(ql[2]) / max(int(ql[0]), 1), 2) if cache_on else 0.0,
                        "throughput_rps": round(succ / max(wall_s, 0.001), 2),
                        "p50_succ_ms": round(statistics.median(lats_s), 3) if lats_s else None,
                        "p95_succ_ms": round(lats_s[max(0, int(0.95 * succ) - 1)], 3) if succ >= 100 else None,
                        "min_succ_ms": round(min(lats_s), 3) if lats_s else None,
                        "max_succ_ms": round(max(lats_s), 3) if lats_s else None,
                        "samples_ms": [round(v, 3) for v in lats],
                    })

        out_doc = {
            "run_tag": run_tag,
            "baseline_generation_id": gen_id,
            "build_seconds": build_s,
            "preagg_rows": int(size_row[0]),
            "preagg_bytes_on_disk": int(size_row[1]),
            "detail_rows": int(detail_size_row[0]),
            "detail_bytes_on_disk": int(detail_size_row[1]),
            "parity": parity,
            "cells": cells,
        }
        out_p = Path(args.out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(out_doc, indent=2) + "\n", encoding="utf-8")
        print(f"Wrote Q03 preagg experiment to {out_p} (build={build_s}s)")
    finally:
        try:
            if created:
                ch.command(f"DROP DATABASE IF EXISTS {exp_db}")
        finally:
            ch.close()
    return 0 if len(cells) == 8 and all(
        not c["mismatches"] and not c["error_count"] for c in cells
    ) else 1


if __name__ == "__main__":
    raise SystemExit(main())
