#!/usr/bin/env python3
"""Execute the ClickHouse Q04 query suite pinned to the active generation and record latency/scan stats."""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import statistics
import time
from typing import Any

import clickhouse_connect

try:
    from serving.benchmark_raw_vs_preagg import _extract_query_stats
    from serving.migrations import resolve_active_generation, validate_identifier, validate_table_prefix
except ImportError:
    from benchmark_raw_vs_preagg import _extract_query_stats  # type: ignore[no-redef]
    from migrations import resolve_active_generation, validate_identifier, validate_table_prefix  # type: ignore[no-redef]

DEFAULT_QUERIES_DIR = Path(__file__).resolve().parent / "queries"


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
    return float(ordered[idx])


def load_query_templates(queries_dir: Path = DEFAULT_QUERIES_DIR) -> dict[str, str]:
    """Load sorted SQL query templates from `queries_dir`."""
    return {
        p.stem: p.read_text(encoding="utf-8")
        for p in sorted(queries_dir.glob("*.sql"))
    }


def run_suite(
    ch_client,
    *,
    database: str,
    table_prefix: str,
    start_date: str,
    end_date: str,
    language: str = "en",
    top_k: int = 20,
    warm_runs: int = 3,
    queries_dir: Path = DEFAULT_QUERIES_DIR,
) -> list[dict[str, Any]]:
    """Run all parameterized ClickHouse queries (1 cold + N warm runs) and collect stats."""
    if warm_runs < 1:
        raise ValueError("warm_runs must be >= 1")
    database = validate_identifier(database)
    prefix = validate_table_prefix(table_prefix)
    params = {
        "language": language,
        "start_date": start_date,
        "end_date": end_date,
        "top_k": int(top_k),
    }

    templates = load_query_templates(queries_dir)
    if not templates:
        raise FileNotFoundError(f"No *.sql files found in {queries_dir}")

    results: list[dict[str, Any]] = []
    for name, template in templates.items():
        sql = template.format(database=database, table_prefix=prefix)
        t0 = time.perf_counter()
        cold_res = ch_client.query(sql, parameters=params)
        cold_ms = (time.perf_counter() - t0) * 1000.0
        row_count = len(cold_res.result_rows)
        read_rows, read_bytes = _extract_query_stats(cold_res)

        warm_latencies: list[float] = []
        for _ in range(warm_runs):
            t1 = time.perf_counter()
            warm_res = ch_client.query(sql, parameters=params)
            warm_latencies.append((time.perf_counter() - t1) * 1000.0)
            rr, rb = _extract_query_stats(warm_res)
            if rr > 0:
                read_rows = rr
            if rb > 0:
                read_bytes = rb

        results.append(
            {
                "query": name,
                "row_count": row_count,
                "columns": list(cold_res.column_names),
                "rows": [list(row) for row in cold_res.result_rows],
                "cold_ms": round(cold_ms, 3),
                "warm_median_ms": round(statistics.median(warm_latencies), 3),
                "warm_p95_ms": round(_p95(warm_latencies), 3),
                "read_rows": read_rows,
                "read_bytes": read_bytes,
            }
        )
    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ch-host", default=os.getenv("CH_HOST", "clickhouse"))
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")))
    parser.add_argument("--ch-user", default=os.getenv("CH_USER", "wiki_obs"))
    parser.add_argument("--ch-password", default=os.getenv("CH_PASSWORD", ""))
    parser.add_argument("--database", default=os.getenv("CH_DB", "wiki_obs"))
    parser.add_argument("--start-date", required=True, help="Start UTC date YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="End UTC date YYYY-MM-DD")
    parser.add_argument("--language", default="en", choices=["en", "vi"])
    parser.add_argument("--top-k", type=int, default=20)
    parser.add_argument("--warm-runs", type=int, default=3)
    parser.add_argument("--output-json", default="")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    # Validate dates eagerly
    datetime.strptime(args.start_date, "%Y-%m-%d")
    datetime.strptime(args.end_date, "%Y-%m-%d")

    ch_client = clickhouse_connect.get_client(
        host=args.ch_host,
        port=args.ch_port,
        username=args.ch_user,
        password=args.ch_password,
        database=args.database,
    )
    active = resolve_active_generation(ch_client, database=args.database)
    prefix = active["table_prefix"] if active is not None else ""
    gen_id = active["generation_id"] if active is not None else None

    rows = run_suite(
        ch_client,
        database=args.database,
        table_prefix=prefix,
        start_date=args.start_date,
        end_date=args.end_date,
        language=args.language,
        top_k=args.top_k,
        warm_runs=args.warm_runs,
    )

    print(f"### ClickHouse Query Suite ({args.start_date}..{args.end_date}, lang={args.language}, gen={gen_id or 'legacy'})\n")
    print("| Query | Rows | Cold (ms) | Warm Med (ms) | Warm p95 (ms) | Read Rows | Read Bytes |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in rows:
        print(
            f"| {r['query']} | {r['row_count']} | {r['cold_ms']:.2f} | "
            f"{r['warm_median_ms']:.2f} | {r['warm_p95_ms']:.2f} | {r['read_rows']} | {r['read_bytes']} |"
        )

    if args.output_json:
        p = Path(args.output_json)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(
            json.dumps(
                {
                    "generation_id": gen_id,
                    "table_prefix": prefix,
                    "start_date": args.start_date,
                    "end_date": args.end_date,
                    "language": args.language,
                    "queries": rows,
                },
                indent=2,
                default=str,
            ) + "\n",
            encoding="utf-8",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
