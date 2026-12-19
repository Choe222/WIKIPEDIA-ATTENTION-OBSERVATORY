#!/usr/bin/env python3
"""Summarize ClickHouse system.query_log audit for the E01 Q-suite baseline."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import clickhouse_connect


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--since-utc", default="2026-12-18 11:44:00")
    ap.add_argument("--prefix", default="verify-2026-cloud_")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    ch = clickhouse_connect.get_client(host="127.0.0.1", port=8123, username="wiki_obs", database="wiki_obs")
    ch.command("SYSTEM FLUSH LOGS")
    rows = ch.query(
        """
        SELECT
            log_comment,
            type,
            exception_code,
            count() AS cnt,
            countIf(ProfileEvents['QueryCacheHits'] > 0) AS cache_hits,
            round(avg(query_duration_ms), 2) AS avg_ms,
            round(quantileExactIf(0.5)(query_duration_ms, type = 'QueryFinish'), 2) AS p50_succ_ms,
            round(quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish'), 2) AS p95_succ_ms,
            round(avgIf(read_rows, type = 'QueryFinish'), 1) AS avg_read_rows_succ,
            round(avgIf(read_bytes, type = 'QueryFinish'), 1) AS avg_read_bytes_succ,
            max(memory_usage) AS peak_memory_bytes
        FROM system.query_log
        WHERE event_time >= toDateTime(%(since)s, 'UTC')
          AND query_kind = 'Select'
          AND startsWith(log_comment, %(pref)s)
          AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
        GROUP BY log_comment, type, exception_code
        ORDER BY log_comment ASC, type ASC, exception_code ASC
        """,
        parameters={"since": args.since_utc, "pref": args.prefix},
    ).result_rows
    ch.close()

    records = [
        {
            "log_comment": r[0],
            "type": r[1],
            "exception_code": int(r[2]),
            "count": int(r[3]),
            "cache_hits": int(r[4]),
            "avg_ms": float(r[5]),
            "p50_succ_ms": float(r[6]) if r[1] == "QueryFinish" and r[6] is not None else None,
            "p95_succ_ms": float(r[7]) if r[1] == "QueryFinish" and r[7] is not None else None,
            "avg_read_rows_succ": float(r[8]) if r[1] == "QueryFinish" and r[8] is not None else None,
            "avg_read_bytes_succ": float(r[9]) if r[1] == "QueryFinish" and r[9] is not None else None,
            "peak_memory_bytes": int(r[10]),
        }
        for r in rows
    ]
    out_p = Path(args.out)
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_text(json.dumps({"since_utc": args.since_utc, "rows": records}, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(f"Wrote {len(records)} query_log groups to {out_p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
