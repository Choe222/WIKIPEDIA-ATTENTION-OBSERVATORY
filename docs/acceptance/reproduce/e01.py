import hashlib
import json
import sys
import time
from datetime import date
from pathlib import Path

import clickhouse_connect
from serving import benchmark_raw_vs_preagg as bench
from serving import run_query_suite as queries
from serving.migrations import resolve_active_generation


class Disk:
    def get_object(self, Bucket, Key):
        return {"Body": Key.open("rb")}


day = date(2026, 11, 1)
files = sorted(Path("raw/pageviews").rglob("*.gz"))
assert [p.name for p in files] == [f"pageviews-20261101-{h:02}0000.gz" for h in range(24)]
for path in files:
    assert (
        hashlib.sha256(path.read_bytes()).hexdigest()
        == json.loads(Path(str(path) + ".json").read_text())["sha256"]
    )
if sys.argv[1] == "raw":
    for i, fn in enumerate(
        (bench.raw_q2_traffic_summary, bench.raw_q1_top_pages, bench.raw_q3_long_tail)
    ):
        out = Path(fn.__name__ + ".json")
        if out.exists():
            continue
        start = time.perf_counter()
        result = fn(Disk(), "local", files, *(() if i == 0 else ("en",)))
        elapsed = time.perf_counter() - start
        out.write_text(json.dumps(dict(rows=result, seconds=elapsed), indent=2))
        print(fn.__name__, elapsed, flush=True)
    sys.exit()
ch = clickhouse_connect.get_client(host="clickhouse", username="wiki_obs", database="wiki_obs")
gen = resolve_active_generation(ch, database="wiki_obs")
m = json.loads(Path("gold.json").read_text())
assert gen["run_id"] == m["run_id"]
prefix = gen["table_prefix"]
report = dict(generation=gen, day=day, queries={})
sqls = bench.build_benchmark_queries("wiki_obs", prefix)
for i, (sql, fn, verify) in enumerate(
    zip(
        sqls,
        (bench.raw_q1_top_pages, bench.raw_q2_traffic_summary, bench.raw_q3_long_tail),
        (bench.verify_q1_equivalence, bench.verify_q2_equivalence, bench.verify_q3_equivalence),
    )
):
    raw = json.loads(Path(fn.__name__ + ".json").read_text())
    result = raw["rows"]
    if i == 0:
        result = [tuple(r) for r in result]
    cold, warm, rows = bench.time_cold_and_warm_ms(
        lambda: ch.query(sql, parameters={"d": str(day), "lang": "en"}).result_rows, 4
    )
    try:
        verify(result, rows)
        ok = True
    except AssertionError as err:
        print(err)
        ok = False
    report["queries"][fn.__name__] = dict(
        raw=raw, ch_rows=rows, first_ms=cold, median_next_three_ms=warm, match=ok
    )
report["same_engine"] = bench.benchmark_clickhouse_detail_vs_preagg(
    ch,
    database="wiki_obs",
    table_prefix=prefix,
    target_date=day,
    iterations=5,
    include_storage_stats=True,
)
Path("e01.json").write_text(json.dumps(report, default=str, indent=2))
for lang in ("en", "vi"):
    results = queries.run_suite(
        ch,
        database="wiki_obs",
        table_prefix=prefix,
        start_date=str(day),
        end_date=str(day),
        language=lang,
    )
    Path(f"queries-{lang}.json").write_text(
        json.dumps(
            dict(generation=gen["generation_id"], queries=results),
            default=str,
            indent=2,
            ensure_ascii=False,
        )
    )
assert all(q["match"] for q in report["queries"].values()) and report["same_engine"]["rows_match"]
