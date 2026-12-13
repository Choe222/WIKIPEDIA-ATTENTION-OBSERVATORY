"""Rebuild 2026-11-01 in an isolated local Iceberg warehouse."""

import hashlib
import json
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

from processing.spark.jobs import gold_attention_metrics as gold
from processing.spark.jobs import silver_pageviews as silver
from processing.spark.jobs import stream_pageviews as sp
from pyspark import StorageLevel
from pyspark.sql import functions as F

warehouse = "file:///data/warehouse"
spark = sp.create_spark_session("local", "local", "E01", 48, warehouse_uri=warehouse)
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
day = date(2026, 11, 1)
table = "lakehouse.silver.pageviews"
silver.ensure_silver_table(spark, table, "day_lang")
if sys.argv[1] == "silver":
    for first in range(0, 24, 4):
        receipt = Path(f"silver{first}.json")
        inputs = []
        for hour in range(first, first + 4):
            path = Path(
                f"raw/pageviews/year=2026/month=11/day=01/hour={hour:02}/pageviews-20261101-{hour:02}0000.gz"
            )
            for attempt in range(180):
                if Path(str(path) + ".json").exists():
                    break
                time.sleep(5)
            meta = json.loads(Path(str(path) + ".json").read_text())
            assert hashlib.sha256(path.read_bytes()).hexdigest() == meta["sha256"]
            inputs.append("file://" + str(path.resolve()))
        if receipt.is_file():
            continue
        frame, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, inputs)
        assert not quality["corrupt_rows"], quality
        # The warehouse starts empty. Refuse duplicates on an interrupted append.
        if spark.table(table).where(F.hour("event_hour").between(first, first + 3)).take(1):
            raise RuntimeError(f"Inspect existing hours starting at {first}")
        frame.writeTo(table).append()
        staged.unpersist()
        quality.update(inputs=inputs, snapshot=gold.get_latest_snapshot_id(spark, table))
        receipt.write_text(json.dumps(quality, indent=2))
        print("SILVER", first, quality, flush=True)
else:
    snapshot = json.loads(Path("silver20.json").read_text())["snapshot"]
    assert snapshot == gold.get_latest_snapshot_id(spark, table)
    df = spark.read.option("snapshot-id", str(snapshot)).table(table)
    coverage = gold.collect_silver_coverage(
        spark, df, day, day, "", datetime(2026, 11, 1, 23, tzinfo=timezone.utc)
    )
    assert coverage["available_hours"] == 24
    gold.ensure_gold_tables(spark)
    hourly = gold.build_hourly_pages(df, day, day).persist(StorageLevel.DISK_ONLY)
    daily = gold.build_daily_aggregates(df, day, day, hourly)
    summary, top = gold.build_hourly_aggregates(df, day, day, 50, hourly)
    # With only 24 input hours no hour has 24 prior observations.
    bursts = gold.build_attention_bursts(df, day, day, 168, 100, 3.0, 2.0, 24, 168)
    cond = F.col("event_date") == F.lit(day)
    run_id = "gold-local-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    pins = {}
    for name, frame, order in [
        ("pageviews_daily", daily, ("daily_rank",)),
        ("hourly_traffic_summary", summary, ("event_hour",)),
        ("pageviews_hourly_top", top, ("event_hour", "hourly_rank")),
        ("attention_bursts", bursts, ("z_score",)),
    ]:
        pins[name] = gold.write_gold_table_with_fencing(
            spark, frame, gold.GOLD_TABLES[name], cond, order, run_id
        )
        print("GOLD", name, pins[name], flush=True)
    metrics = gold.validate_gold_invariants(spark, cond, pins)
    gold.publish_gold_manifest(
        spark,
        run_id,
        "hadoop",
        warehouse,
        "manifests/gold",
        day,
        day,
        metrics,
        "gold.json",
        pins,
        coverage=coverage,
    )
spark.stop()
