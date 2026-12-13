import hashlib
import json
from pathlib import Path

from processing.common.normalization import compute_source_version
from processing.spark.jobs import silver_pageviews as silver
from processing.spark.jobs import stream_pageviews as sp
from pyspark.sql import functions as F

spark = sp.create_spark_session("local", "local", "parity", 8, warehouse_uri="file:///data/warehouse")
spark.sparkContext.setLogLevel("WARN")
manifest = json.loads(Path("stream/latest.json").read_text())
assert manifest["coverage"]["complete_hours"] == 3
inputs = []
for i in range(3):
    stage = json.loads(Path(f"stage{i}.json").read_text())
    path = Path(stage["source_key"])
    assert hashlib.sha256(path.read_bytes()).hexdigest() == stage["sha256"]
    state = manifest["source_versions"][stage["event_hour"]]
    assert state["status"] == "COMPLETE" and state["is_authoritative"]
    assert state["source_version"] == compute_source_version(stage["sha256"])
    inputs.append("file://" + str(path.resolve()))
df, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, inputs)
pin = manifest["tables"]["pageviews_hourly"]
stream = spark.read.option("snapshot-id", str(pin["snapshot_id"])).table(pin["table"])
keys = ["event_hour", "language", "platform", "page_title"]


def grouped(frame, prefix):
    return frame.groupBy(*keys).agg(
        F.sum("view_count").alias(prefix), F.count("*").alias(prefix + "_rows")
    )


result = (
    grouped(df, "batch")
    .join(grouped(stream, "stream"), keys, "full")
    .groupBy("event_hour")
    .agg(
        F.count("*").alias("keys"),
        F.sum("batch").alias("batch_views"),
        F.sum("stream").alias("stream_views"),
        F.count_if(F.col("batch").isNull()).alias("extra"),
        F.count_if(F.col("stream").isNull()).alias("missing"),
        F.count_if((F.col("batch_rows") > 1) | (F.col("stream_rows") > 1)).alias("duplicate_keys"),
        F.count_if(F.col("batch") != F.col("stream")).alias("mismatch"),
    )
    .orderBy("event_hour")
    .collect()
)
report = dict(
    snapshot=pin,
    quality=quality,
    hours=[r.asDict() for r in result],
    source_versions=manifest["source_versions"],
)
Path("parity.json").write_text(json.dumps(report, default=str, indent=2))
assert len(result) == 3 and all(r.extra + r.missing + r.duplicate_keys + r.mismatch == 0 for r in result)
spark.stop()
