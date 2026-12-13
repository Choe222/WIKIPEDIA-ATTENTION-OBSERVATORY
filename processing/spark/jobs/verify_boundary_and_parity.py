"""Spark distributed verification for Gold chunk boundaries and Silver-vs-Stream parity."""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F

try:
    from processing.spark.jobs import gold_attention_metrics as gold
    from processing.spark.jobs.silver_pageviews import create_spark_session
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
    from processing.spark.jobs import gold_attention_metrics as gold
    from processing.spark.jobs.silver_pageviews import create_spark_session


def compare_silver_stream_parity(
    silver_df: DataFrame, stream_df: DataFrame
) -> dict[str, Any]:
    """Compare aggregated Silver vs Streaming views by full outer join on business keys."""
    keys = ["event_hour", "language", "platform", "page_title"]
    s_agg = (
        silver_df.groupBy(*keys)
        .agg(F.sum("view_count").alias("silver_views"), F.count("*").alias("silver_rows"))
    )
    t_agg = (
        stream_df.groupBy(*keys)
        .agg(F.sum("view_count").alias("stream_views"), F.count("*").alias("stream_rows"))
    )
    joined = s_agg.join(t_agg, on=keys, how="full_outer")
    stats = joined.agg(
        F.count("*").alias("union_keys"),
        F.coalesce(F.sum(F.when(F.col("silver_views").isNotNull(), 1).otherwise(0)), F.lit(0)).alias("silver_keys"),
        F.coalesce(F.sum(F.when(F.col("stream_views").isNotNull(), 1).otherwise(0)), F.lit(0)).alias("stream_keys"),
        F.coalesce(F.sum(F.when(F.col("stream_views").isNull(), 1).otherwise(0)), F.lit(0)).alias("missing_in_stream"),
        F.coalesce(F.sum(F.when(F.col("silver_views").isNull(), 1).otherwise(0)), F.lit(0)).alias("extra_in_stream"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("silver_views").isNotNull()
                    & F.col("stream_views").isNotNull()
                    & (F.col("silver_views") != F.col("stream_views")),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("view_mismatches"),
        F.coalesce(
            F.sum(F.when(F.col("stream_rows") > 1, 1).otherwise(0)),
            F.lit(0),
        ).alias("duplicate_stream_keys"),
        F.coalesce(F.sum("silver_views"), F.lit(0)).alias("silver_total_views"),
        F.coalesce(sum_col := F.sum("stream_views"), F.lit(0)).alias("stream_total_views"),
    ).collect()[0]
    _ = sum_col
    result = {
        "union_keys": int(stats.union_keys),
        "silver_keys": int(stats.silver_keys),
        "stream_keys": int(stats.stream_keys),
        "missing_in_stream": int(stats.missing_in_stream),
        "extra_in_stream": int(stats.extra_in_stream),
        "view_mismatches": int(stats.view_mismatches),
        "duplicate_stream_keys": int(stats.duplicate_stream_keys),
        "silver_total_views": int(stats.silver_total_views),
        "stream_total_views": int(stats.stream_total_views),
    }
    result["exact_parity"] = (
        result["silver_keys"] > 0
        and result["missing_in_stream"] == 0
        and result["extra_in_stream"] == 0
        and result["view_mismatches"] == 0
        and result["duplicate_stream_keys"] == 0
        and result["silver_total_views"] == result["stream_total_views"]
    )
    return result


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=["parity", "boundary"])
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", default="ap-southeast-2")
    parser.add_argument("--warehouse-prefix", default="iceberg-warehouse-k3s-v2")
    parser.add_argument("--stream-warehouse-prefix", default="iceberg-warehouse-k3s-v2-stream")
    parser.add_argument("--silver-table", default="lakehouse.silver.pageviews_hourly")
    parser.add_argument("--gold-bursts-table", default="lakehouse.gold.attention_bursts")
    parser.add_argument("--stream-table", default="lakehouse.streaming.parity_v2_pageviews")
    parser.add_argument("--target-hour", default="2026-11-01T00")
    parser.add_argument("--start-date", default="2026-11-05")
    parser.add_argument("--end-date", default="2026-11-06")
    parser.add_argument("--output-json", required=True)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    warehouse_uri = f"s3a://{args.bucket}/{args.warehouse_prefix.strip('/')}"
    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name=f"wiki-obs-verify-{args.mode}",
        catalog_type="hadoop",
        warehouse_prefix=args.warehouse_prefix,
        warehouse_uri=warehouse_uri,
    )
    try:
        if args.mode == "parity":
            target_dt = datetime.strptime(args.target_hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
            stream_uri = f"s3a://{args.bucket}/{args.stream_warehouse_prefix.strip('/')}"
            spark.conf.set("spark.sql.catalog.streamcat", "org.apache.iceberg.spark.SparkCatalog")
            spark.conf.set("spark.sql.catalog.streamcat.type", "hadoop")
            spark.conf.set("spark.sql.catalog.streamcat.warehouse", stream_uri)
            spark.conf.set("spark.sql.catalog.streamcat.cache-enabled", "false")

            silver_df = spark.table(args.silver_table).filter(F.col("event_hour") == F.lit(target_dt))
            stream_fqn = args.stream_table
            if stream_fqn.startswith("lakehouse."):
                stream_fqn = "streamcat." + stream_fqn[len("lakehouse."):]
            stream_df = spark.table(stream_fqn).filter(F.col("event_hour") == F.lit(target_dt))
            res = compare_silver_stream_parity(silver_df, stream_df)
            payload = {
                "mode": "parity",
                "target_hour": target_dt.strftime("%Y-%m-%dT%H:00:00Z"),
                "silver_table": args.silver_table,
                "stream_table": args.stream_table,
                **res,
            }
        else:
            s_date = date.fromisoformat(args.start_date)
            e_date = date.fromisoformat(args.end_date)
            # Load sufficient Silver history so 168h lookback + 168h horizon match chunked build
            start_ts = datetime.combine(s_date, datetime.min.time(), tzinfo=timezone.utc)
            read_start_ts = start_ts - timedelta(hours=336)
            end_ts_excl = datetime.combine(e_date + timedelta(days=1), datetime.min.time(), tzinfo=timezone.utc)
            spark.conf.set("spark.sql.shuffle.partitions", "128")
            silver_df = spark.table(args.silver_table).filter(
                (F.col("event_hour") >= F.lit(read_start_ts))
                & (F.col("event_hour") < F.lit(end_ts_excl))
            )
            continuous = gold.build_attention_bursts(
                silver_df=silver_df,
                start_date=s_date,
                end_date=e_date,
                lookback_hours=168,
                min_views=100,
                z_threshold=3.0,
                ratio_threshold=2.0,
                min_baseline_hours=24,
                episode_horizon_hours=168,
            ).select(
                "event_hour",
                "language",
                "page_title",
                F.col("hourly_views").alias("cont_views"),
                F.col("baseline_mean").alias("cont_mean"),
                F.col("z_score").alias("cont_z"),
                F.col("attention_type").alias("cont_type"),
                F.col("episode_count").alias("cont_ep_count"),
            )
            chunked = (
                spark.table(args.gold_bursts_table)
                .filter((F.col("event_date") >= F.lit(s_date)) & (F.col("event_date") <= F.lit(e_date)))
                .select(
                    "event_hour",
                    "language",
                    "page_title",
                    F.col("hourly_views").alias("chk_views"),
                    F.col("baseline_mean").alias("chk_mean"),
                    F.col("z_score").alias("chk_z"),
                    F.col("attention_type").alias("chk_type"),
                    F.col("episode_count").alias("chk_ep_count"),
                )
            )
            joined = continuous.join(chunked, on=["event_hour", "language", "page_title"], how="full_outer")
            stats = joined.agg(
                F.count("*").alias("union_rows"),
                F.coalesce(F.sum(F.when(F.col("cont_views").isNull() | F.col("chk_views").isNull(), 1).otherwise(0)), F.lit(0)).alias("key_diffs"),
                F.coalesce(F.sum(F.when(F.abs(F.col("cont_z") - F.col("chk_z")) > 1e-6, 1).otherwise(0)), F.lit(0)).alias("z_diffs"),
                F.coalesce(F.sum(F.when(F.col("cont_type") != F.col("chk_type"), 1).otherwise(0)), F.lit(0)).alias("type_diffs"),
                F.coalesce(F.sum(F.when(F.col("cont_ep_count") != F.col("chk_ep_count"), 1).otherwise(0)), F.lit(0)).alias("ep_count_diffs"),
            ).collect()[0]
            payload = {
                "mode": "boundary",
                "boundary_window": f"{s_date.isoformat()}..{e_date.isoformat()}",
                "union_rows": int(stats.union_rows),
                "key_diffs": int(stats.key_diffs),
                "z_diffs": int(stats.z_diffs),
                "type_diffs": int(stats.type_diffs),
                "ep_count_diffs": int(stats.ep_count_diffs),
                "exact_boundary_match": (
                    int(stats.union_rows) > 0
                    and int(stats.key_diffs) == 0
                    and int(stats.z_diffs) == 0
                    and int(stats.type_diffs) == 0
                    and int(stats.ep_count_diffs) == 0
                ),
            }
        out_p = Path(args.output_json)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(payload, indent=2))
        if args.mode == "parity" and not payload["exact_parity"]:
            return 1
        if args.mode == "boundary" and not payload["exact_boundary_match"]:
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
