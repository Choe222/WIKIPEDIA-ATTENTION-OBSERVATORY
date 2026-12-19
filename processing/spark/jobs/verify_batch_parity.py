#!/usr/bin/env python3
"""Spark batch parity verifier & scratch pre-stager against pinned Iceberg snapshots."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from typing import Any

from pyspark.sql import functions as F

try:
    from processing.spark.jobs.silver_pageviews import (
        create_spark_session,
        ensure_silver_table,
    )
    from processing.spark.jobs.verify_boundary_and_parity import compare_silver_stream_parity
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
    from processing.spark.jobs.silver_pageviews import (
        create_spark_session,
        ensure_silver_table,
    )
    from processing.spark.jobs.verify_boundary_and_parity import compare_silver_stream_parity


def _attach_ref_catalog(spark, bucket: str, ref_warehouse_prefix: str) -> None:
    uri = f"s3a://{bucket}/{ref_warehouse_prefix.strip('/')}"
    spark.conf.set("spark.sql.catalog.refcat", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.refcat.type", "hadoop")
    spark.conf.set("spark.sql.catalog.refcat.warehouse", uri)
    spark.conf.set("spark.sql.catalog.refcat.cache-enabled", "false")


def verify_silver_parity(
    spark,
    *,
    bucket: str,
    ref_warehouse_prefix: str,
    ref_snapshot_id: str,
    start_hour: str,
    end_hour: str,
    test_table: str = "lakehouse.silver.pageviews_hourly",
    ref_table: str = "refcat.silver.pageviews_hourly",
) -> dict[str, Any]:
    _attach_ref_catalog(spark, bucket, ref_warehouse_prefix)
    s_dt = datetime.strptime(start_hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    e_dt = datetime.strptime(end_hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)

    ref_df = (
        spark.read.option("snapshot-id", str(ref_snapshot_id))
        .table(ref_table)
        .filter((F.col("event_hour") >= F.lit(s_dt)) & (F.col("event_hour") <= F.lit(e_dt)))
    )
    test_df = spark.table(test_table).filter(
        (F.col("event_hour") >= F.lit(s_dt)) & (F.col("event_hour") <= F.lit(e_dt))
    )
    res = compare_silver_stream_parity(ref_df, test_df)
    res["mode"] = "silver-parity"
    res["start_hour"] = start_hour
    res["end_hour"] = end_hour
    res["ref_snapshot_id"] = str(ref_snapshot_id)
    return res


FLOAT_TOL = 1e-6
FLOAT_METRICS = {"z_score", "growth_ratio", "baseline_mean", "baseline_std"}

GOLD_TABLE_SPECS: dict[str, tuple[list[str], list[str], str]] = {
    "pageviews_daily": (
        ["event_date", "language", "page_title"],
        ["total_views", "desktop_views", "mobile_views", "active_hours", "peak_hourly_views", "daily_rank"],
        "event_date",
    ),
    "hourly_traffic_summary": (
        ["event_date", "event_hour", "language"],
        ["total_views", "desktop_views", "mobile_views", "page_count"],
        "event_date",
    ),
    "pageviews_hourly_top": (
        ["event_date", "event_hour", "language", "page_title"],
        ["hourly_views", "desktop_views", "mobile_views", "hourly_rank"],
        "event_date",
    ),
    "attention_bursts": (
        ["event_date", "event_hour", "language", "page_title"],
        [
            "hourly_views",
            "baseline_mean",
            "baseline_std",
            "baseline_observed_hours",
            "z_score",
            "growth_ratio",
            "episode_id",
            "burst_duration_hours",
            "burst_active_hours",
            "episode_count",
            "attention_type",
        ],
        "event_date",
    ),
}


def validate_table_schema(ref_cols: list[str] | set[str], test_cols: list[str] | set[str], required_cols: list[str]) -> dict[str, Any]:
    """Validate both reference and test DataFrames contain all required key/metric columns (ignoring computed_at)."""
    ref_set = set(ref_cols)
    test_set = set(test_cols)
    missing_in_ref = [c for c in required_cols if c not in ref_set]
    missing_in_test = [c for c in required_cols if c not in test_set]
    return {
        "ok": not missing_in_ref and not missing_in_test,
        "missing_in_ref": missing_in_ref,
        "missing_in_test": missing_in_test,
    }


def compare_records_python(
    ref_rows: list[dict[str, Any]],
    test_rows: list[dict[str, Any]],
    key_cols: list[str],
    metric_cols: list[str],
    *,
    float_tol: float = FLOAT_TOL,
) -> dict[str, Any]:
    """Pure-Python deterministic Gold parity checker (used by host tests and local verification)."""
    req = key_cols + metric_cols
    ref_cols = set(ref_rows[0].keys()) if ref_rows else set(req)
    test_cols = set(test_rows[0].keys()) if test_rows else set(req)
    schema_chk = validate_table_schema(ref_cols, test_cols, req)
    if not schema_chk["ok"]:
        return {
            "ref_rows": len(ref_rows),
            "test_rows": len(test_rows),
            "schema_ok": False,
            "schema_check": schema_chk,
            "exact_parity": False,
        }

    def _index(rows: list[dict[str, Any]]) -> tuple[dict[tuple[Any, ...], dict[str, Any]], int]:
        mp: dict[tuple[Any, ...], dict[str, Any]] = {}
        dups = 0
        for r in rows:
            k = tuple(r[c] for c in key_cols)
            if k in mp:
                dups += 1
            else:
                mp[k] = r
        return mp, dups

    ref_map, dup_ref = _index(ref_rows)
    test_map, dup_test = _index(test_rows)
    missing = len(set(ref_map) - set(test_map))
    extra = len(set(test_map) - set(ref_map))
    mismatches = 0
    for k in set(ref_map) & set(test_map):
        rr, tr = ref_map[k], test_map[k]
        for m in metric_cols:
            rv, tv = rr[m], tr[m]
            if (rv is None) != (tv is None):
                mismatches += 1
                break
            if rv is not None:
                if m in FLOAT_METRICS:
                    if abs(float(rv) - float(tv)) > float_tol:
                        mismatches += 1
                        break
                elif rv != tv:
                    mismatches += 1
                    break

    exact = (
        len(ref_rows) > 0
        and len(ref_rows) == len(test_rows)
        and dup_ref == 0
        and dup_test == 0
        and missing == 0
        and extra == 0
        and mismatches == 0
    )
    return {
        "ref_rows": len(ref_rows),
        "test_rows": len(test_rows),
        "duplicate_ref_keys": dup_ref,
        "duplicate_test_keys": dup_test,
        "missing_in_test": missing,
        "extra_in_test": extra,
        "attr_mismatches": mismatches,
        "schema_ok": True,
        "float_tol": float_tol,
        "exact_parity": exact,
    }


def _compare_dfs_full_outer(ref_df, test_df, key_cols: list[str], metric_cols: list[str]) -> dict[str, Any]:
    req = key_cols + metric_cols
    schema_chk = validate_table_schema(ref_df.columns, test_df.columns, req)
    if not schema_chk["ok"]:
        return {
            "ref_rows": 0,
            "test_rows": 0,
            "schema_ok": False,
            "schema_check": schema_chk,
            "exact_parity": False,
        }

    ref_cnt = int(ref_df.count())
    test_cnt = int(test_df.count())
    ref_distinct = int(ref_df.select(*key_cols).distinct().count())
    test_distinct = int(test_df.select(*key_cols).distinct().count())
    dup_ref = ref_cnt - ref_distinct
    dup_test = test_cnt - test_distinct

    r_pref = ref_df.select(
        *[F.col(c) for c in key_cols],
        F.lit(1).alias("_in_ref"),
        *[F.col(m).alias(f"ref_{m}") for m in metric_cols],
    )
    t_pref = test_df.select(
        *[F.col(c) for c in key_cols],
        F.lit(1).alias("_in_test"),
        *[F.col(m).alias(f"test_{m}") for m in metric_cols],
    )
    joined = r_pref.join(t_pref, on=key_cols, how="full_outer")
    mismatch_cond = None
    for m in metric_cols:
        r_c = F.col(f"ref_{m}")
        t_c = F.col(f"test_{m}")
        if m in FLOAT_METRICS:
            mc = (
                (r_c.isNull() != t_c.isNull())
                | (r_c.isNotNull() & t_c.isNotNull() & (F.abs(r_c - t_c) > F.lit(FLOAT_TOL)))
            )
        else:
            mc = ~(r_c.eqNullSafe(t_c))
        mismatch_cond = mc if mismatch_cond is None else (mismatch_cond | mc)

    stats = joined.agg(
        F.count("*").alias("union_rows"),
        F.coalesce(F.sum(F.when(F.col("_in_ref").isNull(), 1).otherwise(0)), F.lit(0)).alias("extra_in_test"),
        F.coalesce(F.sum(F.when(F.col("_in_test").isNull(), 1).otherwise(0)), F.lit(0)).alias("missing_in_test"),
        F.coalesce(
            F.sum(
                F.when(
                    F.col("_in_ref").isNotNull()
                    & F.col("_in_test").isNotNull()
                    & mismatch_cond,
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("attr_mismatches"),
    ).collect()[0]

    return {
        "ref_rows": ref_cnt,
        "test_rows": test_cnt,
        "duplicate_ref_keys": dup_ref,
        "duplicate_test_keys": dup_test,
        "missing_in_test": int(stats.missing_in_test),
        "extra_in_test": int(stats.extra_in_test),
        "attr_mismatches": int(stats.attr_mismatches),
        "schema_ok": True,
        "float_tol": FLOAT_TOL,
        "exact_parity": (
            ref_cnt > 0
            and ref_cnt == test_cnt
            and dup_ref == 0
            and dup_test == 0
            and int(stats.missing_in_test) == 0
            and int(stats.extra_in_test) == 0
            and int(stats.attr_mismatches) == 0
        ),
    }


def verify_gold_parity(
    spark,
    *,
    bucket: str,
    ref_warehouse_prefix: str,
    gold_snapshots: dict[str, str],
    start_date: str,
    end_date: str,
) -> dict[str, Any]:
    _attach_ref_catalog(spark, bucket, ref_warehouse_prefix)
    tables_out: dict[str, Any] = {}
    all_ok = True
    for short, (keys, metrics, date_col) in GOLD_TABLE_SPECS.items():
        snap = gold_snapshots[short]
        ref_df = (
            spark.read.option("snapshot-id", str(snap))
            .table(f"refcat.gold.{short}")
            .filter((F.col(date_col) >= F.lit(start_date).cast("date")) & (F.col(date_col) <= F.lit(end_date).cast("date")))
        )
        test_df = spark.table(f"lakehouse.gold.{short}").filter(
            (F.col(date_col) >= F.lit(start_date).cast("date")) & (F.col(date_col) <= F.lit(end_date).cast("date"))
        )
        res = _compare_dfs_full_outer(ref_df, test_df, keys, metrics)
        tables_out[short] = res
        all_ok = all_ok and res["exact_parity"]
    return {
        "mode": "gold-parity",
        "start_date": start_date,
        "end_date": end_date,
        "float_tol": FLOAT_TOL,
        "exact_parity": all_ok,
        "tables": tables_out,
    }


def prestage_silver(
    spark,
    *,
    bucket: str,
    ref_warehouse_prefix: str,
    ref_snapshot_id: str,
    start_hour: str,
    end_hour: str,
) -> dict[str, Any]:
    _attach_ref_catalog(spark, bucket, ref_warehouse_prefix)
    ensure_silver_table(spark, "lakehouse.silver.pageviews_hourly", "day_lang")
    s_dt = datetime.strptime(start_hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    e_dt = datetime.strptime(end_hour, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    df = (
        spark.read.option("snapshot-id", str(ref_snapshot_id))
        .table("refcat.silver.pageviews_hourly")
        .filter((F.col("event_hour") >= F.lit(s_dt)) & (F.col("event_hour") <= F.lit(e_dt)))
    )
    df.sortWithinPartitions("language", "page_title").writeTo("lakehouse.silver.pageviews_hourly").overwritePartitions()
    cnt = spark.table("lakehouse.silver.pageviews_hourly").count()
    return {
        "mode": "prestage-silver",
        "start_hour": start_hour,
        "end_hour": end_hour,
        "rows_staged": int(cnt),
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", required=True, choices=["silver-parity", "gold-parity", "prestage-silver"])
    p.add_argument("--bucket", required=True)
    p.add_argument("--region", default="sg-sin-1")
    p.add_argument("--warehouse-prefix", required=True)
    p.add_argument("--ref-warehouse-prefix", default="iceberg-warehouse-k3s-v2")
    p.add_argument("--ref-silver-snapshot", default="3351016906220432964")
    p.add_argument("--gold-snapshots-json", default="")
    p.add_argument("--start-hour", default="2026-11-01T00")
    p.add_argument("--end-hour", default="2026-11-01T07")
    p.add_argument("--start-date", default="2026-11-16")
    p.add_argument("--end-date", default="2026-11-20")
    p.add_argument("--output-json", required=True)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    warehouse_uri = f"s3a://{args.bucket}/{args.warehouse_prefix.strip('/')}"
    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name=f"wiki-obs-{args.mode}",
        catalog_type="hadoop",
        warehouse_prefix=args.warehouse_prefix,
        warehouse_uri=warehouse_uri,
    )
    try:
        if args.mode == "silver-parity":
            res = verify_silver_parity(
                spark,
                bucket=args.bucket,
                ref_warehouse_prefix=args.ref_warehouse_prefix,
                ref_snapshot_id=args.ref_silver_snapshot,
                start_hour=args.start_hour,
                end_hour=args.end_hour,
            )
            ok = bool(res["exact_parity"])
        elif args.mode == "gold-parity":
            snaps = json.loads(args.gold_snapshots_json) if args.gold_snapshots_json else {
                "pageviews_daily": "8427015957958753584",
                "hourly_traffic_summary": "3324198232899120864",
                "pageviews_hourly_top": "1596499363782658600",
                "attention_bursts": "3168080773481894369",
            }
            res = verify_gold_parity(
                spark,
                bucket=args.bucket,
                ref_warehouse_prefix=args.ref_warehouse_prefix,
                gold_snapshots=snaps,
                start_date=args.start_date,
                end_date=args.end_date,
            )
            ok = bool(res["exact_parity"])
        else:
            res = prestage_silver(
                spark,
                bucket=args.bucket,
                ref_warehouse_prefix=args.ref_warehouse_prefix,
                ref_snapshot_id=args.ref_silver_snapshot,
                start_hour=args.start_hour,
                end_hour=args.end_hour,
            )
            ok = int(res["rows_staged"]) > 0
    finally:
        spark.stop()

    out = Path(args.output_json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(res, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
