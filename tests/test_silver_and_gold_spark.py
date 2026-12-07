from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import functions as F, types as T  # noqa: E402

from processing.spark.jobs import gold_attention_metrics as gold  # noqa: E402
from processing.spark.jobs import silver_pageviews as silver  # noqa: E402


def _has_iceberg_jar() -> bool:
    return any(Path("/opt/spark/jars").glob("iceberg-spark-runtime*.jar"))


@pytest.fixture(scope="module")
def spark_local(tmp_path_factory):
    """Create a local SparkSession (with Iceberg if runtime JAR is installed)."""
    warehouse_dir = tmp_path_factory.mktemp("iceberg_wh")
    builder = (
        pyspark.sql.SparkSession.builder.master("local[2]")
        .appName("wiki-obs-pytest")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    if _has_iceberg_jar():
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lakehouse.type", "hadoop")
            .config("spark.sql.catalog.lakehouse.warehouse", f"file://{warehouse_dir}")
        )
    sess = builder.getOrCreate()
    yield sess, warehouse_dir
    sess.stop()


def _write_raw_hour(root: Path, ts: datetime, lines: list[str]) -> str:
    target = (
        root
        / f"year={ts.strftime('%Y')}"
        / f"month={ts.strftime('%m')}"
        / f"day={ts.strftime('%d')}"
        / f"hour={ts.strftime('%H')}"
        / f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(target, "wt", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    return f"file://{target}"


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_silver_hourly_overwrite_preserves_other_hours_and_deletes_vanished_keys(spark_local, tmp_path):
    spark, _ = spark_local
    table = "lakehouse.silver.test_hourly_overwrite"
    silver.ensure_silver_table(spark, table, "day_lang")

    raw_root = tmp_path / "raw"
    h0 = datetime(2026, 11, 10, 0, tzinfo=timezone.utc)
    h1 = datetime(2026, 11, 10, 1, tzinfo=timezone.utc)
    p0 = _write_raw_hour(raw_root, h0, ["en Page_Keep 100 0"])
    p1 = _write_raw_hour(raw_root, h1, ["en Page_Update 50 0", "en Page_Vanish 30 0"])

    df_full, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, [p0, p1])
    assert quality["corrupt_rows"] == 0
    silver.write_silver_hours_atomically(df_full, table, h0, h1)
    staged.unpersist()

    # Now rewrite ONLY hour h1: update Page_Update and REMOVE Page_Vanish
    p1_v2 = _write_raw_hour(raw_root, h1, ["en Page_Update 999 0"])
    df_h1, _, staged2 = silver.transform_raw_to_silver_with_metrics(spark, [p1_v2])
    silver.write_silver_hours_atomically(df_h1, table, h1, h1)
    staged2.unpersist()

    rows = {
        (r.event_hour.hour, r.page_title): r.view_count
        for r in spark.table(table).collect()
    }
    # Hour 0 MUST still exist (not wiped by day-partition overwrite!), h1 updated & vanished key gone
    assert rows == {(0, "Page_Keep"): 100, (1, "Page_Update"): 999}


def test_silver_counts_corrupt_raw_rows(spark_local, tmp_path):
    spark, _ = spark_local
    raw_root = tmp_path / "raw_corrupt"
    h0 = datetime(2026, 11, 10, 0, tzinfo=timezone.utc)
    p0 = _write_raw_hour(
        raw_root,
        h0,
        [
            "en Valid_Page 100 0",
            "en Bad_Views not_a_long 0",
            "broken_line_without_cols",
        ],
    )
    silver_df, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, [p0])
    try:
        assert quality["total_raw_rows"] == 3
        assert quality["corrupt_rows"] == 2
        assert quality["corrupt_ratio"] > 0.6
        assert silver_df.count() == 1
    finally:
        staged.unpersist()


def test_gold_peak_hourly_views_sums_desktop_and_mobile(spark_local):
    spark, _ = spark_local
    schema = T.StructType(
        [
            T.StructField("event_hour", T.TimestampType(), False),
            T.StructField("language", T.StringType(), False),
            T.StructField("platform", T.StringType(), False),
            T.StructField("page_title", T.StringType(), False),
            T.StructField("view_count", T.LongType(), False),
        ]
    )
    h0 = datetime(2026, 11, 10, 5, tzinfo=timezone.utc)
    h1 = datetime(2026, 11, 10, 6, tzinfo=timezone.utc)
    df = spark.createDataFrame(
        [
            (h0, "en", "desktop", "Hot_Topic", 100),
            (h0, "en", "mobile", "Hot_Topic", 200),
            (h1, "en", "desktop", "Hot_Topic", 250),
        ],
        schema=schema,
    )
    daily = gold.build_daily_aggregates(df, date(2026, 11, 10), date(2026, 11, 10)).collect()
    assert len(daily) == 1
    row = daily[0]
    assert row.total_views == 550
    assert row.desktop_views == 350
    assert row.mobile_views == 200
    # Combined peak at h0 = 100 + 200 = 300 (NOT 250 or 200!)
    assert row.peak_hourly_views == 300


def test_gold_causal_burst_classification_matches_chunked_vs_full_run_across_midnight(spark_local):
    spark, _ = spark_local
    schema = T.StructType(
        [
            T.StructField("event_hour", T.TimestampType(), False),
            T.StructField("language", T.StringType(), False),
            T.StructField("platform", T.StringType(), False),
            T.StructField("page_title", T.StringType(), False),
            T.StructField("view_count", T.LongType(), False),
        ]
    )
    rows = []
    # 30 hours of calm baseline (10 views/h) before Nov 10 20:00
    base_start = datetime(2026, 11, 9, 10, tzinfo=timezone.utc)
    for i in range(34):
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", 10))
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Gap_Event", 10))

    # Midnight_Event bursts continuously for 26 hours across Nov 10 -> Nov 11 (becomes sustained at hour 24)
    burst_start = datetime(2026, 11, 10, 20, tzinfo=timezone.utc)
    for i in range(26):
        rows.append((burst_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", 5000))

    # Gap_Event bursts at Nov 10 22:00 and Nov 11 00:00 (2h gap -> same episode: elapsed=3h, active=2h)
    rows.append((datetime(2026, 11, 10, 22, tzinfo=timezone.utc), "en", "desktop", "Gap_Event", 5000))
    rows.append((datetime(2026, 11, 11, 0, tzinfo=timezone.utc), "en", "desktop", "Gap_Event", 5000))

    silver_df = spark.createDataFrame(rows, schema=schema)

    kwargs = dict(
        lookback_hours=48,
        min_views=100,
        z_threshold=3.0,
        ratio_threshold=2.0,
        min_baseline_hours=12,
        episode_horizon_hours=168,
    )
    full_run = gold.build_attention_bursts(
        silver_df, date(2026, 11, 10), date(2026, 11, 11), **kwargs
    ).drop("computed_at")
    day1 = gold.build_attention_bursts(
        silver_df, date(2026, 11, 10), date(2026, 11, 10), **kwargs
    ).drop("computed_at")
    day2 = gold.build_attention_bursts(
        silver_df, date(2026, 11, 11), date(2026, 11, 11), **kwargs
    ).drop("computed_at")

    chunked = sorted([tuple(r) for r in day1.unionByName(day2).collect()])
    whole = sorted([tuple(r) for r in full_run.collect()])
    assert chunked == whole

    # Verify Midnight_Event reaches `sustained` at hour 24 (Nov 11 19:00)
    by_key = {(r.page_title, r.event_hour): r for r in full_run.collect()}
    assert by_key[("Midnight_Event", datetime(2026, 11, 11, 19, tzinfo=timezone.utc))].attention_type == "sustained"
    # Verify Gap_Event distinguishes elapsed duration (3h) from active burst hours (2h)
    gap_row = by_key[("Gap_Event", datetime(2026, 11, 11, 0, tzinfo=timezone.utc))]
    assert gap_row.burst_duration_hours == 3
    assert gap_row.burst_active_hours == 2
