from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import importlib
import importlib.util
import json
from pathlib import Path
import sys
import types

import pytest


def _import_silver_for_contract_tests():
    """Import silver_pageviews cleanly even when PySpark is absent on the host."""
    if importlib.util.find_spec("pyspark") is not None:
        return importlib.import_module("processing.spark.jobs.silver_pageviews")

    fake_pyspark = types.ModuleType("pyspark")
    fake_pyspark.StorageLevel = types.SimpleNamespace(MEMORY_AND_DISK="MEMORY_AND_DISK")
    fake_sql = types.ModuleType("pyspark.sql")
    fake_sql.DataFrame = object
    fake_sql.SparkSession = object
    fake_sql.functions = object
    fake_sql.types = object
    fake_pyspark.sql = fake_sql

    stubs = {"pyspark": fake_pyspark, "pyspark.sql": fake_sql}
    saved = {name: sys.modules.get(name) for name in stubs}
    sys.modules.update(stubs)
    try:
        return importlib.import_module("processing.spark.jobs.silver_pageviews")
    finally:
        for name, orig in saved.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig


def _has_iceberg_jar() -> bool:
    return any(Path("/opt/spark/jars").glob("iceberg-spark-runtime*.jar"))


# ---------------------------------------------------------------------------
# Pure-Python T5 & T4 Silver Contract Tests (always runnable without PySpark)
# ---------------------------------------------------------------------------


def test_t5_silver_copy_on_write_properties_and_ensure_silver_table():
    silver = _import_silver_for_contract_tests()

    assert silver.SILVER_TBLPROPERTIES["format-version"] == "2"
    assert silver.SILVER_TBLPROPERTIES["write.delete.mode"] == "copy-on-write"
    assert silver.SILVER_TBLPROPERTIES["write.update.mode"] == "copy-on-write"
    assert silver.SILVER_TBLPROPERTIES["write.merge.mode"] == "copy-on-write"

    executed_sql: list[str] = []
    fake_spark = types.SimpleNamespace(
        sql=lambda q: executed_sql.append(" ".join(q.split())) or types.SimpleNamespace(collect=lambda: [])
    )
    silver.ensure_silver_table(fake_spark, "lakehouse.silver.pageviews_hourly", "day_lang")
    assert any("CREATE TABLE IF NOT EXISTS lakehouse.silver.pageviews_hourly" in s for s in executed_sql)
    assert any("ALTER TABLE lakehouse.silver.pageviews_hourly SET TBLPROPERTIES" in s for s in executed_sql)
    assert all(
        "'write.merge.mode' = 'copy-on-write'" in s
        for s in executed_sql
        if "TBLPROPERTIES" in s
    )


def test_t5_silver_sql_builders_and_single_commit_partial_preservation():
    silver = _import_silver_for_contract_tests()
    h0 = datetime(2026, 11, 16, 0, tzinfo=timezone.utc)
    h1 = datetime(2026, 11, 16, 1, tzinfo=timezone.utc)
    h2 = datetime(2026, 11, 16, 2, tzinfo=timezone.utc)

    # Contiguous full range -> range predicate
    full_pred = silver.build_silver_hour_predicate(h0, h2, processed_hours=[h0, h1, h2])
    assert full_pred == (
        "target.event_hour >= TIMESTAMP '2026-11-16 00:00:00' "
        "AND target.event_hour <= TIMESTAMP '2026-11-16 02:00:00'"
    )

    # Partial run missing middle hour h1 -> IN (...) predicate so h1 is NEVER deleted!
    partial_pred = silver.build_silver_hour_predicate(h0, h2, processed_hours=[h0, h2])
    assert partial_pred == (
        "target.event_hour IN (TIMESTAMP '2026-11-16 00:00:00', TIMESTAMP '2026-11-16 02:00:00')"
    )
    assert "2026-11-16 01:00:00" not in partial_pred

    # Non-empty write_silver_hours_atomically executes ONE single-commit MERGE INTO
    executed_sql: list[str] = []
    dropped_views: list[str] = []
    created_views: list[str] = []

    class _FakeSpark:
        catalog = types.SimpleNamespace(dropTempView=lambda v: dropped_views.append(v))

        def sql(self, query: str):
            executed_sql.append(" ".join(query.split()))
            return types.SimpleNamespace(collect=lambda: [])

    class _FakeDF:
        def __init__(self, empty: bool):
            self._empty = empty
            self.sparkSession = _FakeSpark()

        def isEmpty(self):
            return self._empty

        def sortWithinPartitions(self, *cols):
            return self

        def createOrReplaceTempView(self, name: str):
            created_views.append(name)

    silver.write_silver_hours_atomically(
        _FakeDF(empty=False),
        "lakehouse.silver.pageviews_hourly",
        h0,
        h2,
        processed_hours=[h0, h2],
    )
    assert len(executed_sql) == 1
    merge_sql = executed_sql[0]
    assert merge_sql.startswith("MERGE INTO lakehouse.silver.pageviews_hourly AS target")
    assert "WHEN NOT MATCHED BY SOURCE AND target.event_hour IN (TIMESTAMP '2026-11-16 00:00:00', TIMESTAMP '2026-11-16 02:00:00') THEN DELETE" in merge_sql
    assert dropped_views == created_views

    # Empty silver_df executes ONE single-commit DELETE FROM scoped to processed_hours
    executed_sql.clear()
    silver.write_silver_hours_atomically(
        _FakeDF(empty=True),
        "lakehouse.silver.pageviews_hourly",
        h0,
        h2,
        processed_hours=[h0, h2],
    )
    assert len(executed_sql) == 1
    assert executed_sql[0] == (
        "DELETE FROM lakehouse.silver.pageviews_hourly WHERE event_hour IN "
        "(TIMESTAMP '2026-11-16 00:00:00', TIMESTAMP '2026-11-16 02:00:00')"
    )


def test_t5_run_with_iceberg_retry_bounded_on_commit_failed_exception():
    silver = _import_silver_for_contract_tests()

    class CommitFailedException(RuntimeError):
        pass

    # Retries transient CommitFailedException and succeeds within max_retries
    attempts = {"n": 0}

    def _flaky_commit():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise CommitFailedException("branch main has changed")
        return "committed"

    assert silver.run_with_iceberg_retry(_flaky_commit, max_retries=3, base_delay=0.0) == "committed"
    assert attempts["n"] == 3

    # Exhausting max_retries re-raises CommitFailedException
    always_fail = {"n": 0}

    def _always_conflict():
        always_fail["n"] += 1
        raise CommitFailedException("Found conflicting files")

    with pytest.raises(CommitFailedException):
        silver.run_with_iceberg_retry(_always_conflict, max_retries=2, base_delay=0.0)
    assert always_fail["n"] == 3

    # Non-concurrency error is NOT retried
    non_conflict = {"n": 0}

    def _syntax_err():
        non_conflict["n"] += 1
        raise ValueError("Invalid SQL syntax")

    with pytest.raises(ValueError, match="Invalid SQL"):
        silver.run_with_iceberg_retry(_syntax_err, max_retries=3, base_delay=0.0)
    assert non_conflict["n"] == 1


def test_t4_silver_hourly_coverage_markers_covered_vs_zero_view(tmp_path):
    silver = _import_silver_for_contract_tests()
    h0 = datetime(2026, 11, 16, 0, tzinfo=timezone.utc)
    h1 = datetime(2026, 11, 16, 1, tzinfo=timezone.utc)

    records = silver.build_hourly_coverage_records(
        existing_hour_paths={
            h0: "s3a://bkt/raw/pageviews/year=2026/month=11/day=16/hour=00/pageviews-20261116-000000.gz",
            h1: "s3a://bkt/raw/pageviews/year=2026/month=11/day=16/hour=01/pageviews-20261116-010000.gz",
        },
        raw_counts_by_hour={h0: (500, 0), h1: (25, 0)},
        written_rows_by_hour={h0: 120, h1: 0},
        table_name="lakehouse.silver.pageviews_hourly",
        updated_at="2026-11-16T02:05:00Z",
    )
    assert [r["status"] for r in records] == ["covered", "zero_view"]
    assert records[0]["written_rows"] == 120
    assert records[1]["written_rows"] == 0
    assert records[1]["total_raw_rows"] == 25

    cov_dir = tmp_path / "hourly_coverage"
    written = silver.write_hourly_coverage_markers(None, str(cov_dir), records)
    assert len(written) == 2
    assert json.loads((cov_dir / "2026-11-16T00.json").read_text(encoding="utf-8"))["status"] == "covered"
    assert json.loads((cov_dir / "2026-11-16T01.json").read_text(encoding="utf-8"))["status"] == "zero_view"


# ---------------------------------------------------------------------------
# Runtime-Gated PySpark & Iceberg Tests (skipped cleanly when PySpark absent)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark_local(tmp_path_factory):
    """Create a local SparkSession (with Iceberg if runtime JAR is installed)."""
    pyspark = pytest.importorskip("pyspark")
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
            .config("spark.sql.catalog.lakehouse.cache-enabled", "false")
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
    from processing.spark.jobs import silver_pageviews as silver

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

    p1_v2 = _write_raw_hour(raw_root, h1, ["en Page_Update 999 0"])
    df_h1, _, staged2 = silver.transform_raw_to_silver_with_metrics(spark, [p1_v2])
    silver.write_silver_hours_atomically(df_h1, table, h1, h1)
    staged2.unpersist()

    rows = {
        (r.event_hour.hour, r.page_title): r.view_count
        for r in spark.table(table).collect()
    }
    assert rows == {(0, "Page_Keep"): 100, (1, "Page_Update"): 999}


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_t5_compacted_multi_hour_file_overwrite_empty_partial_and_concurrent_writers(spark_local, tmp_path):
    from processing.spark.jobs import silver_pageviews as silver

    spark, _ = spark_local
    table = "lakehouse.silver.test_t5_compacted"
    silver.ensure_silver_table(spark, table, "day_lang")

    raw_root = tmp_path / "raw_t5"
    h0 = datetime(2026, 11, 11, 0, tzinfo=timezone.utc)
    h1 = datetime(2026, 11, 11, 1, tzinfo=timezone.utc)
    h2 = datetime(2026, 11, 11, 2, tzinfo=timezone.utc)
    p0 = _write_raw_hour(raw_root, h0, ["en Keep_H0 100 0"])
    p1 = _write_raw_hour(raw_root, h1, ["en Update_H1 50 0", "en Vanish_H1 25 0"])
    p2 = _write_raw_hour(raw_root, h2, ["en Keep_H2 75 0"])

    df_all, _, st_all = silver.transform_raw_to_silver_with_metrics(spark, [p0, p1, p2])
    silver.write_silver_hours_atomically(df_all, table, h0, h2)
    st_all.unpersist()

    # Compact multiple hourly files in the same (day, lang) partition into a single multi-hour Parquet file
    spark.sql(
        f"CALL lakehouse.system.rewrite_data_files(table => '{table}', options => map('min-input-files', '1', 'target-file-size-bytes', '134217728'))"
    ).collect()

    # 1. Single-hour overwrite on compacted multi-hour file (with disappeared key)
    p1_v2 = _write_raw_hour(raw_root, h1, ["en Update_H1 888 0"])
    df_h1, _, st_h1 = silver.transform_raw_to_silver_with_metrics(spark, [p1_v2])
    silver.write_silver_hours_atomically(df_h1, table, h1, h1)
    st_h1.unpersist()

    rows_after_h1 = {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(table).collect()}
    assert rows_after_h1 == {(0, "Keep_H0"): 100, (1, "Update_H1"): 888, (2, "Keep_H2"): 75}

    # 2. Empty hour overwrite (all lines excluded -> 0 Silver rows for h2) drops h2 without touching h0/h1
    p2_empty = _write_raw_hour(raw_root, h2, ["en Special:Search 100 0"])
    df_h2_empty, _, st_h2 = silver.transform_raw_to_silver_with_metrics(spark, [p2_empty])
    silver.write_silver_hours_atomically(df_h2_empty, table, h2, h2, processed_hours=[h2])
    st_h2.unpersist()
    rows_after_empty = {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(table).collect()}
    assert rows_after_empty == {(0, "Keep_H0"): 100, (1, "Update_H1"): 888}

    # 3. Partial run processed_hours=[h0, h2] preserves middle hour h1
    p0_v2 = _write_raw_hour(raw_root, h0, ["en Keep_H0 111 0"])
    p2_v2 = _write_raw_hour(raw_root, h2, ["en Keep_H2 222 0"])
    df_partial, _, st_part = silver.transform_raw_to_silver_with_metrics(spark, [p0_v2, p2_v2])
    silver.write_silver_hours_atomically(df_partial, table, h0, h2, processed_hours=[h0, h2])
    st_part.unpersist()
    rows_after_partial = {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(table).collect()}
    assert rows_after_partial == {(0, "Keep_H0"): 111, (1, "Update_H1"): 888, (2, "Keep_H2"): 222}

    # 4. Concurrent writers on disjoint hours in the same day
    p0_v3 = _write_raw_hour(raw_root, h0, ["en Keep_H0 333 0"])
    p2_v3 = _write_raw_hour(raw_root, h2, ["en Keep_H2 444 0"])
    df0, _, st0 = silver.transform_raw_to_silver_with_metrics(spark, [p0_v3])
    df2, _, st2 = silver.transform_raw_to_silver_with_metrics(spark, [p2_v3])
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f0 = pool.submit(silver.write_silver_hours_atomically, df0, table, h0, h0)
            f2 = pool.submit(silver.write_silver_hours_atomically, df2, table, h2, h2)
            f0.result()
            f2.result()
    finally:
        st0.unpersist()
        st2.unpersist()

    final_rows = {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(table).collect()}
    assert final_rows == {(0, "Keep_H0"): 333, (1, "Update_H1"): 888, (2, "Keep_H2"): 444}


def _make_streaming_rows_and_completion(
    event_hour_iso: str,
    source_version: str,
    source_revision: int,
    records: list[tuple[str, str, str, int]],
    emitted_at: str,
    coverage_scope: str = "full",
    source_key: str = "raw/test.gz",
) -> tuple[list[dict], dict]:
    from processing.common.normalization import SourceChecksumAccumulator, build_versioned_line_id

    acc = SourceChecksumAccumulator()
    data_rows: list[dict] = []
    for idx, (lang, platform, title, views) in enumerate(records, start=1):
        line_id = build_versioned_line_id(event_hour_iso, source_version, idx)
        acc.add(event_hour_iso, source_version, line_id, lang, platform, title, views)
        data_rows.append(
            {
                "record_type": "data",
                "event_hour": event_hour_iso,
                "language": lang,
                "platform": platform,
                "page_title": title,
                "view_count": int(views),
                "source_key": source_key,
                "source_version": source_version,
                "source_revision": int(source_revision),
                "source_emitted_at": emitted_at,
                "line_id": line_id,
                "coverage_scope": coverage_scope,
                "expected_record_count": None,
                "expected_total_views": None,
                "canonical_checksum": None,
                "max_events": None,
                "emitted_at": emitted_at,
            }
        )
    comp_row = {
        "record_type": "completion",
        "event_hour": event_hour_iso,
        "language": None,
        "platform": None,
        "page_title": None,
        "view_count": None,
        "source_key": source_key,
        "source_version": source_version,
        "source_revision": int(source_revision),
        "source_emitted_at": emitted_at,
        "line_id": None,
        "coverage_scope": coverage_scope,
        "expected_record_count": acc.record_count,
        "expected_total_views": acc.total_views,
        "canonical_checksum": acc.canonical_checksum,
        "max_events": 0,
        "emitted_at": emitted_at,
    }
    return data_rows, comp_row


def _streaming_json_schema():
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("record_type", T.StringType(), True),
            T.StructField("event_hour", T.StringType(), True),
            T.StructField("language", T.StringType(), True),
            T.StructField("platform", T.StringType(), True),
            T.StructField("page_title", T.StringType(), True),
            T.StructField("view_count", T.LongType(), True),
            T.StructField("source_key", T.StringType(), True),
            T.StructField("source_version", T.StringType(), True),
            T.StructField("source_revision", T.LongType(), True),
            T.StructField("source_emitted_at", T.StringType(), True),
            T.StructField("line_id", T.StringType(), True),
            T.StructField("coverage_scope", T.StringType(), True),
            T.StructField("expected_record_count", T.LongType(), True),
            T.StructField("expected_total_views", T.LongType(), True),
            T.StructField("canonical_checksum", T.StringType(), True),
            T.StructField("max_events", T.LongType(), True),
            T.StructField("emitted_at", T.StringType(), True),
        ]
    )


def _run_file_stream_trigger(
    spark,
    input_dir: Path,
    ckpt_dir: Path,
    target_tbl: str,
    events_tbl: str,
    completions_tbl: str,
    status_tbl: str,
    journal_tbl: str,
) -> None:
    from pyspark.sql import functions as F
    from processing.spark.jobs import stream_pageviews as sp

    raw_s = (
        spark.readStream.schema(_streaming_json_schema())
        .json(str(input_dir))
        .withColumn(
            "record_type",
            F.coalesce(F.lower(F.trim(F.col("record_type"))), F.lit("data")),
        )
        .withColumn("event_hour", F.to_timestamp("event_hour"))
        .withColumn("source_emitted_at", F.to_timestamp("source_emitted_at"))
        .withColumn(
            "dedup_key",
            F.when(
                F.col("record_type") == F.lit("completion"),
                F.concat_ws(
                    "|",
                    F.lit("completion"),
                    F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
                    F.col("source_version"),
                    F.col("source_revision").cast("string"),
                ),
            ).otherwise(F.col("line_id")),
        )
    )
    deduped = raw_s.withWatermark("event_hour", "2 hours").dropDuplicatesWithinWatermark(
        ["event_hour", "dedup_key"]
    )
    q = (
        deduped.writeStream.outputMode("append")
        .foreachBatch(
            sp.make_staged_upsert_writer(
                target_tbl,
                events_table_name=events_tbl,
                completions_table_name=completions_tbl,
                source_status_table_name=status_tbl,
                reconcile_journal_table_name=journal_tbl,
            )
        )
        .option("checkpointLocation", str(ckpt_dir))
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_t6_streaming_multi_trigger_replay_correction_late_and_restart(spark_local, tmp_path):
    from processing.spark.jobs import stream_pageviews as sp
    from processing.spark.jobs import verify_streaming_recovery as vsr

    spark, _ = spark_local
    target_tbl = "lakehouse.streaming.test_t6_target"
    events_tbl = "lakehouse.streaming.test_t6_events"
    completions_tbl = "lakehouse.streaming.test_t6_completions"
    status_tbl = "lakehouse.streaming.test_t6_status"
    journal_tbl = "lakehouse.streaming.test_t6_journal"
    ckpt_dir = tmp_path / "ckpt_v2"
    input_dir = tmp_path / "stream_json"
    input_dir.mkdir(parents=True, exist_ok=True)

    sp.validate_or_init_checkpoint_version(spark, str(ckpt_dir))
    sp.ensure_streaming_table(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
    )

    # Trigger 1: Initial versioned replay for 16:00Z + pre-registered completion for 15:00Z (data missing/late)
    d16_v1, c16_v1 = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:111111111111",
        1,
        [("en", "desktop", "Alpha", 100), ("en", "desktop", "Vanish", 50)],
        "2026-11-16T16:05:00Z",
    )
    d15_late, c15_early_comp = _make_streaming_rows_and_completion(
        "2026-11-16T15:00:00Z",
        "sha256:444444444444",
        1,
        [("en", "desktop", "TooLate", 999)],
        "2026-11-16T15:05:00Z",
    )
    (input_dir / "batch1.json").write_text(
        "\n".join(json.dumps(r) for r in [*d16_v1, c16_v1, c15_early_comp]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )

    # Trigger 2: Duplicate replay of rev=1 + corrected rev=2 (vanished key) + newer 19:00Z advancing watermark
    d16_v2, c16_v2 = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:222222222222",
        2,
        [("en", "desktop", "Alpha", 250)],
        "2026-11-16T16:10:00Z",
    )
    d19_v1, c19_v1 = _make_streaming_rows_and_completion(
        "2026-11-16T19:00:00Z",
        "sha256:333333333333",
        1,
        [("en", "mobile", "Beta", 300)],
        "2026-11-16T19:05:00Z",
    )
    (input_dir / "batch2.json").write_text(
        "\n".join(json.dumps(r) for r in [d16_v1[0], c16_v1, *d16_v2, c16_v2, *d19_v1, c19_v1]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )

    # Trigger 3 (simulated restart + late event older than 17:00Z watermark)
    sp.validate_or_init_checkpoint_version(spark, str(ckpt_dir))
    (input_dir / "batch3_late.json").write_text(
        json.dumps(d15_late[0]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )

    rows = {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()}
    assert rows == {(16, "Alpha"): 250, (19, "Beta"): 300}

    # Missing/watermark-dropped 15:00Z source must remain IN_PROGRESS, NEVER labeled COMPLETE
    status_15 = [
        r for r in spark.table(status_tbl).collect() if r.event_hour.hour == 15
    ]
    assert len(status_15) == 1
    assert status_15[0].status == "IN_PROGRESS"
    assert status_15[0].is_authoritative is False

    recon = vsr.compute_events_reconciliation(
        spark,
        target_tbl,
        events_tbl,
        ["event_hour", "language", "platform", "page_title"],
        completions_table=completions_tbl,
    )
    failures = vsr.evaluate_recovery_assertions(
        {"total_rows": 2, "distinct_keys": 2, "total_views": 550, "distinct_hours": 2},
        offset_ids=vsr.list_numeric_checkpoint_files(spark, f"{ckpt_dir}/offsets"),
        commit_ids=vsr.list_numeric_checkpoint_files(spark, f"{ckpt_dir}/commits"),
        expected_keys=2,
        expected_total_views=550,
        expected_distinct_hours=2,
        events_reconciliation=recon,
    )
    assert failures == []


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_p1_spark_canonical_checksum_matches_python_bit_for_bit(spark_local):
    from pyspark.sql import types as T
    from processing.common.normalization import SourceChecksumAccumulator, build_versioned_line_id
    from processing.spark.jobs import stream_pageviews as sp

    spark, _ = spark_local
    hour_dt = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)
    hour_iso = "2026-11-16T16:00:00Z"
    sv = "sha256:abcdef012345"
    sample_rows = [
        ("en", "desktop", "Main_Page", 1200),
        ("en", "desktop", "C++", 150),
        ("en", "desktop", "100%_Pure", 75),
        ("vi", "desktop", "Lê_Quốc_Phong", 400),
        ("vi", "mobile", "Lê_Quốc_Phong", 600),
    ]

    acc = SourceChecksumAccumulator()
    spark_rows = []
    for idx, (lang, platform, title, views) in enumerate(sample_rows, start=1):
        lid = build_versioned_line_id(hour_iso, sv, idx)
        acc.add(hour_iso, sv, lid, lang, platform, title, views)
        spark_rows.append((hour_dt, sv, lid, lang, platform, title, views))

    schema = T.StructType(
        [
            T.StructField("event_hour", T.TimestampType(), False),
            T.StructField("source_version", T.StringType(), False),
            T.StructField("line_id", T.StringType(), False),
            T.StructField("language", T.StringType(), False),
            T.StructField("platform", T.StringType(), False),
            T.StructField("page_title", T.StringType(), False),
            T.StructField("view_count", T.LongType(), False),
        ]
    )
    df = spark.createDataFrame(spark_rows, schema=schema)
    res = sp.compute_spark_canonical_checksum(df).collect()[0]
    assert res.observed_record_count == acc.record_count
    assert res.observed_total_views == acc.total_views
    assert res.observed_checksum == acc.canonical_checksum


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_p1_out_of_order_completion_partial_correction_empty_and_old_revision_replay(
    spark_local, tmp_path
):
    from processing.spark.jobs import stream_pageviews as sp

    spark, _ = spark_local
    target_tbl = "lakehouse.streaming.test_p1_target"
    events_tbl = "lakehouse.streaming.test_p1_events"
    completions_tbl = "lakehouse.streaming.test_p1_completions"
    status_tbl = "lakehouse.streaming.test_p1_status"
    journal_tbl = "lakehouse.streaming.test_p1_journal"
    ckpt_dir = tmp_path / "ckpt_p1"
    input_dir = tmp_path / "stream_p1"
    input_dir.mkdir(parents=True, exist_ok=True)

    sp.validate_or_init_checkpoint_version(spark, str(ckpt_dir))
    sp.ensure_streaming_table(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
    )

    d16_v1, c16_v1 = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:aaaa11111111",
        1,
        [("en", "desktop", "Keep_Page", 100), ("en", "desktop", "Drop_Page", 50)],
        "2026-11-16T16:05:00Z",
    )
    d17_v1, c17_v1 = _make_streaming_rows_and_completion(
        "2026-11-16T17:00:00Z",
        "sha256:bbbb11111111",
        1,
        [("vi", "mobile", "Lê_Quốc_Phong", 400)],
        "2026-11-16T17:05:00Z",
    )

    # 1. Out-of-order completion: completion arrives BEFORE data for 16:00Z
    (input_dir / "t1_comp_only.json").write_text(
        "\n".join(json.dumps(r) for r in [c16_v1, *d17_v1, c17_v1]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (17, "Lê_Quốc_Phong"): 400
    }
    st16 = [r for r in spark.table(status_tbl).collect() if r.event_hour.hour == 16]
    assert st16[0].status == "IN_PROGRESS"

    # 2. Data arrives in Trigger 2 -> 16:00Z becomes COMPLETE and updates target
    (input_dir / "t2_data_arrives.json").write_text(
        "\n".join(json.dumps(r) for r in d16_v1) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (16, "Keep_Page"): 100,
        (16, "Drop_Page"): 50,
        (17, "Lê_Quốc_Phong"): 400,
    }

    # 3. Partial higher-revision (rev=2, only 1 of 2 records) + duplicate completion for rev=1
    # Must preserve rev=1 as authoritative in target until rev=2 completes!
    d16_v2, c16_v2 = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:aaaa22222222",
        2,
        [("en", "desktop", "Keep_Page", 900), ("en", "desktop", "Added_Page", 300)],
        "2026-11-16T16:10:00Z",
    )
    (input_dir / "t3_partial_rev2.json").write_text(
        "\n".join(json.dumps(r) for r in [d16_v2[0], c16_v2, c16_v1]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (16, "Keep_Page"): 100,
        (16, "Drop_Page"): 50,
        (17, "Lê_Quốc_Phong"): 400,
    }

    # 4. Remaining rev=2 record arrives -> rev=2 becomes COMPLETE and deletes vanished Drop_Page
    (input_dir / "t4_complete_rev2.json").write_text(
        json.dumps(d16_v2[1]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (16, "Keep_Page"): 900,
        (16, "Added_Page"): 300,
        (17, "Lê_Quốc_Phong"): 400,
    }

    # 5. Replaying older rev=1 with a newer source_emitted_at MUST NOT roll back rev=2!
    d16_v1_replayed, c16_v1_replayed = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:aaaa11111111",
        1,
        [("en", "desktop", "Keep_Page", 100), ("en", "desktop", "Drop_Page", 50)],
        "2026-11-16T16:50:00Z",
    )
    (input_dir / "t5_old_rev_replay.json").write_text(
        "\n".join(json.dumps(r) for r in [*d16_v1_replayed, c16_v1_replayed]) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (16, "Keep_Page"): 900,
        (16, "Added_Page"): 300,
        (17, "Lê_Quốc_Phong"): 400,
    }

    # 6. Valid empty correction (rev=3, expected_record_count=0) deletes 16:00Z while preserving 17:00Z
    _, c16_v3_empty = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:aaaa33333333",
        3,
        [],
        "2026-11-16T16:55:00Z",
    )
    (input_dir / "t6_empty_rev3.json").write_text(
        json.dumps(c16_v3_empty) + "\n",
        encoding="utf-8",
    )
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (17, "Lê_Quốc_Phong"): 400
    }


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_p1_journal_crash_recovery_without_new_kafka_messages(spark_local):
    from processing.spark.jobs import stream_pageviews as sp

    spark, _ = spark_local
    target_tbl = "lakehouse.streaming.test_p1_j_target"
    events_tbl = "lakehouse.streaming.test_p1_j_events"
    completions_tbl = "lakehouse.streaming.test_p1_j_completions"
    status_tbl = "lakehouse.streaming.test_p1_j_status"
    journal_tbl = "lakehouse.streaming.test_p1_j_journal"

    sp.ensure_streaming_table(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
    )

    hour_dt = datetime(2026, 11, 16, 18, tzinfo=timezone.utc)
    d18, c18 = _make_streaming_rows_and_completion(
        "2026-11-16T18:00:00Z",
        "sha256:cccc11111111",
        1,
        [("en", "desktop", "Crash_Recovered", 777)],
        "2026-11-16T18:05:00Z",
    )
    # Simulate crash after writing durable events + completions + journal('events_committed')
    batch_df = spark.createDataFrame([*d18, c18], schema=_streaming_json_schema()).withColumn(
        "event_hour", sp.F.to_timestamp("event_hour")
    ).withColumn("source_emitted_at", sp.F.to_timestamp("source_emitted_at"))

    norm_ev = sp._normalize_batch_events(batch_df, batch_id=42, batch_ts=hour_dt)
    norm_ev.createOrReplaceTempView("_tmp_j_ev")
    spark.sql(f"INSERT INTO {events_tbl} SELECT * FROM _tmp_j_ev")
    spark.catalog.dropTempView("_tmp_j_ev")

    norm_comp = sp._normalize_batch_completions(batch_df, batch_id=42, batch_ts=hour_dt)
    norm_comp.createOrReplaceTempView("_tmp_j_comp")
    spark.sql(f"INSERT INTO {completions_tbl} SELECT * FROM _tmp_j_comp")
    spark.catalog.dropTempView("_tmp_j_comp")

    sp._upsert_reconcile_journal(spark, journal_tbl, [hour_dt], "events_committed", 42, hour_dt)
    assert spark.table(target_tbl).count() == 0

    # Recovery on restart reconciles from durable Iceberg tables with ZERO new Kafka messages
    recovered = sp.reconcile_pending_from_journal(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
    )
    assert recovered == [hour_dt]
    assert {(r.event_hour.hour, r.page_title): r.view_count for r in spark.table(target_tbl).collect()} == {
        (18, "Crash_Recovered"): 777
    }
    assert spark.table(journal_tbl).collect()[0].stage == "hourly_reconciled"


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_p1_batch_silver_vs_stream_parity_on_shared_fixtures(spark_local, tmp_path):
    from processing.common.normalization import compute_source_version
    from processing.spark.jobs import silver_pageviews as silver
    from processing.spark.jobs import stream_pageviews as sp
    from tests.fixtures_data import (
        STANDARD_EXPECTED_AGGREGATES,
        STANDARD_RAW_LINES,
        write_raw_hour_gz,
    )

    stubs = {}
    for mod_name in ("boto3", "confluent_kafka"):
        if importlib.util.find_spec(mod_name) is None:
            mod = types.ModuleType(mod_name)
            if mod_name == "confluent_kafka":
                mod.Producer = object
            stubs[mod_name] = mod
    saved = {k: sys.modules.get(k) for k in stubs}
    sys.modules.update(stubs)
    try:
        rp = importlib.import_module("streaming.replay_producer")
    finally:
        for k, orig in saved.items():
            if orig is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = orig

    spark, _ = spark_local
    hour_dt = datetime(2026, 11, 16, 12, tzinfo=timezone.utc)
    raw_root = tmp_path / "shared_raw"
    gz_path = write_raw_hour_gz(raw_root, hour_dt, STANDARD_RAW_LINES)

    # 1. Batch Silver output
    silver_df, _, staged = silver.transform_raw_to_silver_with_metrics(spark, [f"file://{gz_path}"])
    try:
        batch_map = {
            (r.language, r.platform, r.page_title): r.view_count
            for r in silver_df.collect()
        }
    finally:
        staged.unpersist()
    assert batch_map == STANDARD_EXPECTED_AGGREGATES

    # 2. Stream output from the exact same raw gz file via replay_producer normalization
    class _MemS3:
        def get_object(self, Bucket, Key):
            return {"Body": gz_path.open("rb")}

    class _MemKafka:
        def __init__(self):
            self.payloads = []
            self._cbs = []

        def produce(self, topic, key, value, on_delivery=None):
            self._cbs.append(on_delivery)
            self.payloads.append(value.decode("utf-8"))

        def poll(self, timeout):
            return 0

        def flush(self, timeout=30.0):
            cbs = list(self._cbs)
            self._cbs.clear()
            for cb in cbs:
                if cb:
                    cb(None, object())
            return 0

    prod = _MemKafka()
    stats = rp.replay_hour(_MemS3(), prod, "bkt", "topic", hour_dt, rate_limit=0, max_events=0)
    assert stats["completion_delivered"] == 1

    target_tbl = "lakehouse.streaming.test_p1_parity_target"
    events_tbl = "lakehouse.streaming.test_p1_parity_events"
    completions_tbl = "lakehouse.streaming.test_p1_parity_completions"
    status_tbl = "lakehouse.streaming.test_p1_parity_status"
    journal_tbl = "lakehouse.streaming.test_p1_parity_journal"
    ckpt_dir = tmp_path / "ckpt_parity"
    input_dir = tmp_path / "stream_parity"
    input_dir.mkdir(parents=True, exist_ok=True)

    sp.validate_or_init_checkpoint_version(spark, str(ckpt_dir))
    sp.ensure_streaming_table(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
    )
    (input_dir / "replay.json").write_text("\n".join(prod.payloads) + "\n", encoding="utf-8")
    _run_file_stream_trigger(
        spark, input_dir, ckpt_dir, target_tbl, events_tbl, completions_tbl, status_tbl, journal_tbl
    )

    stream_map = {
        (r.language, r.platform, r.page_title): r.view_count
        for r in spark.table(target_tbl).collect()
    }
    assert stream_map == batch_map
    assert compute_source_version("sha256:" + "0" * 64) == "sha256:" + "0" * 12


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_p3_stream_aggregates_manifest_and_empty_correction(spark_local, tmp_path):
    from processing.common.manifest import validate_stream_manifest
    from processing.spark.jobs import stream_pageviews as sp

    spark, _ = spark_local
    target_tbl = "lakehouse.streaming.test_p3_target"
    events_tbl = "lakehouse.streaming.test_p3_events"
    completions_tbl = "lakehouse.streaming.test_p3_completions"
    status_tbl = "lakehouse.streaming.test_p3_status"
    journal_tbl = "lakehouse.streaming.test_p3_journal"
    summary_tbl = "lakehouse.streaming.test_p3_hourly_summary"
    top_tbl = "lakehouse.streaming.test_p3_hourly_top"
    manifest_dir = tmp_path / "stream_manifests"
    ckpt_dir = tmp_path / "ckpt_p3"
    input_dir = tmp_path / "stream_p3"
    input_dir.mkdir(parents=True, exist_ok=True)

    sp.validate_or_init_checkpoint_version(spark, str(ckpt_dir))
    sp.ensure_streaming_table(
        spark,
        target_tbl,
        events_table_name=events_tbl,
        completions_table_name=completions_tbl,
        source_status_table_name=status_tbl,
        reconcile_journal_table_name=journal_tbl,
        hourly_summary_table=summary_tbl,
        hourly_top_table=top_tbl,
    )

    def _run_p3_trigger():
        from pyspark.sql import functions as F

        raw_s = (
            spark.readStream.schema(_streaming_json_schema())
            .json(str(input_dir))
            .withColumn(
                "record_type",
                F.coalesce(F.lower(F.trim(F.col("record_type"))), F.lit("data")),
            )
            .withColumn("event_hour", F.to_timestamp("event_hour"))
            .withColumn("source_emitted_at", F.to_timestamp("source_emitted_at"))
            .withColumn(
                "dedup_key",
                F.when(
                    F.col("record_type") == F.lit("completion"),
                    F.concat_ws(
                        "|",
                        F.lit("completion"),
                        F.date_format(F.col("event_hour"), "yyyy-MM-dd'T'HH:00:00'Z'"),
                        F.col("source_version"),
                        F.col("source_revision").cast("string"),
                    ),
                ).otherwise(F.col("line_id")),
            )
        )
        deduped = raw_s.withWatermark("event_hour", "2 hours").dropDuplicatesWithinWatermark(
            ["event_hour", "dedup_key"]
        )
        q = (
            deduped.writeStream.outputMode("append")
            .foreachBatch(
                sp.make_staged_upsert_writer(
                    target_tbl,
                    events_table_name=events_tbl,
                    completions_table_name=completions_tbl,
                    source_status_table_name=status_tbl,
                    reconcile_journal_table_name=journal_tbl,
                    hourly_summary_table=summary_tbl,
                    hourly_top_table=top_tbl,
                    stream_manifest_dir=str(manifest_dir),
                    session_id="p3-s1",
                    top_n=2,
                )
            )
            .option("checkpointLocation", str(ckpt_dir))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()

    d16, c16 = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:1111aaaa1111",
        1,
        [
            ("en", "desktop", "Top_One", 500),
            ("en", "mobile", "Top_One", 200),
            ("en", "desktop", "Top_Two", 300),
            ("en", "desktop", "Tail_Three", 50),
            ("vi", "mobile", "Trang_Chính", 400),
        ],
        "2026-11-16T16:05:00Z",
    )
    (input_dir / "b1.json").write_text(
        "\n".join(json.dumps(r) for r in [*d16, c16]) + "\n", encoding="utf-8"
    )
    _run_p3_trigger()

    sum_rows = {(r.language): (r.total_views, r.desktop_views, r.mobile_views, r.page_count) for r in spark.table(summary_tbl).collect()}
    assert sum_rows == {"en": (1050, 850, 200, 3), "vi": (400, 0, 400, 1)}

    # top_n=2 keeps Top_One (700) & Top_Two (300), drops Tail_Three (50)
    top_en = [(r.hourly_rank, r.page_title, r.hourly_views) for r in spark.table(top_tbl).filter("language = 'en'").orderBy("hourly_rank").collect()]
    assert top_en == [(1, "Top_One", 700), (2, "Top_Two", 300)]

    latest_m = json.loads((manifest_dir / "latest.json").read_text(encoding="utf-8"))
    validate_stream_manifest(latest_m, expected_session_id="p3-s1")
    assert latest_m["source_mode"] == "stream"
    assert latest_m["publication_status"] == "provisional"
    assert (manifest_dir / f"{latest_m['run_id']}.json").exists()

    # Empty valid correction rev=2 clears serving tables for 16:00Z and commits updated manifest
    _, c16_empty = _make_streaming_rows_and_completion(
        "2026-11-16T16:00:00Z",
        "sha256:2222bbbb2222",
        2,
        [],
        "2026-11-16T16:15:00Z",
    )
    (input_dir / "b2_empty.json").write_text(json.dumps(c16_empty) + "\n", encoding="utf-8")
    _run_p3_trigger()

    assert spark.table(summary_tbl).count() == 0
    assert spark.table(top_tbl).count() == 0
    latest_m2 = json.loads((manifest_dir / "latest.json").read_text(encoding="utf-8"))
    validate_stream_manifest(latest_m2, expected_session_id="p3-s1")
    assert latest_m2["tables"]["hourly_traffic_summary"]["snapshot_id"] != latest_m["tables"]["hourly_traffic_summary"]["snapshot_id"]


def test_silver_counts_corrupt_raw_rows(spark_local, tmp_path):
    from processing.spark.jobs import silver_pageviews as silver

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
    from pyspark.sql import types as T
    from processing.spark.jobs import gold_attention_metrics as gold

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
    assert row.peak_hourly_views == 300


def test_gold_causal_burst_classification_matches_chunked_vs_full_run_across_midnight(spark_local):
    from pyspark.sql import types as T
    from processing.spark.jobs import gold_attention_metrics as gold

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
    base_start = datetime(2026, 11, 9, 10, tzinfo=timezone.utc)
    for i in range(34):
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", 10))
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Gap_Event", 10))

    # Ramp burst views geometrically so z_score remains >= 3.0 across all 26 hours inside
    # a 48h trailing window (a flat plateau drops below z=3.0 after ~4 hours once burst rows
    # enter the trailing std calculation).
    burst_start = datetime(2026, 11, 10, 20, tzinfo=timezone.utc)
    for i in range(26):
        rows.append((burst_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", int(5000 * (1.35 ** i))))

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

    # Spark .collect() returns naive UTC datetimes under spark.sql.session.timeZone=UTC.
    by_key = {
        (
            r.page_title,
            r.event_hour.replace(tzinfo=timezone.utc) if r.event_hour.tzinfo is None else r.event_hour,
        ): r
        for r in full_run.collect()
    }
    assert by_key[("Midnight_Event", datetime(2026, 11, 11, 19, tzinfo=timezone.utc))].attention_type == "sustained"
    gap_row = by_key[("Gap_Event", datetime(2026, 11, 11, 0, tzinfo=timezone.utc))]
    assert gap_row.burst_duration_hours == 3
    assert gap_row.burst_active_hours == 2


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_e02_storage_layout_benchmark_pruning_stats(spark_local, tmp_path):
    from processing.spark.jobs import benchmark_storage_layout as bench
    from processing.spark.jobs import silver_pageviews as silver

    spark, _ = spark_local

    day_lang_tbl = "lakehouse.silver.bench_day_lang"
    day_only_tbl = "lakehouse.silver.bench_day_only"
    silver.ensure_silver_table(spark, table_name=day_lang_tbl, partition_layout="day_lang")
    silver.ensure_silver_table(spark, table_name=day_only_tbl, partition_layout="day_only")

    ts = datetime(2026, 11, 16, 10, tzinfo=timezone.utc)
    raw_root = tmp_path / "raw_e02"
    p0 = _write_raw_hour(
        raw_root,
        ts,
        [
            "en Main_Page 1200 0",
            "en.m Python_(programming_language) 400 0",
            "vi Trang_Ch%C3%ADnh 350 0",
        ],
    )
    df, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, [p0])
    assert quality["corrupt_rows"] == 0
    silver.write_silver_hours_atomically(df, day_lang_tbl, ts, ts)
    silver.write_silver_hours_atomically(df, day_only_tbl, ts, ts)
    staged.unpersist()

    r_lang = bench.benchmark_layout(
        spark,
        "day_lang",
        day_lang_tbl,
        "2026-11-16 00:00:00",
        "2026-11-17 00:00:00",
        runs=2,
        write_seconds=1.5,
    )
    r_only = bench.benchmark_layout(
        spark,
        "day_only",
        day_only_tbl,
        "2026-11-16 00:00:00",
        "2026-11-17 00:00:00",
        runs=2,
        write_seconds=1.1,
    )

    assert r_lang["file_count"] == 2
    assert r_lang["vi_pruned_files"] == 1
    assert 0.0 < r_lang["pruned_bytes_saved_pct"] < 100.0
    assert r_only["file_count"] == 1
    assert r_only["vi_pruned_files"] == 1
    assert r_only["pruned_bytes_saved_pct"] == 0.0
    assert len(r_lang["q1_vi_samples_ms"]) == 2


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_benchmark_compute_optimization_aqe_and_partitions_equivalence(spark_local, tmp_path):
    from processing.spark.jobs import benchmark_compute_optimization as opt
    from processing.spark.jobs import silver_pageviews as silver

    spark, _ = spark_local
    tbl = "lakehouse.silver.opt_bench_silver"
    silver.ensure_silver_table(spark, table_name=tbl, partition_layout="day_lang")

    ts = datetime(2026, 11, 16, 10, tzinfo=timezone.utc)
    raw_root = tmp_path / "raw_opt"
    p0 = _write_raw_hour(
        raw_root,
        ts,
        [
            "en Main_Page 1200 0",
            "en Python_(programming_language) 600 0",
            "vi Trang_Ch%C3%ADnh 350 0",
            "vi Vi%E1%BB%87t_Nam 500 0",
        ],
    )
    df, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, [p0])
    assert quality["corrupt_rows"] == 0
    silver.write_silver_hours_atomically(df, tbl, ts, ts)
    staged.unpersist()

    payload = opt.run_optimization_matrix(
        spark,
        table_name=tbl,
        start_ts="2026-11-16 00:00:00",
        end_ts="2026-11-17 00:00:00",
        partitions=[2, 4],
        runs=2,
    )
    assert payload["all_checksums_match"] is True
    assert payload["baseline_row_count"] == 4
    assert len(payload["configs"]) == 4

    out_json = tmp_path / "opt.json"
    out_csv = tmp_path / "opt.csv"
    opt.write_outputs(payload, str(out_json), str(out_csv))
    assert out_json.exists() and out_csv.exists()
    assert len(json.loads(out_json.read_text(encoding="utf-8"))["configs"]) == 4


@pytest.mark.skipif(not _has_iceberg_jar(), reason="Requires Iceberg Spark runtime JAR (run inside wiki-obs-spark)")
def test_gold_certify_only_publishes_full_range_manifest_without_recompute(spark_local, tmp_path):
    from datetime import date
    from pyspark.sql import functions as F
    from processing.spark.jobs import gold_attention_metrics as gold
    from processing.spark.jobs import silver_pageviews as silver

    spark, warehouse_uri = spark_local
    silver_tbl = "lakehouse.silver.pageviews_hourly"
    silver.ensure_silver_table(spark, table_name=silver_tbl, partition_layout="day_lang")
    gold.ensure_gold_tables(spark)

    # Seed 24 UTC hours for 2026-11-01
    day = date(2026, 11, 1)
    raw_root = tmp_path / "raw_cert"
    paths = [
        _write_raw_hour(raw_root, datetime(2026, 11, 1, h, tzinfo=timezone.utc), ["en Main_Page 10 0"])
        for h in range(24)
    ]
    df, quality, staged = silver.transform_raw_to_silver_with_metrics(spark, paths)
    assert quality["corrupt_rows"] == 0
    silver.write_silver_hours_atomically(
        df, silver_tbl, datetime(2026, 11, 1, 0, tzinfo=timezone.utc), datetime(2026, 11, 1, 23, tzinfo=timezone.utc)
    )
    staged.unpersist()

    # Build Gold in 2 half-day chunks so snapshots advance sequentially, then run --certify-only
    # Simulate written Gold tables covering the full day, then certify full range cleanly
    silver_full = spark.table(silver_tbl)
    cond = F.col("event_date") == F.lit(day)
    hourly_pages = gold.build_hourly_pages(silver_full, day, day)
    daily_df = gold.build_daily_aggregates(silver_full, day, day, hourly_pages=hourly_pages)
    summary_df, top_df = gold.build_hourly_aggregates(silver_full, day, day, top_k=10, hourly_pages=hourly_pages)
    bursts_df = gold.build_attention_bursts(silver_full, day, day, 168, 100, 3.0, 2.0, 24, 168)

    pins = {
        "pageviews_daily": gold.write_gold_table_with_fencing(spark, daily_df, gold.GOLD_TABLES["pageviews_daily"], cond, ("daily_rank",), "pre"),
        "hourly_traffic_summary": gold.write_gold_table_with_fencing(spark, summary_df, gold.GOLD_TABLES["hourly_traffic_summary"], cond, ("event_hour",), "pre"),
        "pageviews_hourly_top": gold.write_gold_table_with_fencing(spark, top_df, gold.GOLD_TABLES["pageviews_hourly_top"], cond, ("event_hour", "hourly_rank"), "pre"),
        "attention_bursts": gold.write_gold_table_with_fencing(spark, bursts_df, gold.GOLD_TABLES["attention_bursts"], cond, ("z_score",), "pre"),
    }

    coverage = gold.collect_silver_coverage(
        spark, silver_full, day, day, "", datetime(2026, 11, 1, 23, tzinfo=timezone.utc)
    )
    assert coverage["available_hours"] == 24
    assert coverage["coverage_status"] == "complete"
    cert_snaps = {k: gold.get_latest_snapshot_id(spark, v) for k, v in gold.GOLD_TABLES.items()}
    assert cert_snaps == pins
    metrics = gold.validate_gold_invariants(spark, cond, snapshot_ids=cert_snaps)
    out_manifest = tmp_path / "cert_gold.json"
    manifest = gold.publish_gold_manifest(
        spark,
        run_id="gold-cert-test",
        catalog_type="hadoop",
        warehouse_root=f"file://{warehouse_uri}",
        manifest_prefix="manifests/gold",
        start_date=day,
        end_date=day,
        table_metrics=metrics,
        manifest_out=str(out_manifest),
        snapshot_ids=cert_snaps,
        coverage=coverage,
    )
    assert manifest["expected_hours"] == 24
    assert manifest["available_hours"] == 24
    assert manifest["publication_status"] == "final"
    assert all(manifest["tables"][k]["snapshot_id"] > 0 for k in gold.GOLD_TABLES)
