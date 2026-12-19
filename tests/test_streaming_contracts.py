from __future__ import annotations

import ast
from datetime import datetime, timezone
import gzip
import importlib
import io
import json
from pathlib import Path
import sys
import types

import pytest

from processing.common.normalization import (
    EMPTY_CANONICAL_CHECKSUM,
    SourceChecksumAccumulator,
    build_versioned_line_id,
    canonical_event_hash_hex,
    compute_source_version,
    normalize_raw_pageview_line,
    safe_url_decode,
    xor_hex_digests,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _import_with_stubs(module_name: str, stubs: dict[str, types.ModuleType]):
    saved: dict[str, types.ModuleType | None] = {}
    for name, mod in stubs.items():
        saved[name] = sys.modules.get(name)
        if name not in sys.modules:
            sys.modules[name] = mod
    try:
        return importlib.import_module(module_name)
    finally:
        for name, orig in saved.items():
            if orig is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = orig


def _make_pyspark_stubs() -> dict[str, types.ModuleType]:
    fake_pyspark = types.ModuleType("pyspark")
    fake_sql = types.ModuleType("pyspark.sql")
    fake_streaming = types.ModuleType("pyspark.sql.streaming")

    class _StreamingQueryListener:
        pass

    fake_streaming.StreamingQueryListener = _StreamingQueryListener
    fake_sql.DataFrame = object
    fake_sql.SparkSession = object
    fake_sql.Window = object
    fake_sql.functions = object
    fake_sql.types = object
    fake_sql.streaming = fake_streaming
    fake_pyspark.sql = fake_sql
    return {
        "pyspark": fake_pyspark,
        "pyspark.sql": fake_sql,
        "pyspark.sql.streaming": fake_streaming,
    }


def _import_replay_producer():
    """Import streaming.replay_producer even if confluent_kafka/boto3 aren't installed on host."""
    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = object
    return _import_with_stubs("streaming.replay_producer", {"confluent_kafka": fake_ck})


def _import_recovery_evaluator():
    """Import evaluate_recovery_assertions without requiring PySpark installed on host."""
    mod = _import_with_stubs("processing.spark.jobs.verify_streaming_recovery", _make_pyspark_stubs())
    return mod.evaluate_recovery_assertions


def _import_stream_pageviews():
    """Import stream_pageviews without requiring PySpark installed on host."""
    return _import_with_stubs("processing.spark.jobs.stream_pageviews", _make_pyspark_stubs())


def test_shared_normalization_contract_parity():
    rp = _import_replay_producer()

    assert normalize_raw_pageview_line(b"en.m Robert_Pattinson 221400 0\n") == (
        "en",
        "mobile",
        "Robert_Pattinson",
        221400,
    )
    assert normalize_raw_pageview_line(b"vi L%C3%AA_Qu%E1%BB%91c_Phong 6094 0\n") == (
        "vi",
        "desktop",
        "Lê_Quốc_Phong",
        6094,
    )
    assert safe_url_decode("C++") == "C++"
    assert safe_url_decode("100%_Pure") == "100%_Pure"

    excluded_lines = [
        b"fr Paris 812 0\n",
        b"en Special:Search 45100 0\n",
        b"vi \xc4\x90\xe1\xba\xb7c_bi\xe1\xbb\x87t:T\xc3\xacm_ki\xe1\xba\xbfm 120 0\n",
        b"vi Th%E1%BB%83_lo%E1%BA%A1i:Khoa_h%E1%BB%8Dc 45 0\n",
        b"en - 999 0\n",
        b"en Zero_Views 0 0\n",
        b"en Bad_Int not_a_number 0\n",
        b"malformed_single_token\n",
    ]
    for raw in excluded_lines:
        assert normalize_raw_pageview_line(raw) is None
        assert rp.parse_pageview_line(raw, "2026-11-16T16:00:00Z", line_no=1) is None

    ev = rp.parse_pageview_line(
        b"vi.m L%C3%AA_Qu%E1%BB%91c_Phong 6094 0\n",
        "2026-11-16T16:00:00Z",
        line_no=42,
    )
    assert ev is not None
    assert ev["language"] == "vi"
    assert ev["platform"] == "mobile"
    assert ev["page_title"] == "Lê_Quốc_Phong"
    assert ev["view_count"] == 6094
    assert ev["line_id"] == "2026-11-16T16:00:00Z:42"


class _FakeS3Gz:
    def __init__(self, text: str) -> None:
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
            gz.write(text.encode("utf-8"))
        self._payload = buf.getvalue()

    def get_object(self, Bucket: str, Key: str):
        return {"Body": io.BytesIO(self._payload)}


class _FakeKafkaProducer:
    def __init__(self, fail_on: int | None = None, flush_remaining: int = 0) -> None:
        self.fail_on = fail_on
        self.flush_remaining = flush_remaining
        self._callbacks = []
        self._total_produced = 0
        self.messages: list[dict] = []
        self.flush_calls: list[int] = []

    def produce(self, topic, key, value, on_delivery=None):
        self._callbacks.append((self._total_produced, on_delivery))
        self._total_produced += 1
        self.messages.append(json.loads(value.decode("utf-8")))

    def poll(self, timeout):
        return 0

    def flush(self, timeout=30.0):
        batch = list(self._callbacks)
        self._callbacks.clear()
        self.flush_calls.append(len(batch))
        cutoff = max(0, len(batch) - self.flush_remaining)
        for pos, (global_idx, cb) in enumerate(batch):
            if cb is None:
                continue
            if self.fail_on is not None and global_idx == self.fail_on:
                cb("BROKER_DISCONNECTED", None)
            elif pos < cutoff:
                cb(None, object())
        return self.flush_remaining


def test_replay_producer_verifies_delivery_and_fails_on_broker_or_flush_error():
    rp = _import_replay_producer()
    ts = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)
    s3 = _FakeS3Gz("en Page_A 10 0\nen.m Page_B 20 0\n")

    ok_prod = _FakeKafkaProducer()
    stats = rp.replay_hour(
        s3, ok_prod, "bkt", "topic", ts, rate_limit=0, max_events=0, source_revision=2
    )
    assert stats["enqueued"] == 2
    assert stats["delivered"] == 2
    assert stats["failed"] == 0
    assert stats["pending_after_flush"] == 0
    assert stats["completion_delivered"] == 1
    assert stats["expected_record_count"] == 2
    assert stats["expected_total_views"] == 30
    assert stats["source_revision"] == 2
    assert stats["coverage_scope"] == "full"
    # Data flush happens before completion message is even produced.
    assert ok_prod.flush_calls == [2, 1]
    assert [m["record_type"] for m in ok_prod.messages] == ["data", "data", "completion"]
    comp = ok_prod.messages[-1]
    assert comp["expected_record_count"] == 2
    assert comp["expected_total_views"] == 30
    assert comp["canonical_checksum"] == stats["canonical_checksum"]
    assert comp["source_revision"] == 2
    assert comp["coverage_scope"] == "full"

    # Data delivery error aborts BEFORE completion is produced
    err_prod = _FakeKafkaProducer(fail_on=1)
    with pytest.raises(RuntimeError, match="Kafka delivery incomplete"):
        rp.replay_hour(s3, err_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)
    assert len(err_prod.messages) == 2

    # Completion delivery error fails explicitly
    comp_err_prod = _FakeKafkaProducer(fail_on=2)
    with pytest.raises(RuntimeError, match="Kafka completion delivery incomplete"):
        rp.replay_hour(s3, comp_err_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)

    timeout_prod = _FakeKafkaProducer(flush_remaining=1)
    with pytest.raises(RuntimeError, match="Kafka delivery incomplete"):
        rp.replay_hour(s3, timeout_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)


def test_replay_producer_empty_hour_and_subset_scope():
    rp = _import_replay_producer()
    ts = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)

    # All-excluded hour emits a valid empty completion marker
    empty_s3 = _FakeS3Gz("en Special:Search 100 0\n")
    empty_prod = _FakeKafkaProducer()
    empty_stats = rp.replay_hour(empty_s3, empty_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)
    assert empty_stats["enqueued"] == 0
    assert empty_stats["completion_delivered"] == 1
    assert empty_stats["canonical_checksum"] == EMPTY_CANONICAL_CHECKSUM
    assert len(empty_prod.messages) == 1
    assert empty_prod.messages[0]["record_type"] == "completion"
    assert empty_prod.messages[0]["expected_record_count"] == 0
    assert empty_prod.messages[0]["expected_total_views"] == 0

    # --max-events > 0 marks coverage_scope as subset
    full_s3 = _FakeS3Gz("en Page_A 10 0\nen.m Page_B 20 0\n")
    sub_prod = _FakeKafkaProducer()
    sub_stats = rp.replay_hour(full_s3, sub_prod, "bkt", "topic", ts, rate_limit=0, max_events=1)
    assert sub_stats["coverage_scope"] == "subset"
    assert sub_prod.messages[0]["coverage_scope"] == "subset"
    assert sub_prod.messages[-1]["coverage_scope"] == "subset"
    assert sub_prod.messages[-1]["max_events"] == 1


def test_source_checksum_accumulator_order_independent_parity():
    acc_fwd = SourceChecksumAccumulator()
    acc_rev = SourceChecksumAccumulator()
    rows = [
        ("2026-11-16T16:00:00Z", "sha256:111111111111", "2026-11-16T16:00:00Z|sha256:111111111111|1", "en", "desktop", "Main_Page", 120),
        ("2026-11-16T16:00:00Z", "sha256:111111111111", "2026-11-16T16:00:00Z|sha256:111111111111|2", "vi", "mobile", "Lê_Quốc_Phong", 45),
    ]
    for r in rows:
        acc_fwd.add(*r)
    for r in reversed(rows):
        acc_rev.add(*r)
    assert acc_fwd.canonical_checksum == acc_rev.canonical_checksum
    assert acc_fwd.record_count == 2
    assert acc_fwd.total_views == 165
    assert xor_hex_digests([canonical_event_hash_hex(*r) for r in rows]) == acc_fwd.canonical_checksum
    assert xor_hex_digests([]) == EMPTY_CANONICAL_CHECKSUM


def test_verify_streaming_recovery_fails_on_drop_or_double_count():
    evaluate = _import_recovery_evaluator()

    base_stats = {
        "total_rows": 50000,
        "distinct_keys": 50000,
        "total_views": 577340,
        "distinct_hours": 1,
    }
    assert (
        evaluate(
            base_stats,
            offset_ids=[0, 1, 2],
            commit_ids=[0, 1, 2],
            expected_keys=50000,
            expected_total_views=577340,
            expected_distinct_hours=1,
        )
        == []
    )

    dropped = {**base_stats, "total_views": 577339}
    failures = evaluate(
        dropped,
        offset_ids=[0, 1, 2],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("total_views mismatch" in f for f in failures)

    doubled = {**base_stats, "total_views": 577340 * 2}
    failures_dup_views = evaluate(
        doubled,
        offset_ids=[0, 1, 2],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("total_views mismatch" in f for f in failures_dup_views)

    failures_ckpt = evaluate(
        base_stats,
        offset_ids=[0, 1, 2, 3],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("offsets != commits" in f for f in failures_ckpt)


# ---------------------------------------------------------------------------
# T6: Streaming topology, source_version / line_id, reconciliation & T2 checks
# ---------------------------------------------------------------------------


def test_t6_stream_pageviews_topology_avoids_chained_stateful_update_mode():
    src_path = REPO_ROOT / "processing/spark/jobs/stream_pageviews.py"
    source = src_path.read_text(encoding="utf-8")
    tree = ast.parse(source)

    # 1. Must NOT use outputMode("update") or chain dropDuplicatesWithinWatermark with groupBy().sum() in streaming query
    main_fn = next(
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main"
    )
    assert "return run_stream(" in ast.get_source_segment(source, main_fn)
    stream_fn = next(
        node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "run_stream"
    )
    main_src = ast.get_source_segment(source, stream_fn) or ""
    assert 'outputMode("update")' not in main_src
    assert 'outputMode("append")' in main_src
    assert "dropDuplicatesWithinWatermark" in main_src
    assert ".groupBy(" not in main_src
    assert "make_staged_upsert_writer" in main_src

    # 2. Must coalesce non-null source_version, source_emitted_at, and line_id / dedup_key before dedup & MERGE INTO
    assert 'coalesce(' in main_src
    assert 'lit("legacy-unknown")' in main_src
    assert "pageview_events" in source
    assert "MERGE INTO {events_table_name}" in source
    assert "MERGE INTO {table_name}" in source
    assert "WHEN NOT MATCHED BY SOURCE" in source


def test_t6_replay_producer_deterministic_source_version_and_reordered_corrections():
    rp = _import_replay_producer()
    ts = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)

    # Identical gzipped payload -> identical sha256:<12hex> source_version & line_ids
    raw_v1 = "en Page_A 10 0\nen.m Page_B 20 0\n"
    s3_v1_a = _FakeS3Gz(raw_v1)
    s3_v1_b = _FakeS3Gz(raw_v1)

    p_a = _FakeKafkaProducer()
    p_b = _FakeKafkaProducer()
    rp.replay_hour(s3_v1_a, p_a, "bkt", "topic", ts, rate_limit=0, max_events=0)
    rp.replay_hour(s3_v1_b, p_b, "bkt", "topic", ts, rate_limit=0, max_events=0)

    data_a = [m for m in p_a.messages if m["record_type"] == "data"]
    data_b = [m for m in p_b.messages if m["record_type"] == "data"]
    assert len(data_a) == 2
    sv_a = data_a[0]["source_version"]
    assert sv_a.startswith("sha256:") and len(sv_a) == len("sha256:") + 12
    assert sv_a == data_b[0]["source_version"]
    assert [m["line_id"] for m in data_a] == [m["line_id"] for m in data_b]
    assert data_a[0]["line_id"] == build_versioned_line_id("2026-11-16T16:00:00Z", sv_a, 1)
    # Monotonic source_emitted_at across replays
    assert data_b[0]["source_emitted_at"] > data_a[0]["source_emitted_at"]

    # Reordered / corrected hourly file -> distinct source_version and distinct line_ids!
    raw_v2_reordered = "en.m Page_B 20 0\nen Page_A 99 0\n"
    s3_v2 = _FakeS3Gz(raw_v2_reordered)
    p_v2 = _FakeKafkaProducer()
    rp.replay_hour(s3_v2, p_v2, "bkt", "topic", ts, rate_limit=0, max_events=0)

    data_v2 = [m for m in p_v2.messages if m["record_type"] == "data"]
    sv_v2 = data_v2[0]["source_version"]
    assert sv_v2 != sv_a
    assert {m["line_id"] for m in data_v2}.isdisjoint({m["line_id"] for m in data_a})
    assert compute_source_version("sha256:" + "A" * 64) == "sha256:" + "a" * 12


def test_t6_verify_streaming_recovery_validates_events_reconciliation():
    evaluate = _import_recovery_evaluator()
    base_stats = {
        "total_rows": 100,
        "distinct_keys": 100,
        "total_views": 5000,
        "distinct_hours": 1,
    }

    assert (
        evaluate(
            base_stats,
            offset_ids=[0, 1],
            commit_ids=[0, 1],
            expected_keys=100,
            expected_total_views=5000,
            events_reconciliation={
                "events_table": "lakehouse.streaming.pageview_events",
                "events_distinct_keys": 100,
                "events_total_views": 5000,
                "mismatched_keys": 0,
            },
        )
        == []
    )

    bad_recon = evaluate(
        base_stats,
        offset_ids=[0, 1],
        commit_ids=[0, 1],
        expected_keys=100,
        expected_total_views=5000,
        events_reconciliation={
            "events_table": "lakehouse.streaming.pageview_events",
            "events_distinct_keys": 99,
            "events_total_views": 4900,
            "mismatched_keys": 2,
        },
    )
    assert any("mismatched_keys" in f or "reconciliation mismatch" in f for f in bad_recon)
    assert any("events_table total_views mismatch" in f for f in bad_recon)
    assert any("events_table distinct_keys mismatch" in f for f in bad_recon)


class _FakeField:
    def __init__(self, name: str, type_str: str):
        self.name = name
        self.dataType = types.SimpleNamespace(simpleString=lambda: type_str)


class _FakeStreamSpark:
    def __init__(self, existing_tables: dict[str, list[_FakeField]] | None = None):
        self.existing_tables = existing_tables or {}
        self.sqls: list[str] = []

    @property
    def catalog(self):
        tables = self.existing_tables
        return types.SimpleNamespace(tableExists=lambda name: name in tables)

    def table(self, name: str):
        return types.SimpleNamespace(schema=types.SimpleNamespace(fields=self.existing_tables[name]))

    def sql(self, query: str):
        self.sqls.append(" ".join(query.split()))
        return types.SimpleNamespace(collect=lambda: [])

    def stop(self):
        pass


def test_t2_ensure_streaming_table_rejects_incompatible_types_and_migrates_legacy():
    sp = _import_stream_pageviews()

    # 1. Incompatible column type (event_hour as string, view_count as string) -> rejected BEFORE any CREATE/ALTER
    bad_spark = _FakeStreamSpark(
        {
            "lakehouse.streaming.pageviews_hourly": [
                _FakeField("event_hour", "string"),
                _FakeField("language", "string"),
                _FakeField("page_title", "string"),
                _FakeField("view_count", "bigint"),
            ]
        }
    )
    with pytest.raises(sp.IncompatibleStreamingSchemaError, match="event_hour"):
        sp.ensure_streaming_table(bad_spark, "lakehouse.streaming.pageviews_hourly")
    # Only CREATE NAMESPACE IF NOT EXISTS before validation; zero table mutations
    assert not any("ALTER TABLE" in s or "CREATE TABLE" in s for s in bad_spark.sqls)

    # 2. Missing mandatory key column -> rejected before mutation
    missing_key_spark = _FakeStreamSpark(
        {
            "lakehouse.streaming.pageviews_hourly": [
                _FakeField("event_hour", "timestamp"),
                _FakeField("language", "string"),
                _FakeField("view_count", "bigint"),
            ]
        }
    )
    with pytest.raises(sp.IncompatibleStreamingSchemaError, match="page_title"):
        sp.ensure_streaming_table(missing_key_spark, "lakehouse.streaming.pageviews_hourly")
    assert not any("ALTER TABLE" in s or "CREATE TABLE" in s for s in missing_key_spark.sqls)

    # 3. Legacy table missing `platform` (and `batch_id`/`updated_at`) -> safely evolves & backfills 'unknown'
    legacy_spark = _FakeStreamSpark(
        {
            "lakehouse.streaming.pageviews_hourly": [
                _FakeField("event_hour", "timestamp"),
                _FakeField("language", "string"),
                _FakeField("page_title", "string"),
                _FakeField("view_count", "bigint"),
            ]
        }
    )
    sp.ensure_streaming_table(
        legacy_spark,
        "lakehouse.streaming.pageviews_hourly",
        events_table_name="lakehouse.streaming.pageview_events",
    )
    assert any(
        "ALTER TABLE lakehouse.streaming.pageviews_hourly ADD COLUMNS (platform STRING)" in s
        for s in legacy_spark.sqls
    )
    assert any(
        "UPDATE lakehouse.streaming.pageviews_hourly SET platform = 'unknown' WHERE platform IS NULL" in s
        for s in legacy_spark.sqls
    )
    assert any(
        "CREATE TABLE IF NOT EXISTS lakehouse.streaming.pageview_events" in s
        for s in legacy_spark.sqls
    )


def test_t2_checkpoint_version_guard_aborts_with_exit_2_on_legacy_or_mismatch(tmp_path, monkeypatch):
    sp = _import_stream_pageviews()
    assert sp.STREAM_CHECKPOINT_VERSION == 2

    # 1. Clean checkpoint initializes version 2 metadata
    clean_dir = tmp_path / "ckpt_clean"
    dec = sp.validate_or_init_checkpoint_version(None, str(clean_dir))
    assert dec == {"action": "init", "checkpoint_version": 2}
    meta_file = clean_dir / sp.CHECKPOINT_VERSION_FILENAME
    assert json.loads(meta_file.read_text(encoding="utf-8"))["checkpoint_version"] == 2

    # Reuse matching v2 checkpoint succeeds
    assert sp.validate_or_init_checkpoint_version(None, str(clean_dir)) == {
        "action": "reuse",
        "checkpoint_version": 2,
    }

    # 2. Legacy unversioned checkpoint (has offsets/ without version file) -> IncompatibleCheckpointError
    legacy_dir = tmp_path / "ckpt_legacy"
    (legacy_dir / "offsets").mkdir(parents=True)
    with pytest.raises(sp.IncompatibleCheckpointError, match="Legacy unversioned checkpoint"):
        sp.validate_or_init_checkpoint_version(None, str(legacy_dir))

    # 3. Mismatched version checkpoint -> IncompatibleCheckpointError
    v1_dir = tmp_path / "ckpt_v1"
    v1_dir.mkdir(parents=True)
    (v1_dir / sp.CHECKPOINT_VERSION_FILENAME).write_text(
        json.dumps({"checkpoint_version": 1}), encoding="utf-8"
    )
    with pytest.raises(sp.IncompatibleCheckpointError, match="mismatch"):
        sp.validate_or_init_checkpoint_version(None, str(v1_dir))

    # 4. End-to-end stream_pageviews.main exits with code 2 on legacy/mismatched checkpoint
    monkeypatch.setattr(sp, "create_spark_session", lambda **kw: _FakeStreamSpark())
    monkeypatch.setattr(
        sp,
        "validate_or_init_checkpoint_version",
        lambda spark, path: (_ for _ in ()).throw(sp.IncompatibleCheckpointError("legacy v1")),
    )
    rc = sp.main(["--bucket", "bkt", "--checkpoint-name", "legacy"])
    assert rc == 2


def test_e05_worker_durable_rdd_checkpoint_materialization_and_dir_setup(monkeypatch):
    sp = _import_stream_pageviews()
    calls: list[tuple[str, bool]] = []

    class _FakeBatchDF:
        def checkpoint(self, eager: bool = True):
            calls.append(("checkpoint", eager))
            return "durable"

        def localCheckpoint(self, eager: bool = True):
            calls.append(("localCheckpoint", eager))
            return "local"

    class _ScWithDir:
        def getCheckpointDir(self):
            return "s3a://bkt/checkpoints/stream_pageviews/run1/rdd_checkpoints"

    class _ScWithoutDir:
        def getCheckpointDir(self):
            return ""

    assert sp._materialize_microbatch(_FakeBatchDF(), types.SimpleNamespace(sparkContext=_ScWithDir())) == "durable"
    assert sp._materialize_microbatch(_FakeBatchDF(), types.SimpleNamespace(sparkContext=_ScWithoutDir())) == "local"
    assert calls == [("checkpoint", True), ("localCheckpoint", True)]

    # Verify run_stream configures durable RDD checkpoint directory on sparkContext
    ckpt_dirs: list[str] = []

    class _FakeSparkForStream(_FakeStreamSpark):
        def __init__(self):
            super().__init__()
            self.stopped = False
            self.sparkContext = types.SimpleNamespace(setCheckpointDir=lambda d: ckpt_dirs.append(d))
            self.streams = types.SimpleNamespace(addListener=lambda _l: None)
            self.readStream = types.SimpleNamespace(
                format=lambda _fmt: self._chain(),
            )

        def _chain(self):
            chain = types.SimpleNamespace()
            chain.option = lambda *a, **kw: chain
            chain.load = lambda: (_ for _ in ()).throw(RuntimeError("stop-before-query"))
            return chain

        def stop(self):
            self.stopped = True

    fake_spark = _FakeSparkForStream()
    monkeypatch.setattr(sp, "validate_or_init_checkpoint_version", lambda *a, **kw: {"action": "init"})
    monkeypatch.setattr(sp, "ensure_streaming_table", lambda *a, **kw: None)
    monkeypatch.setattr(sp, "reconcile_pending_from_journal", lambda *a, **kw: [])
    monkeypatch.setattr(sp, "MetricsListener", lambda: object())
    monkeypatch.setattr(
        sp,
        "T",
        types.SimpleNamespace(
            StructType=lambda fields: fields,
            StructField=lambda *a, **kw: a,
            StringType=lambda: "str",
            LongType=lambda: "long",
        ),
    )

    args = sp.parse_args(["--bucket", "bkt", "--checkpoint-name", "c1"])
    with pytest.raises(RuntimeError, match="stop-before-query"):
        sp.run_stream(fake_spark, args, "s3a://bkt/checkpoints/stream_pageviews/c1", "s1", "s3a://bkt/wh/manifests/stream/s1")
    assert ckpt_dirs == ["s3a://bkt/checkpoints/stream_pageviews/c1/rdd_checkpoints"]
