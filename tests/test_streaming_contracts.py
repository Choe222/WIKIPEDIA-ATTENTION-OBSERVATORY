from __future__ import annotations

import ast
from datetime import datetime, timezone
import gzip
import importlib
import io
import logging
from pathlib import Path
import sys
import types
from unittest.mock import patch

import pytest

from processing.common.normalization import (
    normalize_raw_pageview_line,
    safe_url_decode,
)


def _import_replay_producer():
    """Import streaming.replay_producer even if confluent_kafka/boto3 aren't installed on host."""
    if "confluent_kafka" not in sys.modules:
        fake_ck = types.ModuleType("confluent_kafka")
        fake_ck.Producer = object
        sys.modules["confluent_kafka"] = fake_ck
    return importlib.import_module("streaming.replay_producer")


def _import_recovery_evaluator():
    """Import evaluate_recovery_assertions without requiring PySpark installed on host."""
    if "pyspark" not in sys.modules:
        fake_pyspark = types.ModuleType("pyspark")
        fake_sql = types.ModuleType("pyspark.sql")
        fake_sql.SparkSession = object
        fake_sql.functions = object
        sys.modules["pyspark"] = fake_pyspark
        sys.modules["pyspark.sql"] = fake_sql
    mod = importlib.import_module("processing.spark.jobs.verify_streaming_recovery")
    return mod.evaluate_recovery_assertions


def _import_stream_pageviews():
    """Import processing.spark.jobs.stream_pageviews with lightweight PySpark stubs if absent."""
    try:
        return importlib.import_module("processing.spark.jobs.stream_pageviews")
    except (ImportError, AttributeError):
        pass

    fake_pyspark = sys.modules.setdefault("pyspark", types.ModuleType("pyspark"))
    fake_sql = sys.modules.setdefault("pyspark.sql", types.ModuleType("pyspark.sql"))
    fake_sql.DataFrame = object
    fake_sql.SparkSession = object
    fake_sql.functions = getattr(fake_sql, "functions", types.SimpleNamespace())
    fake_sql.types = getattr(
        fake_sql,
        "types",
        types.SimpleNamespace(
            StructType=lambda fields: fields,
            StructField=lambda *a, **kw: (a, kw),
            StringType=lambda: "string",
            LongType=lambda: "long",
        ),
    )
    fake_pyspark.sql = fake_sql
    fake_streaming = sys.modules.setdefault(
        "pyspark.sql.streaming", types.ModuleType("pyspark.sql.streaming")
    )
    fake_streaming.StreamingQueryListener = object
    fake_sql.streaming = fake_streaming
    sys.modules.pop("processing.spark.jobs.stream_pageviews", None)
    return importlib.import_module("processing.spark.jobs.stream_pageviews")


def test_shared_normalization_contract_parity():
    rp = _import_replay_producer()

    # Allowed lines (UTF-8 decode, literal +, malformed % preserved, mobile/desktop split)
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
    assert safe_url_decode("100%_Pure") == "100%_Pure"  # malformed % escape left intact

    # Excluded lines must return None in BOTH shared helper and replay_producer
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

    # Valid event carries deterministic line_id and platform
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

    def produce(self, topic, key, value, on_delivery=None):
        self._callbacks.append(on_delivery)

    def poll(self, timeout):
        return 0

    def flush(self, timeout=30.0):
        for idx, cb in enumerate(self._callbacks):
            if cb is None:
                continue
            if self.fail_on is not None and idx == self.fail_on:
                cb("BROKER_DISCONNECTED", None)
            elif idx < len(self._callbacks) - self.flush_remaining:
                cb(None, object())
        return self.flush_remaining


def test_replay_producer_verifies_delivery_and_fails_on_broker_or_flush_error(caplog):
    rp = _import_replay_producer()
    ts = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)
    s3 = _FakeS3Gz("en Page_A 10 0\nen.m Page_B 20 0\n")

    # Happy path: all delivered and flush returns 0, emits REPLAY GROUND_TRUTH
    ok_prod = _FakeKafkaProducer()
    with caplog.at_level(logging.INFO):
        stats = rp.replay_hour(s3, ok_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)
    assert stats == {"enqueued": 2, "delivered": 2, "failed": 0, "pending_after_flush": 0}
    assert any(
        "REPLAY GROUND_TRUTH hour=2026-11-16T16:00:00Z distinct_keys=2 total_views=30" in rec.message
        for rec in caplog.records
    )

    # Broker callback error -> MUST raise RuntimeError
    err_prod = _FakeKafkaProducer(fail_on=1)
    with pytest.raises(RuntimeError, match="Kafka delivery incomplete"):
        rp.replay_hour(s3, err_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)

    # Flush timeout leaving undelivered messages -> MUST raise RuntimeError
    timeout_prod = _FakeKafkaProducer(flush_remaining=1)
    with pytest.raises(RuntimeError, match="Kafka delivery incomplete"):
        rp.replay_hour(s3, timeout_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)


def test_verify_streaming_recovery_fails_on_drop_or_double_count():
    evaluate = _import_recovery_evaluator()

    base_stats = {
        "total_rows": 50000,
        "distinct_keys": 50000,
        "total_views": 577340,
        "distinct_hours": 1,
    }
    # Exact match passes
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

    # Dropped 1 view -> MUST fail
    dropped = {**base_stats, "total_views": 577339}
    failures = evaluate(
        dropped,
        offset_ids=[0, 1, 2],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("total_views mismatch" in f for f in failures)

    # Double-counted source replay -> MUST fail even when duplicate_keys == 0!
    doubled = {**base_stats, "total_views": 577340 * 2}
    failures_dup_views = evaluate(
        doubled,
        offset_ids=[0, 1, 2],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("total_views mismatch" in f for f in failures_dup_views)

    # Uncommitted offset -> MUST fail
    failures_ckpt = evaluate(
        base_stats,
        offset_ids=[0, 1, 2, 3],
        commit_ids=[0, 1, 2],
        expected_keys=50000,
        expected_total_views=577340,
    )
    assert any("offsets != commits" in f for f in failures_ckpt)


class _Expr:
    def __init__(self, name: str) -> None:
        self.name = name

    def alias(self, _alias: str):
        return self

    def cast(self, _dtype: str):
        return self

    def isNotNull(self):
        return self

    def __gt__(self, _other):
        return self

    def __eq__(self, _other):
        return self

    def __ge__(self, _other):
        return self

    def __and__(self, _other):
        return self


class _FakeDedupStreamDF:
    def __init__(self, calls: list[tuple[str, object]]) -> None:
        self.calls = calls

    def select(self, *args):
        self.calls.append(("select", args))
        return self

    def withColumn(self, col_name: str, _expr):
        self.calls.append(("withColumn", col_name))
        return self

    def filter(self, _cond):
        self.calls.append(("filter", None))
        return self

    def withWatermark(self, col_name: str, delay: str):
        self.calls.append(("withWatermark", (col_name, delay)))
        return self

    def dropDuplicatesWithinWatermark(self, subset):
        self.calls.append(("dropDuplicatesWithinWatermark", list(subset)))
        return self


def test_stream_pageviews_spark35_dedup_contract():
    sp = _import_stream_pageviews()

    fake_f = types.SimpleNamespace(
        col=lambda name: _Expr(name),
        from_json=lambda c, _s: c,
        to_timestamp=lambda c: _Expr(c),
        coalesce=lambda *args: _Expr("coalesce"),
        concat_ws=lambda *args: _Expr("concat_ws"),
    )
    fake_t = types.SimpleNamespace(
        StructType=lambda fields: fields,
        StructField=lambda *a, **kw: (a, kw),
        StringType=lambda: "string",
        LongType=lambda: "long",
    )

    calls: list[tuple[str, object]] = []
    raw_df = _FakeDedupStreamDF(calls)
    with patch.object(sp, "F", fake_f), patch.object(sp, "T", fake_t):
        sp.build_deduped_stream(raw_df, watermark_hours=2)

    dedup_calls = [arg for op, arg in calls if op == "dropDuplicatesWithinWatermark"]
    assert dedup_calls == [["dedup_key"]]
    assert "event_hour" not in dedup_calls[0]
    assert not any(op == "groupBy" for op, _ in calls)

    src_path = Path(__file__).resolve().parents[1] / "processing/spark/jobs/stream_pageviews.py"
    source = src_path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    output_modes = [
        node.args[0].value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "outputMode"
        and node.args
        and isinstance(node.args[0], ast.Constant)
    ]
    assert output_modes == ["append"]


class _FakeTableCheckDF:
    def __init__(self, empty: bool) -> None:
        self._empty = empty

    def filter(self, _cond):
        return self

    def limit(self, _n: int):
        return self

    def isEmpty(self) -> bool:
        return self._empty


class _FakeSparkForUpsert:
    def __init__(self, already_committed: bool) -> None:
        self.already_committed = already_committed
        self.sql_calls: list[str] = []

    def table(self, _name: str):
        return _FakeTableCheckDF(empty=not self.already_committed)

    def sql(self, query: str):
        self.sql_calls.append(" ".join(query.split()))


class _FakeBatchDF:
    def __init__(self, row_count: int, spark_session: _FakeSparkForUpsert) -> None:
        self.row_count = row_count
        self.sparkSession = spark_session
        self.persisted = False
        self.unpersisted = False
        self.counted = False
        self.temp_views: list[str] = []

    def groupBy(self, *_cols):
        return self

    def agg(self, *_exprs):
        return self

    def persist(self):
        self.persisted = True
        return self

    def unpersist(self):
        self.unpersisted = True

    def count(self) -> int:
        self.counted = True
        return self.row_count

    def withColumn(self, *_args):
        return self

    def createOrReplaceTempView(self, name: str):
        self.temp_views.append(name)


def test_make_upsert_writer_idempotent_on_batch_replay():
    sp = _import_stream_pageviews()
    fake_f = types.SimpleNamespace(
        col=lambda name: _Expr(name),
        sum=lambda name: _Expr(name),
        lit=lambda val: _Expr(str(val)),
        current_timestamp=lambda: _Expr("now"),
    )

    with patch.object(sp, "F", fake_f):
        writer = sp.make_upsert_writer("lakehouse.streaming.pageviews_hourly", checkpoint_name="ckpt-1")

        # 1. Empty micro-batch: must consume count() and skip MERGE INTO
        spark_empty = _FakeSparkForUpsert(already_committed=False)
        batch_empty = _FakeBatchDF(row_count=0, spark_session=spark_empty)
        writer(batch_empty, 0)
        assert batch_empty.counted is True
        assert batch_empty.unpersisted is True
        assert spark_empty.sql_calls == []

        # 2. Fresh non-empty micro-batch: runs additive MERGE INTO with checkpoint_name
        spark_fresh = _FakeSparkForUpsert(already_committed=False)
        batch_fresh = _FakeBatchDF(row_count=3, spark_session=spark_fresh)
        writer(batch_fresh, 1)
        assert batch_fresh.counted is True
        assert batch_fresh.unpersisted is True
        assert batch_fresh.temp_views == ["micro_batch_updates"]
        assert len(spark_fresh.sql_calls) == 1
        sql = spark_fresh.sql_calls[0]
        assert "MERGE INTO lakehouse.streaming.pageviews_hourly" in sql
        assert "target.view_count = target.view_count + source.view_count" in sql
        assert "checkpoint_name" in sql

        # 3. Replayed batch_id after crash recovery: consumes count() and skips MERGE INTO
        spark_replay = _FakeSparkForUpsert(already_committed=True)
        batch_replay = _FakeBatchDF(row_count=3, spark_session=spark_replay)
        writer(batch_replay, 1)
        assert batch_replay.counted is True
        assert batch_replay.unpersisted is True
        assert spark_replay.sql_calls == []
