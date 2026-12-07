from __future__ import annotations

from datetime import datetime, timezone
import gzip
import importlib
import io
import sys
import types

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


def test_replay_producer_verifies_delivery_and_fails_on_broker_or_flush_error():
    rp = _import_replay_producer()
    ts = datetime(2026, 11, 16, 16, tzinfo=timezone.utc)
    s3 = _FakeS3Gz("en Page_A 10 0\nen.m Page_B 20 0\n")

    # Happy path: all delivered and flush returns 0
    ok_prod = _FakeKafkaProducer()
    stats = rp.replay_hour(s3, ok_prod, "bkt", "topic", ts, rate_limit=0, max_events=0)
    assert stats == {"enqueued": 2, "delivered": 2, "failed": 0, "pending_after_flush": 0}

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
