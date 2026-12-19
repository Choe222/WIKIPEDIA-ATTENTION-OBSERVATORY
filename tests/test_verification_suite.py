"""Mutation / fault-injection self-tests for verification primitives (task.md §0A)."""
from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.verification_checks import (
    canonical_kv_checksum,
    compare_key_view_maps,
    verify_checkpoint_parity,
    verify_completion_marker,
)


def _baseline_fixture() -> tuple[dict[tuple[str, str, str], int], list[tuple[tuple[str, str, str], int]]]:
    expected = {
        ("en", "desktop", "Main_Page"): 500,
        ("en", "mobile", "Python_(programming_language)"): 120,
        ("vi", "desktop", "Trang_Chính"): 80,
        ("vi", "mobile", "Việt_Nam"): 45,
    }
    observed = list(expected.items())
    return expected, observed


def test_clean_fixture_passes_all_checks() -> None:
    expected, observed = _baseline_fixture()
    res = compare_key_view_maps(expected, observed)
    assert res["ok"] is True
    assert res["missing_keys_count"] == 0
    assert res["extra_keys_count"] == 0
    assert res["duplicate_keys_count"] == 0
    assert res["view_mismatches_count"] == 0
    assert res["checksum_match"] is True

    marker = {
        "record_type": "completion",
        "expected_record_count": len(expected),
        "expected_total_views": sum(expected.values()),
        "canonical_checksum": canonical_kv_checksum(expected),
    }
    assert verify_completion_marker(
        marker,
        expected_record_count=len(expected),
        expected_total_views=sum(expected.values()),
        expected_checksum=canonical_kv_checksum(expected),
    )["ok"] is True

    ckpt = verify_checkpoint_parity(
        {0, 1, 2},
        {0, 1, 2},
        start_offsets={"0": 100, "1": 250},
        end_offsets={"0": 150, "1": 310},
    )
    assert ckpt["ok"] is True
    assert ckpt["total_advanced_offsets"] == 110


def test_mutation_1_delete_one_key_detected() -> None:
    expected, observed = _baseline_fixture()
    mutated = [row for row in observed if row[0] != ("vi", "mobile", "Việt_Nam")]
    res = compare_key_view_maps(expected, mutated)
    assert res["ok"] is False
    assert res["missing_keys_count"] == 1
    assert res["sample_missing_keys"] == [["vi", "mobile", "Việt_Nam"]]


def test_mutation_2_duplicate_one_key_detected() -> None:
    expected, observed = _baseline_fixture()
    mutated = list(observed) + [(("en", "desktop", "Main_Page"), 500)]
    res = compare_key_view_maps(expected, mutated)
    assert res["ok"] is False
    assert res["duplicate_keys_count"] == 1
    assert res["sample_duplicate_keys"] == [["en", "desktop", "Main_Page"]]


def test_mutation_3_swap_values_preserving_total_detected() -> None:
    expected, observed = _baseline_fixture()
    # Swap views of two keys while keeping exact total_views == 745!
    mutated = []
    for k, v in observed:
        if k == ("vi", "desktop", "Trang_Chính"):
            mutated.append((k, 45))
        elif k == ("vi", "mobile", "Việt_Nam"):
            mutated.append((k, 80))
        else:
            mutated.append((k, v))
    res = compare_key_view_maps(expected, mutated)
    assert res["expected_total_views"] == res["observed_total_views"] == 745
    assert res["ok"] is False
    assert res["view_mismatches_count"] == 2
    assert res["checksum_match"] is False


def test_mutation_4_corrupt_completion_marker_detected() -> None:
    expected, _ = _baseline_fixture()
    checksum = canonical_kv_checksum(expected)
    bad_marker = {
        "record_type": "completion",
        "expected_record_count": len(expected),
        "expected_total_views": sum(expected.values()),
        "canonical_checksum": ("f" if checksum[0] != "f" else "0") + checksum[1:],
    }
    res = verify_completion_marker(
        bad_marker,
        expected_record_count=len(expected),
        expected_total_views=sum(expected.values()),
        expected_checksum=checksum,
    )
    assert res["ok"] is False
    assert "canonical_checksum mismatch" in res["errors"]


def test_mutation_5_missing_checkpoint_commit_detected() -> None:
    res = verify_checkpoint_parity(
        offset_ids={0, 1, 2},
        commit_ids={0, 1},  # commit 2 dropped!
        start_offsets={"0": 50, "1": 75},
        end_offsets={"0": 120, "1": 90},
    )
    assert res["ok"] is False
    assert res["uncommitted_batches"] == [2]


def test_cloud_isolation_cli_flags_and_canonical_hash(monkeypatch) -> None:
    import hashlib
    import types
    from unittest.mock import MagicMock

    if "pyspark" not in sys.modules:
        fake_pyspark = types.ModuleType("pyspark")
        fake_sql = types.ModuleType("pyspark.sql")
        fake_sql.SparkSession = MagicMock()
        fake_sql.DataFrame = MagicMock()
        fake_sql.Window = object
        fake_sql.streaming = types.ModuleType("pyspark.sql.streaming")
        fake_sql.streaming.StreamingQueryListener = object
        monkeypatch.setitem(sys.modules, "pyspark.sql.streaming", fake_sql.streaming)
        fake_sql.functions = MagicMock()
        fake_sql.types = MagicMock()
        fake_pyspark.sql = fake_sql
        monkeypatch.setitem(sys.modules, "pyspark", fake_pyspark)
        monkeypatch.setitem(sys.modules, "pyspark.sql", fake_sql)
        monkeypatch.setitem(sys.modules, "pyspark.sql.functions", fake_sql.functions)
        monkeypatch.setitem(sys.modules, "pyspark.sql.types", fake_sql.types)

    from processing.spark.jobs import stream_pageviews, verify_streaming_recovery
    for module in ("clickhouse_connect", "pyiceberg.expressions", "pyiceberg.table"):
        if module not in sys.modules:
            monkeypatch.setitem(sys.modules, module, MagicMock())
    from serving import load_clickhouse, stream_publisher

    sp_args = stream_pageviews.parse_args(
        ["--bucket", "b", "--bootstrap-servers", "10.0.0.1:19092", "--checkpoint-name", "c1", "--checkpoint-root", "scratch/r1/ckpt"]
    )
    assert sp_args.checkpoint_root == "scratch/r1/ckpt"

    vr_args = verify_streaming_recovery.parse_args(
        ["--bucket", "b", "--checkpoint-name", "c1", "--checkpoint-root", "scratch/r1/ckpt"]
    )
    assert vr_args.checkpoint_root == "scratch/r1/ckpt"

    pub_args = stream_publisher.parse_args(
        ["--bucket", "b", "--lock-prefix", "scratch/r1/locks", "--pin-prefix", "scratch/r1/pins"]
    )
    assert pub_args.lock_prefix == "scratch/r1/locks"
    assert pub_args.pin_prefix == "scratch/r1/pins"

    fake_s3 = MagicMock()
    fake_s3.get_object.return_value = {
        "Body": MagicMock(
            read=lambda: b'{"retained_generations":[{"generation_id":"g1","snapshot_ids":{"a":1,"b":2}}]}'
        )
    }
    ok = load_clickhouse._pins_registry_covers_generation(
        fake_s3,
        "b",
        "iceberg-warehouse",
        "g1",
        {"a": 1, "b": 2},
        stream=True,
        pin_prefix="scratch/r1/pins",
    )
    assert ok is True
    assert fake_s3.get_object.call_args.kwargs["Key"] == "scratch/r1/pins/stream_active_pins.json"

    # Canonical row hash check (order/value sensitivity)
    from processing.spark.jobs.benchmark_storage_layout import canonical_rows_hash

    h1 = canonical_rows_hash([("en", "Main_Page", 100)])
    h2 = canonical_rows_hash([("en", "Main_Page", 100)])
    h3 = canonical_rows_hash([("en", "Main_Page", 101)])
    assert h1 == h2 and h1 != h3 and hashlib.sha256(b"").hexdigest() != h1


def _import_verify_batch_parity(monkeypatch):
    import importlib
    import types

    class _StubMod(types.ModuleType):
        def __getattr__(self, name: str):
            return object

    for mod_name in ("pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types"):
        if mod_name not in sys.modules:
            monkeypatch.setitem(sys.modules, mod_name, _StubMod(mod_name))
    monkeypatch.setattr(sys.modules["pyspark"], "sql", sys.modules["pyspark.sql"], raising=False)
    monkeypatch.setattr(sys.modules["pyspark.sql"], "functions", sys.modules["pyspark.sql.functions"], raising=False)
    monkeypatch.setattr(sys.modules["pyspark.sql"], "types", sys.modules["pyspark.sql.types"], raising=False)
    return importlib.import_module("processing.spark.jobs.verify_batch_parity")


def _import_run_cloud_verification(monkeypatch):
    import importlib
    import types

    if "clickhouse_connect" not in sys.modules:
        monkeypatch.setitem(sys.modules, "clickhouse_connect", types.ModuleType("clickhouse_connect"))
    return importlib.import_module("scripts.run_cloud_verification")


def test_gold_schema_validation_and_python_parity(monkeypatch) -> None:
    vbp = _import_verify_batch_parity(monkeypatch)
    # P0 Gold schema fix: hourly_traffic_summary uses page_count, NOT distinct_pages
    hts_keys, hts_metrics, _ = vbp.GOLD_TABLE_SPECS["hourly_traffic_summary"]
    req = hts_keys + hts_metrics
    assert "page_count" in req
    assert "distinct_pages" not in req

    bad_schema = vbp.validate_table_schema(
        ["event_date", "event_hour", "language", "total_views", "desktop_views", "mobile_views", "distinct_pages"],
        ["event_date", "event_hour", "language", "total_views", "desktop_views", "mobile_views", "page_count"],
        req,
    )
    assert bad_schema["ok"] is False
    assert bad_schema["missing_in_ref"] == ["page_count"]

    base = [{"event_date": "2026-11-01", "event_hour": 0, "language": "en", "total_views": 100, "desktop_views": 60, "mobile_views": 40, "page_count": 12}]
    assert vbp.compare_records_python(base, list(base), hts_keys, hts_metrics)["exact_parity"] is True

    # NULL vs 0 mismatch must fail parity
    with_null = [{**base[0], "desktop_views": None}]
    zero_val = [{**base[0], "desktop_views": 0}]
    res_null = vbp.compare_records_python(with_null, zero_val, hts_keys, hts_metrics)
    assert res_null["exact_parity"] is False
    assert res_null["attr_mismatches"] == 1

    # Duplicate keys must fail parity
    dups = [base[0], base[0]]
    res_dup = vbp.compare_records_python(base, dups, hts_keys, hts_metrics)
    assert res_dup["exact_parity"] is False
    assert res_dup["duplicate_test_keys"] == 1


def test_checkpoint_commit_resolution_and_signed_lag(monkeypatch) -> None:
    import json

    rcv = _import_run_cloud_verification(monkeypatch)
    # offsets has uncommitted tail {2}, commits only has {0, 1} -> must pick batch 1
    offsets = {
        0: 'v1\n{}\n{"topicA":{"0":10,"1":20}}',
        1: 'v1\n{}\n{"topicA":{"0":15,"1":25}}',
        2: 'v1\n{}\n{"topicA":{"0":99,"1":99}}',
    }
    commits = {0: 'v1\n{"timestampMs":1000}', 1: 'v1\n{"timestampMs":2000}'}
    st = rcv.resolve_committed_checkpoint_state(
        offset_ids=[0, 1, 2],
        commit_ids=[0, 1],
        read_offset_file_fn=lambda bid: offsets[bid],
        read_commit_file_fn=lambda bid: commits[bid],
        topic="topicA",
        expected_partitions=2,
    )
    assert st["committed_batch_id"] == 1
    assert st["uncommitted_tail_ids"] == [2]
    assert st["end_vec"] == {"0": 15, "1": 25}
    assert st["commit_ms"] == 2000.0
    assert st["valid_vector"] is True

    empty = rcv.resolve_committed_checkpoint_state(
        offset_ids=[0],
        commit_ids=[],
        read_offset_file_fn=lambda bid: offsets[bid],
        read_commit_file_fn=lambda bid: commits.get(bid, ""),
        topic="topicA",
        expected_partitions=2,
    )
    assert empty["committed_batch_id"] is None
    assert empty["valid_vector"] is False

    # Signed lag preserves negative differences (no max(0, ...) masking)
    neg_lag = rcv.compute_partition_lag_sample(
        kafka_vec={"0": 12, "1": 25},
        spark_vec={"0": 15, "1": 25},
        committed_batch_id=1,
        expected_partitions=2,
    )
    assert neg_lag["sample_valid"] is False
    assert neg_lag["raw_lag_offsets"] == -3
    assert neg_lag["min_partition_lag"] == -3

    missing_part = rcv.compute_partition_lag_sample(
        kafka_vec={"0": 12},
        spark_vec={"0": 15, "1": 25},
        committed_batch_id=1,
        expected_partitions=2,
    )
    assert missing_part["sample_valid"] is False
    assert missing_part["raw_lag_offsets"] is None


def test_e04_dedup_rate_selection_failure_classifier_and_reserve_budget(monkeypatch) -> None:
    from datetime import datetime, timedelta, timezone

    rcv = _import_run_cloud_verification(monkeypatch)
    samples = [
        {"producer_active": True, "sample_valid": True, "committed_batch_id": 1, "spark_committed_sum": 100},
        {"producer_active": True, "sample_valid": True, "committed_batch_id": 1, "spark_committed_sum": 100},
        {"producer_active": True, "sample_valid": True, "committed_batch_id": 2, "spark_committed_sum": 100},
        {"producer_active": True, "sample_valid": True, "committed_batch_id": 3, "spark_committed_sum": 250},
        {"producer_active": False, "sample_valid": True, "committed_batch_id": 4, "spark_committed_sum": 300},
    ]
    pts = rcv.deduplicate_e04_commit_points(samples)
    assert [p["committed_batch_id"] for p in pts] == [1, 3]

    recs = [
        {"target_rps": 500, "block_id": b, "status": "verified_pass", "lag_slope_ev_per_s": 2.0, "effective_ack_rps": 500.0, "end_active_lag_offsets": 10, "final_drained_lag_offsets": 0}
        for b in (1, 2, 3)
    ] + [
        {"target_rps": 1000, "block_id": 1, "status": "verified_pass", "lag_slope_ev_per_s": 2.0, "effective_ack_rps": 1000.0, "end_active_lag_offsets": 10, "final_drained_lag_offsets": 0},
        {"target_rps": 1000, "block_id": 2, "status": "verified_pass", "lag_slope_ev_per_s": 25.0, "effective_ack_rps": 1000.0, "end_active_lag_offsets": 500},
        {"target_rps": 1000, "block_id": 3, "status": "verified_pass", "lag_slope_ev_per_s": 2.0, "effective_ack_rps": 1000.0, "end_active_lag_offsets": 10, "final_drained_lag_offsets": 0},
    ]
    best, status = rcv.select_stable_e04_rate(recs)
    assert best == 500 and status == "verified_stable_rate_le_1pct"
    recs[0]["final_drained_lag_offsets"] = 1
    assert rcv.select_stable_e04_rate(recs)[1] == "unproven_stability_rate"

    assert rcv.classify_spark_failure(job_rc=1, timed_out=True, log_txt="OutOfMemoryError", ev_logs=[], verifier_rc=None, verifier_ok=False) == "failed_oom_feasibility"
    assert rcv.classify_spark_failure(job_rc=0, timed_out=False, log_txt="", ev_logs=[], verifier_rc=1, verifier_ok=False) == "failed_verifier_error"
    assert rcv.classify_spark_failure(job_rc=0, timed_out=False, log_txt="", ev_logs=[], verifier_rc=0, verifier_ok=False) == "failed_parity"
    assert rcv.classify_spark_failure(job_rc=0, timed_out=False, log_txt="", ev_logs=[], verifier_rc=0, verifier_ok=True) == "verified_pass"

    created_recent = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    ok, _, _, _ = rcv.reserve_budget_ok(created_recent, budget_usd=16.0, max_hours=26.5, est_next_minutes=60.0, reserve_hours=1.5)
    assert ok is True
    created_old = (datetime.now(timezone.utc) - timedelta(hours=25.5)).isoformat()
    ok_old, _, _, _ = rcv.reserve_budget_ok(created_old, budget_usd=16.0, max_hours=26.5, est_next_minutes=30.0, reserve_hours=1.5)
    assert ok_old is False


def test_runner_unpack_arity_and_f_spark_scale_back() -> None:
    import ast

    src_path = REPO_ROOT / "scripts/run_cloud_verification.py"
    src = src_path.read_text(encoding="utf-8")
    tree = ast.parse(src)
    expected_arity = {
        "run_spark_job": 4,
        "run_docker_serving": 3,
        "reserve_budget_ok": 4,
        "select_stable_e04_rate": 2,
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            fn = node.value.func
            name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else None)
            if name in expected_arity:
                target = node.targets[0]
                got = len(target.elts) if isinstance(target, (ast.Tuple, ast.List)) else 1
                assert got == expected_arity[name], f"Line {node.lineno}: {name} expected {expected_arity[name]} unpack targets, got {got}"

    f_idx = src.index("def run_end2end_f_trial")
    f_body = src[f_idx : src.index("def run_pilot", f_idx)]
    assert 'ensure_cluster_mode("spark", spark_workers=4)' in f_body.split("f_gold_parity.json")[1] or (
        'ensure_cluster_mode("spark", spark_workers=4)' in f_body[f_body.index("f_gold_parity.json") - 150 :]
    )


def test_publisher_lock_ceph_rgw_ifmatch_fallback_and_deadline(monkeypatch) -> None:
    import importlib
    import io
    import json
    import types
    from botocore.exceptions import ClientError

    if "clickhouse_connect" not in sys.modules:
        monkeypatch.setitem(sys.modules, "clickhouse_connect", types.ModuleType("clickhouse_connect"))
    loader = importlib.import_module("serving.load_clickhouse")

    class _NoIfMatchS3:
        def __init__(self):
            self.objects = {}
            self.seq = 0

        def get_object(self, Bucket: str, Key: str):
            item = self.objects.get((Bucket, Key))
            if item is None:
                raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "missing"}}, "GetObject")
            return {"Body": io.BytesIO(item[0]), "ETag": item[1]}

        def put_object(self, Bucket: str, Key: str, Body: bytes, IfNoneMatch=None, IfMatch=None, **_kw):
            cur = self.objects.get((Bucket, Key))
            if IfNoneMatch == "*" and cur is not None:
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "exists"}}, "PutObject")
            if IfMatch is not None:
                # Simulate backend that rejects ALL PUT IfMatch requests
                raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "ifmatch unsupported"}}, "PutObject")
            self.seq += 1
            etag = f'"rgw-{self.seq}"'
            self.objects[(Bucket, Key)] = (Body, etag)
            return {"ETag": etag}

    s3 = _NoIfMatchS3()
    loader._PUBLISHER_LOCKS.clear()
    # First publisher acquires and releases cleanly even though PUT IfMatch always fails
    with loader.acquire_publisher_lock(s3_client=s3, bucket="b", lock_prefix="lp", database="db1", mode="batch", owner_id="w1"):
        pass
    rel_doc = json.loads(s3.objects[("b", "lp/serving_pub_batch_db1.lock.json")][0].decode())
    assert rel_doc["status"] == "RELEASED"

    # Second publisher re-acquires released lock cleanly without hanging
    loader._PUBLISHER_LOCKS.clear()
    with loader.acquire_publisher_lock(
        s3_client=s3, bucket="b", lock_prefix="lp", database="db1", mode="batch", owner_id="w2", lock_wait_seconds=0.3
    ):
        held_doc = json.loads(s3.objects[("b", "lp/serving_pub_batch_db1.lock.json")][0].decode())
        assert held_doc["owner_id"] == "w2"
        assert held_doc["status"] == "HELD"

        # Active contender must still respect deadline instead of overwriting or hanging
        loader._PUBLISHER_LOCKS.clear()
        try:
            with loader.acquire_publisher_lock(
                s3_client=s3, bucket="b", lock_prefix="lp", database="db1", mode="batch", owner_id="w3", lock_wait_seconds=0.15
            ):
                raise AssertionError("Contender should have timed out on active HELD lock")
        except RuntimeError as exc:
            assert "Timed out waiting for S3 publisher lock" in str(exc)


def test_atomic_fault_test_matches_publish_generation_signature(monkeypatch) -> None:
    import ast
    import inspect
    import types

    if "clickhouse_connect" not in sys.modules:
        monkeypatch.setitem(sys.modules, "clickhouse_connect", types.ModuleType("clickhouse_connect"))
    import importlib

    loader = importlib.import_module("serving.load_clickhouse")
    valid_params = set(inspect.signature(loader.publish_generation_atomically).parameters.keys())

    src = (REPO_ROOT / "scripts/run_cloud_verification.py").read_text(encoding="utf-8")
    fn_start = src.index("def _run_atomic_fault_test")
    fn_end = src.index("def run_atomic_only", fn_start)
    snippet = src[fn_start:fn_end]
    inner_start = snippet.index('inner_py = f"""') + len('inner_py = f"""')
    inner_end = snippet.index('"""', inner_start)
    # Replace f-string braces cleanly to parse the inner Python calls
    inner_code = snippet[inner_start:inner_end].replace("{{", "{").replace("}}", "}")
    # Mask f-string runtime expressions in headers only where needed
    for expr in ("{db!r}", "{BUCKET!r}", "{REGION!r}", "{REF_WAREHOUSE_PREFIX!r}", '{f"scratch/{self.run_id}/atomic_test/locks"!r}', '{f"scratch/{self.run_id}/atomic_test/pins"!r}', "{str(out_json)!r}"):
        inner_code = inner_code.replace(expr, "'placeholder'")
    inner_code = inner_code.replace("{db}.{tp}", "db.tp").replace("{v1}", "v1").replace("{v2}", "v2")
    tree = ast.parse(inner_code)
    calls = [
        n for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "publish_generation_atomically"
    ]
    assert len(calls) == 3
    for c in calls:
        passed_kw = {kw.arg for kw in c.keywords if kw.arg is not None}
        assert "fence_check" not in passed_kw
        assert passed_kw.issubset(valid_params), f"Invalid kwargs: {passed_kw - valid_params}"


def test_controller_eligible_for_kafka_even_if_spark_rollout_fails(monkeypatch):
    import pytest

    runner = _import_run_cloud_verification(monkeypatch)
    commands = []
    monkeypatch.setattr(runner.subprocess, "check_output", lambda *a, **kw: "controller")
    monkeypatch.setattr(runner, "sh", lambda cmd, **kw: commands.append(cmd))

    def fail_rollout(_workers):
        raise TimeoutError("simulated Spark rollout failure")

    monkeypatch.setattr(runner, "wait_spark_workers", fail_rollout)
    with pytest.raises(TimeoutError):
        runner.ensure_cluster_mode("streaming", 3)
    kafka = next(i for i, cmd in enumerate(commands) if "deployment/kafka" in cmd)
    unlock = ["kubectl", "uncordon", "controller"]
    assert commands.index(unlock) < kafka < commands.index(["kubectl", "cordon", "controller"])
    assert commands[-1] == unlock


def test_timeout_is_not_an_oom_and_fault_requires_matching_worker(monkeypatch):
    runner = _import_run_cloud_verification(monkeypatch)
    assert runner.classify_spark_failure(
        job_rc=124, timed_out=True, log_txt="exit code 137",
        ev_logs=[{"failed_tasks": 2}], verifier_rc=None, verifier_ok=False
    ) == "failed_timeout"
    pod = {"pod": "spark-worker-0", "host_ip": "worker", "uid": "abc"}
    assert runner.match_active_worker([pod], "worker") == pod
    assert runner.match_active_worker([pod], "other") is None
    assert runner.match_active_worker([pod, pod], "worker") is None


def test_e04_excludes_last_warmup_commit_and_drain(monkeypatch):
    runner = _import_run_cloud_verification(monkeypatch)
    samples = [
        dict(producer_active=i < 21, sample_valid=True, committed_batch_id=i,
             spark_committed_sum=100*i, kafka_end_sum=100*i, t_s=60*i)
        for i in range(1, 22)
    ]
    points, duration, rate = runner.e04_measurement_points(samples, 300, set(range(6, 21)))
    assert [p["committed_batch_id"] for p in points] == list(range(6, 21))
    assert duration == 900 and rate == 1500 / 900
    block = dict(target_rps=500, status="verified_pass", block_id=1,
                 lag_slope_ev_per_s=0, effective_ack_rps=500, end_active_lag_offsets=0)
    assert runner.select_stable_e04_rate([block]*3)[1] == "unproven_stability_rate"


def test_f_day_lang_totals_round_trip(monkeypatch, tmp_path):
    import json

    runner = _import_run_cloud_verification(monkeypatch)
    totals = {
        (f"2026-11-{day}", lang): (day + mobile, day, mobile)
        for day in range(16, 21)
        for lang, mobile in (("en", 2), ("vi", 1))
    }
    payload = {"per_day_lang_totals": runner.serialize_day_lang_totals(totals)}
    runner.save_trial_result(tmp_path, "F_b1_w4", payload)
    saved = json.loads((tmp_path / "trials/F_b1_w4.json").read_text())
    assert saved["per_day_lang_totals"] == {
        "|".join(key): list(values) for key, values in totals.items()
    }


def test_p08_requires_exact_completed_cutoff_and_snapshots(monkeypatch):
    runner = _import_run_cloud_verification(monkeypatch)
    hour = "2026-11-01T00:00:00Z"
    counts = {hour: 123}
    doc = {
        "session_id": "s", "status": "COMMITTED", "cutoff_hour": hour,
        "coverage": {"coverage_scope": "full", "complete_hours": 1},
        "source_versions": {hour: {"status": "COMPLETE", "expected_record_count": 123,
                                   "observed_record_count": 123}},
        "tables": {"hourly_traffic_summary": {"snapshot_id": 5},
                   "pageviews_hourly_top": {"snapshot_id": 8}},
    }
    assert runner.p08_manifest_ready(doc, "s", counts)
    assert not runner.p08_manifest_ready(doc, "s", {hour: 122})
    assert not runner.p08_manifest_ready(doc, "other", counts)
    assert not runner.p08_manifest_ready(dict(doc, cutoff_hour="2026-11-01T01:00:00Z"), "s", counts)
    assert not runner.p08_manifest_ready(dict(doc, tables={}), "s", counts)
    doc["source_versions"][hour]["status"] = "IN_PROGRESS"
    assert not runner.p08_manifest_ready(doc, "s", counts)


def test_e04_precise_window_and_batch_duration_filter(monkeypatch):
    runner = _import_run_cloud_verification(monkeypatch)
    start = 300.004
    samples = [dict(t_s=start+60*i, producer_active=True, sample_valid=True,
                    kafka_end_sum=i*600, spark_committed_sum=i*500, committed_batch_id=i+5)
               for i in range(16)]
    points, elapsed, ack = runner.e04_measurement_points(samples, start, set(range(6, 21)))
    assert elapsed == 900 and ack == 10
    log = "\n".join(f"STREAM METRICS batch={i} input_rows={int(i != 7)} input_rps=1 duration_ms={i*10}"
                    for i in range(5, 22))
    assert runner.measured_batch_durations(log, points) == [i*10 for i in range(6, 21) if i != 7]


def test_worker_recreation_tolerates_missing_pod_and_stale_uid(monkeypatch):
    import json
    from types import SimpleNamespace

    runner = _import_run_cloud_verification(monkeypatch)
    def pod(uid, ready):
        return json.dumps({"metadata": {"uid": uid}, "status": {
            "conditions": [{"type": "Ready", "status": ready}]}})
    responses = iter(["", pod("old", "True"), pod("new", "False"), pod("new", "True")])
    monkeypatch.setattr(runner, "sh", lambda *a, **kw: SimpleNamespace(returncode=0, stdout=next(responses)))
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)
    assert runner.wait_for_replacement_worker("spark-worker-0", "old") == "new"
    assert runner.wait_for_replacement_worker("spark-worker-0", "old", timeout=0) is None


def test_p08_requires_committed_tail_and_exact_partition_offsets(monkeypatch):
    from unittest.mock import Mock

    runner = _import_run_cloud_verification(monkeypatch)
    proc = Mock()
    proc.poll.return_value = None
    state = dict(committed_batch_id=141, valid_vector=True, end_vec={"0": 8, "1": 4},
                 uncommitted_tail_ids=[])
    read = Mock(side_effect=[dict(state, committed_batch_id=140, uncommitted_tail_ids=[141]),
                             state, state])
    kafka = Mock(side_effect=[{"0": 7, "1": 5}, state["end_vec"]])
    monkeypatch.setattr(runner, "read_s3_spark_ckpt_offsets", read)
    monkeypatch.setattr(runner, "kafka_end_offsets_vector", kafka)
    monkeypatch.setattr(runner.time, "sleep", lambda _: None)
    result = runner.wait_p08_final_commit("root", "session", "topic", 12, proc)
    assert result["matched"] and read.call_count == 3 and kafka.call_count == 2
    proc.poll.return_value = 1
    assert not runner.wait_p08_final_commit("root", "session", "topic", 12, proc)["matched"]


def test_retest_requires_unchanged_kafka_and_committed_vector(monkeypatch):
    _import_run_cloud_verification(monkeypatch)
    from scripts.run_p08_checkpoint_recovery_retest import checkpoint_caught_up

    offsets = {str(i): i for i in range(12)}
    state = dict(valid_vector=True, end_vec=offsets, uncommitted_tail_ids=[])
    assert checkpoint_caught_up(offsets, offsets, state, 66)
    shifted = {**offsets, "1": 2, "2": 1}
    assert not checkpoint_caught_up(offsets, shifted, state, 66)
    assert not checkpoint_caught_up(offsets, offsets, dict(state, end_vec=shifted), 66)
    assert not checkpoint_caught_up(offsets, offsets, dict(state, uncommitted_tail_ids=[141]), 66)
