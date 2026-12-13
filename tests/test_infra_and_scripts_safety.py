from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
import importlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import types

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def _import_iceberg_maintenance():
    if importlib.util.find_spec("pyspark") is not None:
        return importlib.import_module("processing.spark.jobs.iceberg_maintenance")

    fake_pyspark = types.ModuleType("pyspark")
    fake_sql = types.ModuleType("pyspark.sql")
    fake_sql.SparkSession = object
    fake_pyspark.sql = fake_sql
    stubs = {"pyspark": fake_pyspark, "pyspark.sql": fake_sql}
    saved = {k: sys.modules.get(k) for k in stubs}
    sys.modules.update(stubs)
    try:
        return importlib.import_module("processing.spark.jobs.iceberg_maintenance")
    finally:
        for k, orig in saved.items():
            if orig is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = orig


def _import_orchestrator():
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    try:
        return importlib.import_module("hourly_orchestrator")
    finally:
        if str(REPO_ROOT / "scripts") in sys.path:
            sys.path.remove(str(REPO_ROOT / "scripts"))


def _import_cost_ledger():
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    try:
        return importlib.import_module("cost_ledger")
    finally:
        if str(REPO_ROOT / "scripts") in sys.path:
            sys.path.remove(str(REPO_ROOT / "scripts"))


def _concurrent_ledger_worker(args: tuple[str, str, str, float, float]) -> str:
    ledger_path, scope, job_id, cap, max_usd = args
    sys.path.insert(0, str(REPO_ROOT / "scripts"))
    import cost_ledger

    ledger = cost_ledger.BudgetLedger(ledger_path)
    try:
        ledger.record_submitted(
            scope=scope,
            job_run_id=job_id,
            job_name="concurrent-job",
            app_id="app-1",
            hard_cap_usd=cap,
            max_compute_usd=max_usd,
        )
        return "RESERVED"
    except cost_ledger.BudgetExceededError:
        return "BLOCKED"


# ---------------------------------------------------------------------------
# Existing baseline tests (preserved intact)
# ---------------------------------------------------------------------------


def test_bootstrap_terraform_protects_bucket_and_active_checkpoints():
    main_tf = (REPO_ROOT / "infra/bootstrap/main.tf").read_text(encoding="utf-8")
    vars_tf = (REPO_ROOT / "infra/bootstrap/variables.tf").read_text(encoding="utf-8")

    assert "force_destroy = true" not in main_tf
    assert "force_destroy = var.force_destroy" in main_tf
    assert 'variable "force_destroy"' in vars_tf
    assert "default     = false" in vars_tf

    assert 'prefix = "checkpoints/"' not in main_tf
    assert 'prefix = "checkpoints-retired/"' in main_tf


def test_makefile_separates_safe_stop_from_destructive_reset_and_passes_catalog():
    mk = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")

    serving_down_block = mk.split("serving-down:")[1].split("serving-reset:")[0]
    assert "down -v" not in serving_down_block
    stream_down_block = mk.split("stream-down:")[1].split("stream-reset:")[0]
    assert "down -v" not in stream_down_block

    assert "CONFIRM_RESET" in mk

    serving_load_block = mk.split("serving-load:")[1].split("serving-bench:")[0]
    assert "--catalog-type $(CATALOG_TYPE)" in serving_load_block
    assert "--warehouse-prefix $(WAREHOUSE_PREFIX)" in serving_load_block
    assert "$(EXTRA_ARGS)" in serving_load_block


def test_kafka_compose_declares_persistent_volume():
    compose = (REPO_ROOT / "streaming/docker-compose.yml").read_text(encoding="utf-8")
    assert "kafka_data:/tmp/kraft-combined-logs" in compose
    assert "KAFKA_LOG_DIRS" in compose


def test_hourly_pipeline_runner_syntax_and_dry_run(tmp_path):
    script = REPO_ROOT / "scripts/run_hourly_pipeline.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0

    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "TARGET_HOUR": "2026-11-16T16",
        "DRY_RUN": "true",
        "LOCK_FILE": str(tmp_path / "test.lock"),
        "OUT_DIR": str(tmp_path / "out"),
        "JOURNAL_PATH": str(tmp_path / "journal.json"),
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert '"status": "SUCCEEDED"' in (tmp_path / "out/run_summary.json").read_text(encoding="utf-8")

    lock_file = tmp_path / "overlap.lock"
    holder = subprocess.Popen(["flock", str(lock_file), "sleep", "5"])
    try:
        env_locked = {**env, "LOCK_FILE": str(lock_file), "OUT_DIR": str(tmp_path / "out_locked")}
        for _ in range(20):
            probe = subprocess.run(["flock", "-n", str(lock_file), "true"], check=False)
            if probe.returncode != 0:
                break
            time.sleep(0.1)
        res_locked = subprocess.run(
            ["bash", str(script)], env=env_locked, capture_output=True, text=True, check=False
        )
        assert res_locked.returncode == 10
        assert '"status": "SKIPPED_LOCKED"' in (tmp_path / "out_locked/run_summary.json").read_text(
            encoding="utf-8"
        )
    finally:
        holder.terminate()
        holder.wait(timeout=5)


# ---------------------------------------------------------------------------
# I1 & I2: EMR Production Path, S3LeaseManager Fencing & RecoveryJournal
# ---------------------------------------------------------------------------


def test_i1_hourly_runner_fails_fast_on_emr_serverless_without_required_config(tmp_path):
    script = REPO_ROOT / "scripts/run_hourly_pipeline.sh"

    # Missing APP_ID / EXECUTION_ROLE_ARN when EXECUTION_BACKEND=emr_serverless and DRY_RUN=false -> exit != 0, NO local fallback
    env_missing_app = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "TARGET_HOUR": "2026-11-16T16",
        "EXECUTION_BACKEND": "emr_serverless",
        "CATALOG_TYPE": "glue",
        "DRY_RUN": "false",
        "APP_ID": "",
        "EXECUTION_ROLE_ARN": "",
        "LOCK_FILE": str(tmp_path / "emr1.lock"),
        "OUT_DIR": str(tmp_path / "out_emr_missing"),
        "JOURNAL_PATH": str(tmp_path / "journal.json"),
    }
    res = subprocess.run(
        ["bash", str(script)], env=env_missing_app, capture_output=True, text=True, check=False
    )
    assert res.returncode != 0
    assert "never falling back to local" in res.stderr
    summary = json.loads((tmp_path / "out_emr_missing/run_summary.json").read_text(encoding="utf-8"))
    assert summary["status"] == "FAILED"
    assert summary["failed_stage"] == "config"
    assert summary["execution_backend"] == "emr_serverless"

    # Non-glue catalog with emr_serverless -> exit != 0
    env_bad_cat = {
        **env_missing_app,
        "CATALOG_TYPE": "hadoop",
        "APP_ID": "00app123",
        "EXECUTION_ROLE_ARN": "arn:aws:iam::123456789012:role/emr-exec",
        "OUT_DIR": str(tmp_path / "out_emr_cat"),
    }
    res_cat = subprocess.run(
        ["bash", str(script)], env=env_bad_cat, capture_output=True, text=True, check=False
    )
    assert res_cat.returncode != 0
    assert json.loads((tmp_path / "out_emr_cat/run_summary.json").read_text(encoding="utf-8"))["status"] == "FAILED"

    # Direct Python validator check
    orch = _import_orchestrator()
    with pytest.raises(orch.BackendConfigurationError):
        orch.validate_backend_config("emr_serverless", "glue", "", "arn:...", dry_run=False)
    with pytest.raises(orch.BackendConfigurationError):
        orch.validate_backend_config("emr_serverless", "hadoop", "app1", "arn:...", dry_run=False)


class _ConditionalMemoryS3:
    """In-memory S3 mock implementing conditional put_object (`IfNoneMatch`, `IfMatch`) & list_objects_v2."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], tuple[bytes, str]] = {}
        self._seq = 0

    def _err(self, code: str, status: int):
        exc = RuntimeError(f"{code} ({status})")
        exc.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}  # type: ignore[attr-defined]
        return exc

    def get_object(self, Bucket: str, Key: str):
        item = self.objects.get((Bucket, Key))
        if item is None:
            raise self._err("NoSuchKey", 404)
        body, etag = item
        return {"Body": io.BytesIO(body), "ETag": etag}

    def put_object(self, Bucket: str, Key: str, Body: bytes, IfNoneMatch: str | None = None, IfMatch: str | None = None, **kw):
        existing = self.objects.get((Bucket, Key))
        if IfNoneMatch == "*" and existing is not None:
            raise self._err("PreconditionFailed", 412)
        if IfMatch is not None:
            if existing is None or existing[1] != IfMatch:
                raise self._err("PreconditionFailed", 412)
        self._seq += 1
        etag = f'"etag-{self._seq}"'
        raw = Body if isinstance(Body, bytes) else Body.encode("utf-8")
        self.objects[(Bucket, Key)] = (raw, etag)
        return {"ETag": etag}

    def get_paginator(self, op: str):
        assert op == "list_objects_v2"
        objects = self.objects

        class _Paginator:
            def paginate(self, Bucket: str, Prefix: str):
                contents = [
                    {"Key": k}
                    for (b, k) in sorted(objects)
                    if b == Bucket and k.startswith(Prefix)
                ]
                return [{"Contents": contents}]

        return _Paginator()


def test_i2_s3_lease_manager_fencing_steal_and_release():
    orch = _import_orchestrator()
    s3 = _ConditionalMemoryS3()
    t0 = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)

    mgr1 = orch.S3LeaseManager(s3, bucket="wiki-obs-test", warehouse_prefix="iceberg-warehouse-glue")
    mgr2 = orch.S3LeaseManager(s3, bucket="wiki-obs-test", warehouse_prefix="iceberg-warehouse-glue")

    # 1. Coordinator 1 acquires fence_token=1
    l1 = mgr1.acquire(owner_id="host1:run1", ttl_seconds=600, now=t0)
    assert l1["fence_token"] == 1
    assert l1["status"] == "HELD"

    # 2. Coordinator 2 blocked while lease is active
    with pytest.raises(orch.LeaseContentionError):
        mgr2.acquire(owner_id="host2:run2", ttl_seconds=600, now=t0 + timedelta(seconds=60))

    # 3. After expiry, Coordinator 2 steals lease and gets monotonic fence_token=2
    l2 = mgr2.acquire(owner_id="host2:run2", ttl_seconds=600, now=t0 + timedelta(seconds=601))
    assert l2["fence_token"] == 2
    assert l2["owner_id"] == "host2:run2"

    # 4. Stale Coordinator 1 cannot renew or release after ETag changed (LeaseLostError)
    with pytest.raises(orch.LeaseLostError):
        mgr1.renew(owner_id="host1:run1", fence_token=1, now=t0 + timedelta(seconds=602))
    with pytest.raises(orch.LeaseLostError):
        mgr1.release(owner_id="host1:run1", fence_token=1, now=t0 + timedelta(seconds=602))

    # 5. Coordinator 2 releases cleanly -> status == "RELEASED", fence_token preserved, next acquire gets 3
    rel = mgr2.release(owner_id="host2:run2", fence_token=2, now=t0 + timedelta(seconds=610))
    assert rel["status"] == "RELEASED"
    assert rel["fence_token"] == 2

    l3 = mgr1.acquire(owner_id="host1:run3", ttl_seconds=600, now=t0 + timedelta(seconds=611))
    assert l3["fence_token"] == 3


def test_i1_i2_orchestrator_emr_catchup_idempotent_retry_and_run_summary(tmp_path):
    orch = _import_orchestrator()
    s3 = _ConditionalMemoryS3()

    class _FakeEMR:
        def __init__(self):
            self.submissions: list[dict] = []
            self._seq = 0

        def start_job_run(self, **kwargs):
            self._seq += 1
            j_id = f"jr-{self._seq}"
            self.submissions.append({"jobRunId": j_id, **kwargs})
            return {"jobRunId": j_id}

        def get_job_run(self, applicationId: str, jobRunId: str):
            return {"jobRun": {"state": "SUCCESS"}}

    emr = _FakeEMR()
    journal_path = tmp_path / "journal.json"
    journal = orch.RecoveryJournal(journal_path, s3_client=s3, bucket="bkt", warehouse_prefix="wh")
    # Pre-seed an earlier failed/pending hour inside catch-up horizon
    journal.record_hour("2026-11-16T15", "failed", run_id="prev-run", error="transient")

    run_id = "hourly-2026-11-16T16-retry"
    manifest_key = f"wh/manifests/gold/{run_id}.json"
    s3.put_object(
        Bucket="bkt",
        Key=manifest_key,
        Body=json.dumps({"coverage_status": "partial", "publication_status": "provisional"}).encode("utf-8"),
    )

    commands_seen: list[tuple[str, list[str]]] = []

    def _failing_on_serving(cmd: list[str], stage: str) -> str:
        commands_seen.append((stage, cmd))
        if stage == "serving_load":
            raise orch.StageExecutionError("serving_load", "ClickHouse restart in progress")
        return ""

    # Attempt 1: fails at serving_load after ingest + EMR silver + EMR gold succeed
    rc1, sum1 = orch.orchestrate(
        bucket="bkt",
        region="ap-southeast-2",
        execution_backend="emr_serverless",
        catalog_type="glue",
        warehouse_prefix="wh",
        target_hour_str="2026-11-16T16",
        run_id=run_id,
        out_dir=tmp_path / "out1",
        journal_path=journal_path,
        app_id="app-123",
        execution_role_arn="arn:aws:iam::123456789012:role/emr-exec",
        poll_interval_seconds=0.0,
        s3_client=s3,
        emr_client=emr,
        command_runner=_failing_on_serving,
        now=datetime(2026, 11, 16, 18, 0, tzinfo=timezone.utc),
    )
    assert rc1 == 1
    assert sum1["status"] == "FAILED"
    assert sum1["failed_stage"] == "serving_load"
    assert sum1["catchup_hours"] == ["2026-11-16T15", "2026-11-16T16"]
    assert len(emr.submissions) == 2  # silver + gold

    # Attempt 2 (resume=True): skips already-completed ingest/silver/gold and runs only serving_load!
    commands_seen.clear()

    def _succeeding_serving(cmd: list[str], stage: str) -> str:
        commands_seen.append((stage, cmd))
        return "SYNC COMPLETE run_id=x generation_id=gen-20261116T180000Z-abc123 prefix=pub_g_1_"

    rc2, sum2 = orch.orchestrate(
        bucket="bkt",
        region="ap-southeast-2",
        execution_backend="emr_serverless",
        catalog_type="glue",
        warehouse_prefix="wh",
        target_hour_str="2026-11-16T16",
        run_id=run_id,
        out_dir=tmp_path / "out2",
        journal_path=journal_path,
        app_id="app-123",
        execution_role_arn="arn:aws:iam::123456789012:role/emr-exec",
        resume=True,
        poll_interval_seconds=0.0,
        s3_client=s3,
        emr_client=emr,
        command_runner=_succeeding_serving,
        now=datetime(2026, 11, 16, 18, 1, tzinfo=timezone.utc),
    )
    assert rc2 == 0
    assert len(emr.submissions) == 2  # NO duplicate EMR silver/gold submissions on resume
    assert [st for st, _ in commands_seen] == ["serving_load"]
    serving_cmd = " ".join(commands_seen[0][1])
    assert f"--manifest-uri s3://bkt/{manifest_key}" in serving_cmd
    assert "--require-manifest" in serving_cmd

    summary_disk = json.loads((tmp_path / "out2/run_summary.json").read_text(encoding="utf-8"))
    for key in (
        "execution_backend",
        "catalog_type",
        "silver_job_run_id",
        "gold_job_run_id",
        "manifest_uri",
        "generation_id",
        "fence_token",
        "coverage_status",
        "publication_status",
    ):
        assert key in summary_disk
    assert summary_disk["execution_backend"] == "emr_serverless"
    assert summary_disk["silver_job_run_id"] == "jr-1"
    assert summary_disk["gold_job_run_id"] == "jr-2"
    assert summary_disk["generation_id"] == "gen-20261116T180000Z-abc123"
    assert summary_disk["fence_token"] == 2  # re-acquired monotonic fence_token on resume
    assert summary_disk["coverage_status"] == "partial"
    assert summary_disk["publication_status"] == "provisional"


# ---------------------------------------------------------------------------
# I3: Iceberg Maintenance Snapshot & Active Lease Pin Protection
# ---------------------------------------------------------------------------


def test_i3_iceberg_maintenance_protects_all_pins_clamps_expire_and_respects_active_lease(tmp_path):
    maint = _import_iceberg_maintenance()
    wh = tmp_path / "wh"
    gold_manifests = wh / "manifests/gold"
    serving_dir = wh / "manifests/serving"
    locks_dir = wh / "locks"
    gold_manifests.mkdir(parents=True)
    serving_dir.mkdir(parents=True)
    locks_dir.mkdir(parents=True)

    now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)

    # 1. latest.json -> snap 101
    (gold_manifests / "latest.json").write_text(
        json.dumps({"status": "COMMITTED", "tables": {"pageviews_daily": {"snapshot_id": 101}}}),
        encoding="utf-8",
    )
    # 2. Recent committed manifest within horizon -> snap 102
    (gold_manifests / "run-recent.json").write_text(
        json.dumps(
            {
                "status": "COMMITTED",
                "published_at": (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "tables": {"pageviews_daily": {"snapshot_id": 102}},
            }
        ),
        encoding="utf-8",
    )
    # 3. Active serving pins -> snap 103
    (serving_dir / "active_pins.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "retained_generations": [
                    {"generation_id": "gen-1", "snapshot_ids": {"pageviews_daily": 103}}
                ],
            }
        ),
        encoding="utf-8",
    )
    # 4. Active (unexpired) HELD lease -> has_active_lease == True
    (locks_dir / "publisher.lock.json").write_text(
        json.dumps(
            {
                "status": "HELD",
                "owner_id": "coord-1",
                "expires_at": (now + timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        ),
        encoding="utf-8",
    )

    protected = maint.collect_protected_snapshots(
        spark=None,
        warehouse_root=str(wh),
        pin_horizon_hours=168,
        retain_committed_manifests=10,
        now_utc=now,
    )
    assert protected["snapshot_ids"] == {101, 102, 103}
    assert protected["has_active_lease"] is True

    # Cutoff clamped strictly before min_pinned_committed_at - 1 minute AND >= 72h grace
    min_pinned_ts = now - timedelta(hours=100)
    cutoff = maint.compute_expire_cutoff(
        now_utc=now,
        older_than_hours=24,  # smaller than 72h -> clamped to >= 72h, and further clamped before min_pinned_ts
        min_pinned_committed_at=min_pinned_ts,
        active_reader_max_age_hours=72,
    )
    assert cutoff == min_pinned_ts - timedelta(minutes=1)

    cutoff_grace = maint.compute_expire_cutoff(
        now_utc=now,
        older_than_hours=12,
        min_pinned_committed_at=now - timedelta(hours=2),
        active_reader_max_age_hours=72,
    )
    assert cutoff_grace <= now - timedelta(hours=72)

    # maintain_table MUST skip remove_orphan_files when has_active_lease=True
    sql_calls: list[str] = []

    class _FakeMaintSpark:
        def sql(self, query: str):
            norm = " ".join(query.split())
            sql_calls.append(norm)
            if ".files" in norm:
                row = types.SimpleNamespace(file_count=1, total_bytes=1024, avg_bytes=1024)
            elif ".snapshots" in norm and "min(committed_at)" in norm:
                row = types.SimpleNamespace(min_ts=min_pinned_ts)
            else:
                row = types.SimpleNamespace(cnt=2)
            return types.SimpleNamespace(collect=lambda: [row])

    res = maint.maintain_table(
        spark=_FakeMaintSpark(),
        table_name="lakehouse.gold.pageviews_daily",
        action="all",
        target_file_size_mb=128,
        older_than_hours=168,
        retain_last_snapshots=10,
        pinned_snapshots={101, 102, 103},
        has_active_lease=True,
    )
    assert res["skipped_orphans_reason"] == "active_lease"
    assert not any("remove_orphan_files" in q for q in sql_calls)
    assert any("expire_snapshots" in q for q in sql_calls)

    # Stale active_pins.json (older than latest.json and missing new snapshot) blocks expire_snapshots
    (serving_dir / "active_pins.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "updated_at": (now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "retained_generations": [
                    {"generation_id": "gen-old", "snapshot_ids": {"pageviews_daily": 99}}
                ],
            }
        ),
        encoding="utf-8",
    )
    (gold_manifests / "latest.json").write_text(
        json.dumps(
            {
                "status": "COMMITTED",
                "published_at": (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "tables": {"pageviews_daily": {"snapshot_id": 205}},
            }
        ),
        encoding="utf-8",
    )
    protected_stale = maint.collect_protected_snapshots(
        spark=None, warehouse_root=str(wh), now_utc=now
    )
    assert protected_stale["pins_stale"] is True

    sql_calls.clear()
    res_stale = maint.maintain_table(
        spark=_FakeMaintSpark(),
        table_name="lakehouse.gold.pageviews_daily",
        action="all",
        target_file_size_mb=128,
        older_than_hours=168,
        retain_last_snapshots=10,
        pinned_snapshots=protected_stale["snapshot_ids"],
        has_active_lease=False,
        pins_stale=protected_stale["pins_stale"],
    )
    assert res_stale["skipped_expire_reason"] == "stale_serving_pins"
    assert not any("expire_snapshots" in q for q in sql_calls)


def test_codex_item_a_stream_pin_failure_pauses_iceberg_expiration(tmp_path):
    maint = _import_iceberg_maintenance()
    wh = tmp_path / "wh_stream"
    stream_s1 = wh / "manifests/stream/s1"
    serving_dir = wh / "manifests/serving"
    stream_s1.mkdir(parents=True)
    serving_dir.mkdir(parents=True)
    now = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)

    (stream_s1 / "latest.json").write_text(
        json.dumps(
            {
                "status": "COMMITTED",
                "published_at": "2026-12-07T11:50:00Z",
                "tables": {
                    "hourly_traffic_summary": {"snapshot_id": 701},
                    "pageviews_hourly_top": {"snapshot_id": 702},
                },
            }
        ),
        encoding="utf-8",
    )

    sql_calls: list[str] = []

    class _FakeMaintSpark:
        def sql(self, query: str):
            norm = " ".join(query.split())
            sql_calls.append(norm)
            if ".files" in norm:
                row = types.SimpleNamespace(file_count=1, total_bytes=1024, avg_bytes=1024)
            elif ".snapshots" in norm and "min(committed_at)" in norm:
                row = types.SimpleNamespace(min_ts=now - timedelta(hours=100))
            else:
                row = types.SimpleNamespace(cnt=2)
            return types.SimpleNamespace(collect=lambda: [row])

    # 1. Missing stream_active_pins.json pauses expire_snapshots until reconciled
    prot_missing = maint.collect_protected_snapshots(spark=None, warehouse_root=str(wh), now_utc=now)
    assert prot_missing["pins_stale"] is True
    assert prot_missing["stream_pins_stale"] is True
    assert {701, 702}.issubset(prot_missing["snapshot_ids"])
    res_missing = maint.maintain_table(
        spark=_FakeMaintSpark(),
        table_name="lakehouse.streaming.hourly_traffic_summary",
        action="all",
        target_file_size_mb=128,
        older_than_hours=168,
        retain_last_snapshots=10,
        pinned_snapshots=prot_missing["snapshot_ids"],
        pins_stale=prot_missing["pins_stale"],
    )
    assert res_missing["skipped_expire_reason"] == "stale_serving_pins"
    assert not any("expire_snapshots" in q for q in sql_calls)

    # 2. Lagging stream_active_pins.json also pauses expire_snapshots
    (serving_dir / "stream_active_pins.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "retained_generations": [
                    {
                        "generation_id": "sgen-old",
                        "snapshot_ids": {"hourly_traffic_summary": 601, "pageviews_hourly_top": 602},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    prot_lag = maint.collect_protected_snapshots(spark=None, warehouse_root=str(wh), now_utc=now)
    assert prot_lag["pins_stale"] is True
    assert prot_lag["stream_pins_stale"] is True

    # 3. Reconciled stream_active_pins.json unblocks expire_snapshots
    (serving_dir / "stream_active_pins.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "retained_generations": [
                    {
                        "generation_id": "sgen-new",
                        "snapshot_ids": {"hourly_traffic_summary": 701, "pageviews_hourly_top": 702},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    prot_ok = maint.collect_protected_snapshots(spark=None, warehouse_root=str(wh), now_utc=now)
    assert prot_ok["pins_stale"] is False
    assert prot_ok["stream_pins_stale"] is False
    sql_calls.clear()
    res_ok = maint.maintain_table(
        spark=_FakeMaintSpark(),
        table_name="lakehouse.streaming.hourly_traffic_summary",
        action="all",
        target_file_size_mb=128,
        older_than_hours=168,
        retain_last_snapshots=10,
        pinned_snapshots=prot_ok["snapshot_ids"],
        pins_stale=prot_ok["pins_stale"],
    )
    assert "skipped_expire_reason" not in res_ok
    assert any("expire_snapshots" in q for q in sql_calls)


# ---------------------------------------------------------------------------
# I4 & I5: IAM Least Privilege, Serving Auth Template & Durability Runbook
# ---------------------------------------------------------------------------


def test_i4_i5_iam_policies_ro_template_and_durability_runbook():
    iam_text = (REPO_ROOT / "infra/iam/least_privilege_policies.md").read_text(encoding="utf-8")
    assert "jobs/*" in iam_text
    assert "scripts/*" not in iam_text
    assert '"s3:ListBucket"' in iam_text
    assert '"s3:prefix"' in iam_text
    assert "active_pins.json" in iam_text
    for action in (
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:CreateTable",
        "glue:GetTable",
        "glue:GetTables",
        "glue:UpdateTable",
        "glue:DeleteTable",
        "glue:GetPartitions",
    ):
        assert action in iam_text
    assert "serving/clickhouse/init_ro_user.sql.template" in iam_text

    ro_tpl = (REPO_ROOT / "serving/clickhouse/init_ro_user.sql.template").read_text(encoding="utf-8")
    assert "CREATE USER IF NOT EXISTS wiki_obs_ro" in ro_tpl
    assert "readonly = 1" in ro_tpl
    assert "GRANT SELECT ON wiki_obs.* TO wiki_obs_ro" in ro_tpl

    runbook_path = REPO_ROOT / "infra/runbooks/serving_durability_and_recovery.md"
    assert runbook_path.is_file()
    runbook = runbook_path.read_text(encoding="utf-8")
    assert "RTO" in runbook and "RPO" in runbook
    assert "Restore Drill Verification Checklist" in runbook
    assert "gp3" in runbook


# ---------------------------------------------------------------------------
# C1-C4: Honest Cost Reporting, Persistent Budget Ledger & Orphan Reconciliation
# ---------------------------------------------------------------------------


def test_c1_c4_cost_ledger_unknown_usage_persistence_concurrency_and_orphan_reconciliation(tmp_path):
    cl = _import_cost_ledger()

    # 1. C1: compute_job_cost_record records billedResourceUtilization & maps missing telemetry to "unknown" (never 0)
    known_rec = cl.compute_job_cost_record(
        total_util={"vCPUHour": 10.0, "memoryGBHour": 40.0, "storageGBHour": 100.0},
        billed_util={"vCPUHour": 12.0, "memoryGBHour": 48.0, "storageGBHour": 120.0},
        hard_cap_usd=5.0,
        published_days=2,
        rows_written=5000,
    )
    assert known_rec["usage_status"] == "known"
    assert isinstance(known_rec["estimated_usd"], float) and known_rec["estimated_usd"] > 0
    assert isinstance(known_rec["billed_usd"], float) and known_rec["billed_usd"] > known_rec["estimated_usd"]
    assert known_rec["usd_per_published_day"] == round(known_rec["estimated_usd"] / 2, 4)

    unknown_rec = cl.compute_job_cost_record(
        total_util=None,
        billed_util={},
        hard_cap_usd=3.25,
    )
    assert unknown_rec["usage_status"] == "unknown"
    assert unknown_rec["estimated_usd"] == "unknown"
    assert unknown_rec["billed_usd"] == "unknown"
    assert unknown_rec["reserved_or_spent_usd"] == 3.25

    # 2. C2: Budget persists across BudgetLedger restarts & concurrent fcntl.flock processes
    ledger_path = tmp_path / "budget_ledger.json"
    scope = "daily:2026-12-07"
    l1 = cl.BudgetLedger(ledger_path)
    l1.record_submitted(scope, "jr-1", "job-1", "app-1", hard_cap_usd=4.0, max_compute_usd=10.0)
    l1.record_completion(
        scope,
        "jr-1",
        "SUCCESS",
        total_util={"vCPUHour": 10.0, "memoryGBHour": 40.0, "storageGBHour": 0.0},
        billed_util={"vCPUHour": 10.0, "memoryGBHour": 40.0, "storageGBHour": 0.0},
        hard_cap_usd=4.0,
    )

    # New instance (restart) sees persisted spend and enforces MAX_COMPUTE_USD
    l2 = cl.BudgetLedger(ledger_path)
    s = l2.get_scope_summary(scope)
    assert s["reserved_or_spent_usd"] > 0.7

    # Concurrent workers racing for remaining budget under max_compute_usd=6.0: only 1 of 3 ($3.0 each) may pass
    with ProcessPoolExecutor(max_workers=3) as pool:
        outcomes = list(
            pool.map(
                _concurrent_ledger_worker,
                [
                    (str(ledger_path), scope, f"jr-race-{i}", 3.0, 6.0)
                    for i in range(3)
                ],
            )
        )
    assert outcomes.count("RESERVED") == 1
    assert outcomes.count("BLOCKED") == 2

    # 3. Orphan remote job reconciliation & cancel_on_abort
    orphan_ledger = cl.BudgetLedger(tmp_path / "orphan_ledger.json")
    orphan_ledger.record_submitted("exp:1", "jr-done", "j1", "app-1", hard_cap_usd=2.0)
    orphan_ledger.record_submitted("exp:1", "jr-live", "j2", "app-1", hard_cap_usd=2.0)

    class _FakeEmrClient:
        def __init__(self):
            self.cancelled: list[str] = []
            self.states = {"jr-done": "SUCCESS", "jr-live": "RUNNING"}

        def get_job_run(self, applicationId: str, jobRunId: str):
            st = self.states[jobRunId]
            if st == "SUCCESS":
                return {
                    "jobRun": {
                        "state": "SUCCESS",
                        "totalResourceUtilization": {"vCPUHour": 2.0, "memoryGBHour": 8.0, "storageGBHour": 0.0},
                        "billedResourceUtilization": {"vCPUHour": 2.5, "memoryGBHour": 10.0, "storageGBHour": 0.0},
                    }
                }
            return {"jobRun": {"state": st}}

        def cancel_job_run(self, applicationId: str, jobRunId: str):
            self.cancelled.append(jobRunId)
            self.states[jobRunId] = "CANCELLING"
            return {"applicationId": applicationId, "jobRunId": jobRunId}

    fake_emr = _FakeEmrClient()
    rec1 = orphan_ledger.reconcile_active_jobs(scope="exp:1", emr_client=fake_emr, cancel_on_abort=False)
    assert len(rec1["reconciled"]) == 1 and rec1["reconciled"][0]["job_run_id"] == "jr-done"
    assert len(rec1["active"]) == 1 and rec1["active"][0]["job_run_id"] == "jr-live"

    rec2 = orphan_ledger.reconcile_active_jobs(scope="exp:1", emr_client=fake_emr, cancel_on_abort=True)
    assert fake_emr.cancelled == ["jr-live"]
    assert rec2["cancelled"][0]["job_run_id"] == "jr-live"


def test_c1_c2_run_distributed_emr_renames_actual_to_estimated_and_dry_run_leaves_ledger_untouched(tmp_path):
    script = REPO_ROOT / "scripts/run_distributed_emr.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0

    script_text = script.read_text(encoding="utf-8")
    assert "actual_usd" not in script_text
    assert "LAST_ACTUAL_USD" not in script_text
    assert "estimated_usd" in script_text
    assert "billedResourceUtilization" in script_text

    # 1. Dry-run when BUDGET_LEDGER_PATH does not exist -> must NOT create it
    absent_ledger = tmp_path / "absent_budget_ledger.json"
    out_dir = tmp_path / "emr_dry_out"
    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "MODE": "scaleout",
        "DRY_RUN": "true",
        "OUT_DIR": str(out_dir),
        "BUDGET_LEDGER_PATH": str(absent_ledger),
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    assert not absent_ledger.exists()

    ledger_header = (out_dir / "cost_ledger.csv").read_text(encoding="utf-8").splitlines()[0]
    scale_header = (out_dir / "batch_scaleout_distributed.csv").read_text(encoding="utf-8").splitlines()[0]
    assert "estimated_usd" in ledger_header and "actual_usd" not in ledger_header
    assert "billed_vcpu_hr" in ledger_header and "billed_usd" in ledger_header
    assert "estimated_usd" in scale_header and "actual_usd" not in scale_header

    # 2. Dry-run with pre-existing BUDGET_LEDGER_PATH -> content and mtime remain untouched
    existing_ledger = tmp_path / "existing_ledger.json"
    orig_content = '{"schema_version": 1, "scopes": {}}\n'
    existing_ledger.write_text(orig_content, encoding="utf-8")
    mtime_before = existing_ledger.stat().st_mtime_ns

    res2 = subprocess.run(
        ["bash", str(script)],
        env={**env, "OUT_DIR": str(tmp_path / "emr_dry_out2"), "BUDGET_LEDGER_PATH": str(existing_ledger)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res2.returncode == 0, res2.stderr
    assert existing_ledger.read_text(encoding="utf-8") == orig_content
    assert existing_ledger.stat().st_mtime_ns == mtime_before


# ---------------------------------------------------------------------------
# Gate 2 Regression Tests (M3 Repairs)
# ---------------------------------------------------------------------------


def _import_loader_for_arg_check():
    import types as _types

    stubs = {}
    if "clickhouse_connect" not in sys.modules:
        fake_ch = _types.ModuleType("clickhouse_connect")
        fake_ch.get_client = lambda **kw: None
        stubs["clickhouse_connect"] = fake_ch
    if "pyarrow" not in sys.modules:
        fake_pa = _types.ModuleType("pyarrow")
        fake_pa.Table = object
        stubs["pyarrow"] = fake_pa
    if "pyiceberg" not in sys.modules:
        fake_pi = _types.ModuleType("pyiceberg")
        fake_expr = _types.ModuleType("pyiceberg.expressions")
        fake_expr.EqualTo = lambda col, val: (col, val)
        fake_tbl = _types.ModuleType("pyiceberg.table")
        fake_tbl.StaticTable = object
        stubs["pyiceberg"] = fake_pi
        stubs["pyiceberg.expressions"] = fake_expr
        stubs["pyiceberg.table"] = fake_tbl

    was_loaded = "serving.load_clickhouse" in sys.modules
    saved = {k: sys.modules.get(k) for k in stubs}
    sys.modules.update(stubs)
    try:
        return importlib.import_module("serving.load_clickhouse")
    finally:
        if not was_loaded:
            sys.modules.pop("serving.load_clickhouse", None)
        for k, orig in saved.items():
            if orig is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = orig


def test_regression_orchestrator_missing_hours_marked_missing_upstream_and_loader_args_parse(tmp_path):
    orch = _import_orchestrator()
    loader = _import_loader_for_arg_check()
    s3 = _ConditionalMemoryS3()

    class _FakeEMR:
        def __init__(self):
            self._seq = 0

        def start_job_run(self, **kwargs):
            self._seq += 1
            return {"jobRunId": f"jr-{self._seq}"}

        def get_job_run(self, applicationId: str, jobRunId: str):
            return {"jobRun": {"state": "SUCCESS"}}

    emr = _FakeEMR()
    journal_path = tmp_path / "journal_missing.json"

    # Run 1 at 2026-11-16T16 where manifest reports 2026-11-16T15 as missing_upstream
    run1 = "hourly-2026-11-16T16-r1"
    s3.put_object(
        Bucket="bkt",
        Key=f"wh/manifests/gold/{run1}.json",
        Body=json.dumps(
            {
                "coverage_status": "partial",
                "publication_status": "provisional",
                "missing_hours": ["2026-11-16T15:00:00Z"],
            }
        ).encode("utf-8"),
    )
    # Pre-seed 2026-11-16T15 in journal as pending so it is part of run1 catchup_hours
    j_seed = orch.RecoveryJournal(journal_path, s3_client=s3, bucket="bkt", warehouse_prefix="wh")
    j_seed.record_hour("2026-11-16T15", "pending", run_id="seed")

    serving_cmds: list[list[str]] = []

    def _runner(cmd: list[str], stage: str) -> str:
        if stage == "serving_load":
            serving_cmds.append(cmd)
            return "SYNC COMPLETE run_id=r1 generation_id=gen-1 prefix=pub_g_1_"
        return ""

    rc1, _ = orch.orchestrate(
        bucket="bkt",
        region="ap-southeast-2",
        execution_backend="emr_serverless",
        catalog_type="glue",
        warehouse_prefix="wh",
        target_hour_str="2026-11-16T16",
        run_id=run1,
        out_dir=tmp_path / "out1",
        journal_path=journal_path,
        app_id="app-1",
        execution_role_arn="arn:aws:iam::123456789012:role/emr-exec",
        probe_s3_gaps=False,
        poll_interval_seconds=0.0,
        s3_client=s3,
        emr_client=emr,
        command_runner=_runner,
        now=datetime(2026, 11, 16, 18, 0, tzinfo=timezone.utc),
    )
    assert rc1 == 0

    journal_data = orch.RecoveryJournal(journal_path).load()
    assert journal_data["hours"]["2026-11-16T15"]["status"] == "missing_upstream"
    assert journal_data["hours"]["2026-11-16T16"]["status"] == "served"

    # Verify CLI args generated for serving_load parse cleanly via serving.load_clickhouse.parse_args
    assert len(serving_cmds) == 1
    cmd_kv = {}
    extra_args = []
    for tok in serving_cmds[0]:
        if "=" in tok:
            k, v = tok.split("=", 1)
            cmd_kv[k] = v
    if "EXTRA_ARGS" in cmd_kv:
        extra_args = cmd_kv["EXTRA_ARGS"].split()
    parsed_loader = loader.parse_args(
        [
            "--bucket", cmd_kv["BUCKET"],
            "--region", cmd_kv["AWS_REGION"],
            "--catalog-type", cmd_kv["CATALOG_TYPE"],
            "--warehouse-prefix", cmd_kv["WAREHOUSE_PREFIX"],
            "--start-date", cmd_kv["START_DATE"],
            "--end-date", cmd_kv["END_DATE"],
            *extra_args,
        ]
    )
    assert parsed_loader.require_manifest is True
    assert parsed_loader.manifest_uri == f"s3://bkt/wh/manifests/gold/{run1}.json"
    assert parsed_loader.fence_token == 1

    # Run 2 at 2026-11-16T17 with probe_s3_gaps=False MUST still retry 2026-11-16T15 (missing_upstream)
    run2 = "hourly-2026-11-16T17-r2"
    s3.put_object(
        Bucket="bkt",
        Key=f"wh/manifests/gold/{run2}.json",
        Body=json.dumps({"coverage_status": "partial", "publication_status": "provisional", "missing_hours": []}).encode("utf-8"),
    )
    rc2, sum2 = orch.orchestrate(
        bucket="bkt",
        region="ap-southeast-2",
        execution_backend="emr_serverless",
        catalog_type="glue",
        warehouse_prefix="wh",
        target_hour_str="2026-11-16T17",
        run_id=run2,
        out_dir=tmp_path / "out2",
        journal_path=journal_path,
        app_id="app-1",
        execution_role_arn="arn:aws:iam::123456789012:role/emr-exec",
        probe_s3_gaps=False,
        poll_interval_seconds=0.0,
        s3_client=s3,
        emr_client=emr,
        command_runner=_runner,
        now=datetime(2026, 11, 16, 19, 0, tzinfo=timezone.utc),
    )
    assert rc2 == 0
    assert sum2["catchup_hours"] == ["2026-11-16T15", "2026-11-16T17"]
    assert orch.RecoveryJournal(journal_path).load()["hours"]["2026-11-16T15"]["status"] == "served"


def test_regression_run_distributed_emr_json_spaces_and_cleanup_reconciles_daily_scope(tmp_path):
    from datetime import timezone as _tz
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading

    cl = _import_cost_ledger()
    daily_scope = f"daily:{datetime.now(_tz.utc).strftime('%Y-%m-%d')}"
    ledger_path = tmp_path / "budget_ledger.json"

    # Pre-seed an orphan SUBMITTED job in DAILY_SCOPE (different from BUDGET_SCOPE=experiment:smoke-reconcile)
    seed_ledger = cl.BudgetLedger(ledger_path)
    seed_ledger.record_submitted(
        scope=daily_scope,
        job_run_id="jr-orphan-daily",
        job_name="orphan-job",
        app_id="app-test",
        hard_cap_usd=1.25,
    )

    orphan_polls = {"n": 0}

    class _EmrHandler(BaseHTTPRequestHandler):
        def do_PUT(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            self.send_response(200)
            self.send_header("ETag", '"test-artifact"')
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            body = json.dumps({"jobRunId": "jr-" + request["name"], "applicationId": "app-test",
                               "arn": "arn:aws:emr-serverless:ap-southeast-2:123456789012:/applications/app-test/jobruns/test"}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if "/jobruns/jr-orphan-daily" in self.path:
                orphan_polls["n"] += 1
                # Return RUNNING on startup reconcile, then SUCCESS on cleanup_on_exit reconcile!
                state = "RUNNING" if orphan_polls["n"] == 1 else "SUCCESS"
                payload = {
                    "jobRun": {
                        "jobRunId": "jr-orphan-daily",
                        "state": state,
                        "totalResourceUtilization": {"vCPUHour": 1.0, "memoryGBHour": 4.0, "storageGBHour": 0.0},
                        "billedResourceUtilization": {"vCPUHour": 1.0, "memoryGBHour": 4.0, "storageGBHour": 0.0},
                    }
                }
            else:
                payload = {"jobRun": {"state": "SUCCESS"}}
            body = json.dumps(payload, indent=2).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _EmrHandler)
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    try:
        bin_dir = tmp_path / "bin"
        bin_dir.mkdir(parents=True)
        # Shim sleep -> instant no-op so poll loop does not wait 15s
        sleep_shim = bin_dir / "sleep"
        sleep_shim.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        sleep_shim.chmod(0o755)

        # Shim docker aws-cli returning pretty-printed JSON with spaces in utilization dicts
        docker_shim = bin_dir / "docker"
        docker_shim.write_text(
            """#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
if "start-job-run" in args:
    name = args[args.index("--name") + 1] if "--name" in args else "job"
    print(f"jr-{name}")
elif "get-job-run" in args:
    if "--query" in args and "jobRun.state" in args:
        print("SUCCESS")
    else:
        print(json.dumps({
            "state": "SUCCESS",
            "totalResourceUtilization": {"vCPUHour": 1.5, "memoryGBHour": 6.0, "storageGBHour": 10.0},
            "billedResourceUtilization": {"vCPUHour": 2.0, "memoryGBHour": 8.0, "storageGBHour": 10.0},
        }, indent=2))
sys.exit(0)
""",
            encoding="utf-8",
        )
        docker_shim.chmod(0o755)

        aws_cfg = tmp_path / "aws_config"
        aws_cfg.write_text("[profile test-prof]\nregion = ap-southeast-2\n", encoding="utf-8")
        aws_creds = tmp_path / "aws_creds"
        aws_creds.write_text(
            "[test-prof]\naws_access_key_id = test\naws_secret_access_key = test\n",
            encoding="utf-8",
        )

        out_dir = tmp_path / "emr_live_shim_out"
        env = {
            **os.environ,
            "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
            "BUCKET": "wiki-obs-test",
            "APP_ID": "app-test",
            "EXECUTION_ROLE_ARN": "arn:aws:iam::123456789012:role/emr-exec",
            "MODE": "smoke",
            "DRY_RUN": "false",
            "RUN_ID": "smoke-reconcile",
            "BUDGET_SCOPE": "experiment:smoke-reconcile",
            "BUDGET_LEDGER_PATH": str(ledger_path),
            "OUT_DIR": str(out_dir),
            "AWS_PROFILE": "test-prof",
            "AWS_CONFIG_FILE": str(aws_cfg),
            "AWS_SHARED_CREDENTIALS_FILE": str(aws_creds),
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_ENDPOINT_URL": f"http://127.0.0.1:{server.server_port}",
        }
        script = REPO_ROOT / "scripts/run_distributed_emr.sh"
        res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
        assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"

        # 1. Utilization JSON with spaces parsed cleanly -> cost_ledger.csv has known estimated_usd & billed_usd
        csv_lines = (out_dir / "cost_ledger.csv").read_text(encoding="utf-8").splitlines()
        assert len(csv_lines) == 3  # header + smoke-silver + smoke-gold
        assert ",known," in csv_lines[1] and ",known," in csv_lines[2]
        assert "unknown" not in csv_lines[1].split(",")[13]

        # 2. cleanup_on_exit reconciled DAILY_SCOPE (jr-orphan-daily queried twice: startup RUNNING -> exit SUCCESS)
        assert orphan_polls["n"] >= 2
        final_ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
        assert final_ledger["scopes"][daily_scope]["jobs"]["jr-orphan-daily"]["state"] == "SUCCESS"
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# R5: Git Hygiene — Excluded Reference Docs Never Tracked or Staged
# ---------------------------------------------------------------------------


def test_r5_excluded_reference_files_never_tracked_or_staged():
    excluded_exact = {
        "somenote.md",
        "somenotes.md",
        "architecture.pdf",
        "FINAL_HANDOFF.md",
        "task.md",
        "diff.md",
        "agent_prompt.md",
        "BDSP_6_Project_Topics_2026.pdf",
        "wikipedia_attention_observatory.md",
    }

    is_git = subprocess.run(
        ["git", "rev-parse", "--is-inside-work-tree"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    if is_git.returncode == 0 and is_git.stdout.strip() == "true":
        tracked = subprocess.run(
            ["git", "ls-files"], cwd=str(REPO_ROOT), capture_output=True, text=True, check=True
        ).stdout.splitlines()
        staged = subprocess.run(
            ["git", "diff", "--cached", "--name-only"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            check=True,
        ).stdout.splitlines()
        check_sets = (("tracked", tracked), ("staged", staged))
    else:
        skip_dirs = {".venv", "__pycache__", ".pytest_cache", ".ruff_cache"}
        exported = [
            p.relative_to(REPO_ROOT).as_posix()
            for p in REPO_ROOT.rglob("*")
            if p.is_file() and not any(part in skip_dirs for part in p.relative_to(REPO_ROOT).parts)
        ]
        check_sets = (("exported", exported),)

    for label, paths in check_sets:
        for p in paths:
            assert p not in excluded_exact, f"Forbidden R5 file {p} is {label}"
            assert not p.startswith((".agent/", ".agents/", "results/")), (
                f"Forbidden R5 internal path {p} is {label}"
            )


def test_expired_lease_cannot_be_resurrected_without_new_fence():
    orch = _import_orchestrator()
    s3 = _ConditionalMemoryS3()
    now = datetime(2026, 12, 7, 10, tzinfo=timezone.utc)
    mgr = orch.S3LeaseManager(s3, bucket="test", warehouse_prefix="warehouse")
    first = mgr.acquire(owner_id="owner", ttl_seconds=60, now=now)
    with pytest.raises(orch.LeaseLostError, match="Expired"):
        mgr.renew(owner_id="owner", fence_token=first["fence_token"], now=now + timedelta(seconds=60))
    second = mgr.acquire(owner_id="owner", ttl_seconds=60, now=now + timedelta(seconds=61))
    assert second["fence_token"] > first["fence_token"]


def test_heartbeat_renews_during_work_and_propagates_loss():
    import threading

    orch = _import_orchestrator()
    renewed = threading.Event()
    failed = threading.Event()

    class Manager:
        calls = 0

        def renew(self, **kwargs):
            self.calls += 1
            if self.calls == 1:
                renewed.set()
                return
            failed.set()
            raise orch.LeaseLostError("stolen")

    manager = Manager()
    heartbeat = orch.LeaseHeartbeat(manager, "owner", 1, 0.03)
    heartbeat.start()
    try:
        assert renewed.wait(2), "No renewal while foreground work is idle"
        assert failed.wait(2), "Heartbeat did not observe lease loss"
    finally:
        heartbeat.close()
    with pytest.raises(orch.LeaseLostError, match="heartbeat failed"):
        heartbeat.check()
    assert not heartbeat._thread.is_alive()
