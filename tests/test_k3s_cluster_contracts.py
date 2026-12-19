"""Contract tests for 4-node k3s Kubernetes manifests, object storage helpers, and runners."""
from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_k8s_manifests_enforce_multinode_anti_affinity_and_safety():
    k8s_dir = REPO_ROOT / "infra/k8s"
    expected = {
        "namespace.yaml",
        "spark-master.yaml",
        "spark-workers.yaml",
        "kafka.yaml",
        "clickhouse.yaml",
        "dashboard.yaml",
    }
    assert expected <= {p.name for p in k8s_dir.iterdir()}

    workers_yaml = (k8s_dir / "spark-workers.yaml").read_text(encoding="utf-8")
    assert "podAntiAffinity:" in workers_yaml
    assert "requiredDuringSchedulingIgnoredDuringExecution:" in workers_yaml
    assert "topologyKey: kubernetes.io/hostname" in workers_yaml
    assert "wiki-obs/role" in workers_yaml
    assert "hostNetwork: true" in workers_yaml
    assert "imagePullPolicy: Never" in workers_yaml

    master_yaml = (k8s_dir / "spark-master.yaml").read_text(encoding="utf-8")
    assert "nodeSelector:" in master_yaml
    assert "wiki-obs/role: server" in master_yaml

    kafka_yaml = (k8s_dir / "kafka.yaml").read_text(encoding="utf-8")
    assert "PRIVATE://$(CONTROL_PRIVATE_IP):19092" in kafka_yaml
    assert "replicas: 0" in kafka_yaml
    assert "persistentVolumeClaim:" in kafka_yaml and "claimName: kafka-data" in kafka_yaml
    assert "type: Recreate" in kafka_yaml
    assert "mountPath: /var/lib/kafka/data" in kafka_yaml
    assert "/var/lib/kafka/data/kraft-combined-logs" in kafka_yaml

    clickhouse_yaml = (k8s_dir / "clickhouse.yaml").read_text(encoding="utf-8")
    assert "persistentVolumeClaim:" in clickhouse_yaml and "claimName: clickhouse-data" in clickhouse_yaml
    assert "type: Recreate" in clickhouse_yaml
    assert "emptyDir:" not in clickhouse_yaml

    for mf in k8s_dir.glob("*.yaml"):
        text = mf.read_text(encoding="utf-8")
        assert "\t" not in text, f"Tabs are invalid in YAML ({mf.name})"
        assert "namespace: wiki-obs" in text or mf.name == "namespace.yaml"
        assert not re.search(r"\b\d{12}\b", text)


def test_s3_compatible_endpoint_portability_helpers(monkeypatch):
    from processing.common.s3a import apply_s3a_configs

    class _BuilderStub:
        def __init__(self) -> None:
            self.configs: dict[str, str] = {}

        def config(self, key: str, val: str):
            self.configs[key] = val
            return self

    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)

    default_store = apply_s3a_configs(_BuilderStub(), "sg-sin-1", fast_upload=True)
    assert default_store.configs["spark.hadoop.fs.s3a.endpoint"] == "https://sg-sin-1.linodeobjects.com"
    assert default_store.configs["spark.hadoop.fs.s3a.path.style.access"] == "true"

    monkeypatch.setenv("S3_ENDPOINT", "http://127.0.0.1:9000")
    b_local = apply_s3a_configs(_BuilderStub(), "sg-sin-1", fast_upload=True)
    assert b_local.configs["spark.hadoop.fs.s3a.endpoint"] == "http://127.0.0.1:9000"
    assert b_local.configs["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert b_local.configs["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"


def test_cloud_final_acceptance_runner_syntax():
    script = REPO_ROOT / "scripts/run_cloud_final_acceptance.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0
    text = script.read_text(encoding="utf-8")
    assert "--verify-active-generation" in text


def test_shared_time_s3_and_spark_utils_contracts(monkeypatch):
    import argparse
    from datetime import date, datetime, timezone
    from processing.common import s3a, spark_utils, time_utils

    # time_utils
    assert time_utils.parse_utc_date("2026-11-01") == date(2026, 11, 1)
    assert time_utils.parse_utc_hour("2026-11-01T05") == datetime(2026, 11, 1, 5, tzinfo=timezone.utc)
    assert time_utils.parse_utc_hour("2026-11-01T05:30Z", allow_iso_suffix=True) == datetime(
        2026, 11, 1, 5, 30, tzinfo=timezone.utc
    )
    with pytest.raises(argparse.ArgumentTypeError):
        time_utils.parse_utc_date("2026/11/01")
    with pytest.raises(argparse.ArgumentTypeError):
        time_utils.parse_utc_hour("2026-11-01")
    hrs = list(
        time_utils.iter_hours(
            datetime(2026, 11, 1, 23, tzinfo=timezone.utc),
            datetime(2026, 11, 2, 1, tzinfo=timezone.utc),
        )
    )
    assert [h.hour for h in hrs] == [23, 0, 1]
    assert time_utils.coerce_utc_datetime("2026-11-01T00:00:00Z") == datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
    assert time_utils.coerce_utc_datetime("") is None

    # s3a helpers
    key = s3a.build_s3_key(datetime(2026, 11, 1, 5, tzinfo=timezone.utc))
    assert key == "raw/pageviews/year=2026/month=11/day=01/hour=05/pageviews-20261101-050000.gz"

    class _FakeRespErr(Exception):
        def __init__(self, status: int, code: str) -> None:
            super().__init__(code)
            self.response = {"ResponseMetadata": {"HTTPStatusCode": status}, "Error": {"Code": code}}

    assert s3a.is_s3_not_found_error(_FakeRespErr(404, "NoSuchKey")) is True
    assert s3a.is_s3_not_found_error(RuntimeError("AccessDenied")) is False
    assert s3a.is_s3_precondition_error(_FakeRespErr(412, "PreconditionFailed")) is True
    assert s3a.is_s3_precondition_error(RuntimeError("timeout")) is False

    # spark_utils wiring & retry
    class _BuilderStub:
        def __init__(self) -> None:
            self.configs: dict[str, str] = {}

        def appName(self, name: str):
            self.configs["spark.app.name"] = name
            return self

        def config(self, k: str, v: str):
            self.configs[k] = v
            return self

        def getOrCreate(self):
            return self.configs

    class _SparkStub:
        builder = _BuilderStub()

    monkeypatch.setattr(spark_utils, "SparkSession", _SparkStub)
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("AWS_ENDPOINT_URL_S3", raising=False)

    cfg = spark_utils.create_iceberg_spark_session(
        "bkt",
        "sg-sin-1",
        "test-app",
        shuffle_partitions=16,
        dynamic_partition_overwrite=True,
        source_warehouse_prefix="src-wh",
    )
    assert cfg["spark.sql.catalog.lakehouse.warehouse"] == "s3a://bkt/iceberg-warehouse"
    assert cfg["spark.sql.catalog.source_lakehouse.warehouse"] == "s3a://bkt/src-wh"
    assert cfg["spark.sql.shuffle.partitions"] == "16"
    assert cfg["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    assert cfg["spark.hadoop.fs.s3a.endpoint"] == "https://sg-sin-1.linodeobjects.com"

    attempts = {"n": 0}

    def _flaky():
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise RuntimeError("CommitFailedException: branch main has changed")
        return "ok"

    assert spark_utils.run_with_iceberg_retry(_flaky, max_retries=2, base_delay=0.0) == "ok"
    assert attempts["n"] == 2

    # REST catalog wiring
    import types

    monkeypatch.setattr(spark_utils, "SparkSession", types.SimpleNamespace(builder=_BuilderStub()))
    with pytest.raises(ValueError, match="ICEBERG_CATALOG_URI"):
        spark_utils.create_iceberg_spark_session("bkt", "sg-sin-1", "rest-missing", catalog_type="rest")

    rest_cfg = spark_utils.create_iceberg_spark_session(
        "bkt",
        "sg-sin-1",
        "rest-app",
        catalog_type="rest",
        catalog_uri="http://polaris:8181",
        source_warehouse_prefix="src-wh",
    )
    assert rest_cfg["spark.sql.catalog.lakehouse.type"] == "rest"
    assert rest_cfg["spark.sql.catalog.lakehouse.uri"] == "http://polaris:8181"
    assert rest_cfg["spark.sql.catalog.lakehouse.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert rest_cfg["spark.sql.catalog.lakehouse.s3.endpoint"] == "https://sg-sin-1.linodeobjects.com"
    assert rest_cfg["spark.sql.catalog.source_lakehouse.type"] == "rest"
    assert rest_cfg["spark.sql.catalog.source_lakehouse.uri"] == "http://polaris:8181"
