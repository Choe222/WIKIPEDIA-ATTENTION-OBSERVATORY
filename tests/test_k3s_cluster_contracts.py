"""Contract tests for 4-node k3s Kubernetes Terraform IaC, manifests, and runners."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_k3s_terraform_stack_safety_invariants():
    tf_dir = REPO_ROOT / "infra/k3s-cluster"
    expected_files = {"versions.tf", "variables.tf", "main.tf", "outputs.tf", "terraform.tfvars.example"}
    assert expected_files <= {p.name for p in tf_dir.iterdir()}

    main_tf = (tf_dir / "main.tf").read_text(encoding="utf-8")
    vars_tf = (tf_dir / "variables.tf").read_text(encoding="utf-8")

    # Security & compliance checks
    assert 'http_tokens                 = "required"' in main_tf
    assert "encrypted             = true" in main_tf
    assert 'instance_initiated_shutdown_behavior = "terminate"' in main_tf
    assert 'Project = "wiki-obs"' in main_tf
    assert "var.auto_shutdown_minutes < 600" in vars_tf
    assert "var.root_volume_size_gb >= 20 && var.root_volume_size_gb <= 100" in vars_tf

    # Never embed real private AWS account IDs or secret keys in infra files (Canonical public AMI owner is allowed)
    for tf_file in tf_dir.glob("*"):
        if tf_file.is_file():
            content = tf_file.read_text(encoding="utf-8")
            scrubbed = content.replace("099720109477", "")
            assert not re.search(r"\b\d{12}\b", scrubbed), f"Unexpected 12-digit ID in {tf_file.name}"
            assert "AKIA" not in content and "ASIA" not in content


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


def test_k3s_cluster_lifecycle_dry_run_and_validation():
    from scripts.k3s_cluster_lifecycle import build_cluster_plan

    plan = build_cluster_plan(
        run_id="test-k3s-plan",
        region="ap-southeast-2",
        instance_type="m6i.large",
        worker_count=3,
        root_volume_gb=50,
        auto_shutdown_minutes=540,
    )
    assert plan["total_nodes"] == 4
    assert plan["total_vcpus"] == 8
    assert plan["auto_shutdown_minutes"] < 600
    assert plan["creates_resources"] is False

    with pytest.raises(ValueError, match="< 10h"):
        build_cluster_plan(
            run_id="bad",
            region="ap-southeast-2",
            instance_type="m6i.large",
            worker_count=3,
            root_volume_gb=50,
            auto_shutdown_minutes=600,
        )

    res = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts/k3s_cluster_lifecycle.py"), "dry-run", "--run-id", "cli-test"],
        env={**os.environ, "AWS_EC2_METADATA_DISABLED": "true"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    cli_plan = json.loads(res.stdout)
    assert cli_plan["run_id"] == "cli-test"
    assert cli_plan["total_nodes"] == 4


def test_k3s_experiment_runner_syntax_and_dry_run(tmp_path):
    script = REPO_ROOT / "scripts/run_k3s_cluster_experiments.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0

    runner = script.read_text()
    assert "--ignore-manifest" not in runner
    assert "--require-manifest" in runner and "--manifest-uri" in runner
    out_dir = tmp_path / "k3s_dry"
    env = {
        **os.environ,
        "BUCKET": "wiki-obs-test",
        "RUN_ID": "k3s-dry-test",
        "DRY_RUN": "true",
        "OUT_DIR": str(out_dir),
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    res = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr
    plan = json.loads((out_dir / "k3s_experiment_plan.json").read_text(encoding="utf-8"))
    assert plan["dry_run"] is True
    assert plan["creates_resources"] is False
    assert plan["catalog_type"] == "hadoop"
    assert plan["cluster_plan"]["total_nodes"] == 4
    assert set(["D01-D09", "AR03", "E02", "E03", "E06", "O01-O02-O06", "E04", "E05", "E01", "Q04", "A04", "A06", "V01-V03"]) <= set(plan["experiments"])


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

    b_aws = apply_s3a_configs(_BuilderStub(), "ap-southeast-2", fast_upload=True)
    assert b_aws.configs["spark.hadoop.fs.s3a.endpoint"] == "s3.ap-southeast-2.amazonaws.com"
    assert "spark.hadoop.fs.s3a.path.style.access" not in b_aws.configs

    monkeypatch.setenv("S3_ENDPOINT", "https://sg-sin-1.linodeobjects.com")
    b_linode = apply_s3a_configs(_BuilderStub(), "sg-sin-1", fast_upload=True)
    assert b_linode.configs["spark.hadoop.fs.s3a.endpoint"] == "https://sg-sin-1.linodeobjects.com"
    assert b_linode.configs["spark.hadoop.fs.s3a.path.style.access"] == "true"


def test_cloud_final_acceptance_runner_syntax():
    script = REPO_ROOT / "scripts/run_cloud_final_acceptance.sh"
    assert subprocess.run(["bash", "-n", str(script)], check=False).returncode == 0
    text = script.read_text(encoding="utf-8")
    assert "--verify-active-generation" in text
