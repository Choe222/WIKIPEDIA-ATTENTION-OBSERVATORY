#!/usr/bin/env python3
"""Provision, inspect, and terminate a 4-node k3s Kubernetes cluster on AWS EC2."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time
from typing import Any


ON_DEMAND_USD_HR = {
    "t3.medium": 0.0528,
    "m6i.large": 0.12,
    "m7i-flex.large": 0.1197,
    "m6i.xlarge": 0.24,
    "m6i.2xlarge": 0.48,
    "r6i.large": 0.1512,
    "r6a.large": 0.1361,
    "r7i.large": 0.1588,
    "r5.large": 0.151,
    "c6i.large": 0.102,
    "c6i.xlarge": 0.204,
}
VCPU_PER_INSTANCE = {
    "t3.medium": 2,
    "m6i.large": 2,
    "m7i-flex.large": 2,
    "m6i.xlarge": 4,
    "m6i.2xlarge": 8,
    "r6i.large": 2,
    "r6a.large": 2,
    "r7i.large": 2,
    "r5.large": 2,
    "c6i.large": 2,
    "c6i.xlarge": 4,
}


def build_cluster_plan(
    *,
    run_id: str,
    region: str,
    instance_type: str,
    worker_count: int,
    root_volume_gb: int,
    auto_shutdown_minutes: int,
) -> dict[str, Any]:
    """Return cluster topology and conservative hourly cost estimate without AWS calls."""
    if worker_count < 1 or worker_count > 7:
        raise ValueError("worker_count must be between 1 and 7")
    if auto_shutdown_minutes < 30 or auto_shutdown_minutes >= 600:
        raise ValueError("auto_shutdown_minutes must be in [30, 599] (< 10h)")
    if root_volume_gb < 20 or root_volume_gb > 100:
        raise ValueError("root_volume_gb must be in [20, 100]")

    total_nodes = 1 + int(worker_count)
    vcpus_per_node = VCPU_PER_INSTANCE.get(instance_type, 2)
    total_vcpus = total_nodes * vcpus_per_node
    per_node_usd = ON_DEMAND_USD_HR.get(instance_type, 0.12)
    hourly_compute_usd = round(total_nodes * per_node_usd, 4)
    ceiling_hours = round(auto_shutdown_minutes / 60.0, 2)
    return {
        "dry_run": True,
        "creates_resources": False,
        "run_id": run_id,
        "aws_region": region,
        "instance_type": instance_type,
        "server_nodes": 1,
        "agent_nodes": int(worker_count),
        "total_nodes": total_nodes,
        "total_vcpus": total_vcpus,
        "root_volume_gb_per_node": int(root_volume_gb),
        "auto_shutdown_minutes": int(auto_shutdown_minutes),
        "estimated_hourly_usd": hourly_compute_usd,
        "max_window_compute_usd": round(hourly_compute_usd * ceiling_hours, 2),
        "kubernetes_distribution": "k3s v1.31.4+k3s1",
        "anti_affinity": "requiredDuringSchedulingIgnoredDuringExecution on kubernetes.io/hostname",
    }


def _boto_session(region: str, profile: str = ""):
    import boto3

    kwargs: dict[str, Any] = {"region_name": region}
    if profile:
        kwargs["profile_name"] = profile
    return boto3.Session(**kwargs)


def _discover_network_and_ami(ec2_client, ssh_sg_name: str = "launch-wizard-1") -> dict[str, Any]:
    vpcs = ec2_client.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"]
    if not vpcs:
        raise RuntimeError("No default VPC found in target region")
    vpc_id = vpcs[0]["VpcId"]

    subnets = ec2_client.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [vpc_id]}])["Subnets"]
    if not subnets:
        raise RuntimeError(f"No subnets found in default VPC {vpc_id}")
    subnet_id = sorted(subnets, key=lambda s: s["AvailabilityZone"])[0]["SubnetId"]

    sgs = ec2_client.describe_security_groups(Filters=[{"Name": "vpc-id", "Values": [vpc_id]}])["SecurityGroups"]
    by_name = {sg["GroupName"]: sg["GroupId"] for sg in sgs}
    if "default" not in by_name:
        raise RuntimeError(f"Missing default security group in VPC {vpc_id}")
    if ssh_sg_name not in by_name:
        raise RuntimeError(f"Missing SSH security group '{ssh_sg_name}' in VPC {vpc_id}")

    images = ec2_client.describe_images(
        Owners=["099720109477"],
        Filters=[
            {"Name": "name", "Values": ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]},
            {"Name": "state", "Values": ["available"]},
        ],
    )["Images"]
    if not images:
        raise RuntimeError("No Ubuntu 24.04 gp3 AMI found")
    ami_id = sorted(images, key=lambda img: img["CreationDate"])[-1]["ImageId"]

    return {
        "vpc_id": vpc_id,
        "subnet_id": subnet_id,
        "default_sg_id": by_name["default"],
        "ssh_sg_id": by_name[ssh_sg_name],
        "ami_id": ami_id,
    }


def _server_user_data(
    *,
    ssh_pub_key: str,
    k3s_token: str,
    k3s_version: str,
    auto_shutdown_minutes: int,
) -> str:
    return f"""#!/usr/bin/env bash
set -euxo pipefail
shutdown -h +{int(auto_shutdown_minutes)} "Auto-terminate k3s server watchdog"

fallocate -l 4G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=4096
chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab

mkdir -p /home/ubuntu/.ssh
cat <<'KEYEOF' >> /home/ubuntu/.ssh/authorized_keys
{ssh_pub_key.strip()}
KEYEOF
chmod 700 /home/ubuntu/.ssh && chmod 600 /home/ubuntu/.ssh/authorized_keys
chown -R ubuntu:ubuntu /home/ubuntu/.ssh

apt-get update -y
apt-get install -y ca-certificates curl gnupg git make tmux jq unzip python3
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
chmod a+r /etc/apt/keyrings/docker.gpg
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu noble stable" \
  > /etc/apt/sources.list.d/docker.list
apt-get update -y
apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
usermod -aG docker ubuntu

PRIVATE_IP=$(hostname -I | awk '{{print $1}}')
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="{k3s_version}" K3S_TOKEN="{k3s_token}" sh -s - server \
  --node-ip="$PRIVATE_IP" \
  --node-label="wiki-obs/role=server" \
  --disable=traefik \
  --write-kubeconfig-mode=644
mkdir -p /home/ubuntu/.kube
cp /etc/rancher/k3s/k3s.yaml /home/ubuntu/.kube/config
chown -R ubuntu:ubuntu /home/ubuntu/.kube
touch /tmp/wiki-obs-server-ready
"""


def _agent_user_data(
    *,
    ssh_pub_key: str,
    server_private_ip: str,
    k3s_token: str,
    k3s_version: str,
    auto_shutdown_minutes: int,
) -> str:
    return f"""#!/usr/bin/env bash
set -euxo pipefail
shutdown -h +{int(auto_shutdown_minutes)} "Auto-terminate k3s agent watchdog"

fallocate -l 4G /swapfile || dd if=/dev/zero of=/swapfile bs=1M count=4096
chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab

mkdir -p /home/ubuntu/.ssh
cat <<'KEYEOF' >> /home/ubuntu/.ssh/authorized_keys
{ssh_pub_key.strip()}
KEYEOF
chmod 700 /home/ubuntu/.ssh && chmod 600 /home/ubuntu/.ssh/authorized_keys
chown -R ubuntu:ubuntu /home/ubuntu/.ssh

apt-get update -y
apt-get install -y ca-certificates curl

PRIVATE_IP=$(hostname -I | awk '{{print $1}}')
for _ in $(seq 1 90); do
  if curl -kfsS "https://{server_private_ip}:6443/cacerts" >/dev/null 2>&1; then
    break
  fi
  sleep 5
done

curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="{k3s_version}" \
  K3S_URL="https://{server_private_ip}:6443" \
  K3S_TOKEN="{k3s_token}" \
  sh -s - agent --node-ip="$PRIVATE_IP" --node-label="wiki-obs/role=worker"
touch /tmp/wiki-obs-agent-ready
"""


def _list_cluster_instances(ec2_client, run_id: str = "") -> list[dict[str, Any]]:
    filters = [
        {"Name": "tag:Cluster", "Values": ["wiki-obs-k3s"]},
        {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]},
    ]
    if run_id:
        filters.append({"Name": "tag:RunId", "Values": [run_id]})
    resv = ec2_client.describe_instances(Filters=filters)["Reservations"]
    out: list[dict[str, Any]] = []
    for r in resv:
        for inst in r["Instances"]:
            tags = {t["Key"]: t["Value"] for t in inst.get("Tags", [])}
            out.append(
                {
                    "instance_id": inst["InstanceId"],
                    "instance_type": inst["InstanceType"],
                    "state": inst["State"]["Name"],
                    "private_ip": inst.get("PrivateIpAddress", ""),
                    "public_ip": inst.get("PublicIpAddress", ""),
                    "az": inst.get("Placement", {}).get("AvailabilityZone", ""),
                    "role": tags.get("Role", ""),
                    "run_id": tags.get("RunId", ""),
                    "name": tags.get("Name", ""),
                }
            )
    return out


def _ssh_cmd(key_path: Path, host: str, remote_cmd: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "ssh",
            "-o", "StrictHostKeyChecking=no",
            "-o", "UserKnownHostsFile=/dev/null",
            "-o", "ConnectTimeout=10",
            "-i", str(key_path),
            f"ubuntu@{host}",
            remote_cmd,
        ],
        capture_output=True,
        text=True,
        check=check,
    )


def cmd_launch(args: argparse.Namespace) -> int:
    sess = _boto_session(args.region, args.profile)
    ec2 = sess.client("ec2", region_name=args.region)
    sq = sess.client("service-quotas", region_name=args.region)

    plan = build_cluster_plan(
        run_id=args.run_id,
        region=args.region,
        instance_type=args.instance_type,
        worker_count=args.worker_count,
        root_volume_gb=args.root_volume_gb,
        auto_shutdown_minutes=args.auto_shutdown_minutes,
    )
    existing = _list_cluster_instances(ec2)
    if existing:
        raise RuntimeError(f"Refusing launch: active wiki-obs-k3s instances exist: {existing}")

    quota_vcpu = float(
        sq.get_service_quota(ServiceCode="ec2", QuotaCode="L-1216C47A")["Quota"]["Value"]
    )
    if plan["total_vcpus"] > quota_vcpu:
        raise RuntimeError(f"Requested {plan['total_vcpus']} vCPU exceeds EC2 quota {quota_vcpu}")

    topo = _discover_network_and_ami(ec2, ssh_sg_name=args.ssh_sg_name)
    out_dir = Path(args.out_dir or f"results/{args.run_id}")
    out_dir.mkdir(parents=True, exist_ok=True)

    key_path = Path(args.key_path or f"/tmp/wiki-obs-k3s-{args.run_id}.pem")
    if key_path.exists():
        key_path.unlink()
    pub_path = Path(f"{key_path}.pub")
    if pub_path.exists():
        pub_path.unlink()
    subprocess.run(
        ["ssh-keygen", "-t", "ed25519", "-N", "", "-f", str(key_path)],
        check=True,
        capture_output=True,
        text=True,
    )
    os.chmod(key_path, 0o600)
    ssh_pub_key = pub_path.read_text(encoding="utf-8").strip()
    k3s_token = secrets.token_hex(24)

    common_tags = [
        {"Key": "Project", "Value": "wiki-obs"},
        {"Key": "ManagedBy", "Value": "k3s-lifecycle"},
        {"Key": "Cluster", "Value": "wiki-obs-k3s"},
        {"Key": "RunId", "Value": args.run_id},
    ]

    created_ids: list[str] = []
    try:
        server_resp = ec2.run_instances(
            ImageId=topo["ami_id"],
            InstanceType=args.instance_type,
            MinCount=1,
            MaxCount=1,
            SubnetId=topo["subnet_id"],
            SecurityGroupIds=[topo["default_sg_id"], topo["ssh_sg_id"]],
            IamInstanceProfile={"Name": args.instance_profile},
            InstanceInitiatedShutdownBehavior="terminate",
            MetadataOptions={
                "HttpEndpoint": "enabled",
                "HttpTokens": "required",
                "HttpPutResponseHopLimit": 2,
            },
            BlockDeviceMappings=[
                {
                    "DeviceName": "/dev/sda1",
                    "Ebs": {
                        "VolumeSize": args.root_volume_gb,
                        "VolumeType": "gp3",
                        "Encrypted": True,
                        "DeleteOnTermination": True,
                    },
                }
            ],
            TagSpecifications=[
                {"ResourceType": "instance", "Tags": common_tags + [{"Key": "Name", "Value": f"wiki-obs-k3s-server-{args.run_id}"}, {"Key": "Role", "Value": "server"}]},
                {"ResourceType": "volume", "Tags": common_tags + [{"Key": "Role", "Value": "server"}]},
            ],
            UserData=_server_user_data(
                ssh_pub_key=ssh_pub_key,
                k3s_token=k3s_token,
                k3s_version=args.k3s_version,
                auto_shutdown_minutes=args.auto_shutdown_minutes,
            ),
        )
        server_id = server_resp["Instances"][0]["InstanceId"]
        created_ids.append(server_id)
        ec2.get_waiter("instance_running").wait(InstanceIds=[server_id])
        server_desc = ec2.describe_instances(InstanceIds=[server_id])["Reservations"][0]["Instances"][0]
        server_private_ip = server_desc["PrivateIpAddress"]
        server_public_ip = server_desc["PublicIpAddress"]

        agent_resp = ec2.run_instances(
            ImageId=topo["ami_id"],
            InstanceType=args.instance_type,
            MinCount=args.worker_count,
            MaxCount=args.worker_count,
            SubnetId=topo["subnet_id"],
            SecurityGroupIds=[topo["default_sg_id"]],
            IamInstanceProfile={"Name": args.instance_profile},
            InstanceInitiatedShutdownBehavior="terminate",
            MetadataOptions={
                "HttpEndpoint": "enabled",
                "HttpTokens": "required",
                "HttpPutResponseHopLimit": 2,
            },
            BlockDeviceMappings=[
                {
                    "DeviceName": "/dev/sda1",
                    "Ebs": {
                        "VolumeSize": args.root_volume_gb,
                        "VolumeType": "gp3",
                        "Encrypted": True,
                        "DeleteOnTermination": True,
                    },
                }
            ],
            TagSpecifications=[
                {"ResourceType": "instance", "Tags": common_tags + [{"Key": "Name", "Value": f"wiki-obs-k3s-worker-{args.run_id}"}, {"Key": "Role", "Value": "worker"}]},
                {"ResourceType": "volume", "Tags": common_tags + [{"Key": "Role", "Value": "worker"}]},
            ],
            UserData=_agent_user_data(
                ssh_pub_key=ssh_pub_key,
                server_private_ip=server_private_ip,
                k3s_token=k3s_token,
                k3s_version=args.k3s_version,
                auto_shutdown_minutes=args.auto_shutdown_minutes,
            ),
        )
        agent_ids = [inst["InstanceId"] for inst in agent_resp["Instances"]]
        created_ids.extend(agent_ids)
        ec2.get_waiter("instance_running").wait(InstanceIds=agent_ids)

        # Wait for SSH + k3s server bootstrap + all 1 + worker_count Ready nodes
        deadline = time.monotonic() + 600
        server_bootstrapped = False
        nodes_ready = False
        nodes_output = ""
        while time.monotonic() < deadline:
            if not server_bootstrapped:
                probe = _ssh_cmd(key_path, server_public_ip, "test -f /tmp/wiki-obs-server-ready", check=False)
                if probe.returncode == 0:
                    server_bootstrapped = True
                else:
                    time.sleep(10)
                    continue
            kctl = _ssh_cmd(
                key_path,
                server_public_ip,
                "kubectl get nodes --no-headers 2>/dev/null || true",
                check=False,
            )
            lines = [ln for ln in kctl.stdout.strip().splitlines() if ln.strip()]
            ready_count = sum(1 for ln in lines if " Ready " in f" {ln} ")
            if ready_count >= (1 + args.worker_count):
                nodes_ready = True
                nodes_output = _ssh_cmd(key_path, server_public_ip, "kubectl get nodes -o wide").stdout
                break
            time.sleep(10)

        if not nodes_ready:
            raise RuntimeError(
                f"Timed out waiting for {1 + args.worker_count} Ready k3s nodes on server {server_public_ip}"
            )

        # Copy ephemeral private key onto control server so Node 0 can distribute images to private agents
        subprocess.run(
            [
                "scp",
                "-o", "StrictHostKeyChecking=no",
                "-o", "UserKnownHostsFile=/dev/null",
                "-i", str(key_path),
                str(key_path),
                f"ubuntu@{server_public_ip}:/home/ubuntu/.ssh/cluster.pem",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        _ssh_cmd(key_path, server_public_ip, "chmod 600 /home/ubuntu/.ssh/cluster.pem")

        instances = _list_cluster_instances(ec2, run_id=args.run_id)
        inventory = {
            "run_id": args.run_id,
            "created_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": args.region,
            "instance_type": args.instance_type,
            "key_path": str(key_path),
            "server_instance_id": server_id,
            "server_public_ip": server_public_ip,
            "server_private_ip": server_private_ip,
            "agent_instance_ids": agent_ids,
            "instances": instances,
            "kubectl_nodes_wide": nodes_output,
        }
        inv_path = out_dir / "cluster_inventory.json"
        inv_path.write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(inventory, indent=2))
        return 0
    except Exception as exc:
        if created_ids and not args.keep_on_error:
            print(f"Launch failed ({exc}); terminating partial instances {created_ids}", file=sys.stderr)
            ec2.terminate_instances(InstanceIds=created_ids)
        raise


def cmd_status(args: argparse.Namespace) -> int:
    sess = _boto_session(args.region, args.profile)
    ec2 = sess.client("ec2", region_name=args.region)
    instances = _list_cluster_instances(ec2, run_id=args.run_id)
    print(json.dumps({"run_id": args.run_id or "all", "count": len(instances), "instances": instances}, indent=2))
    return 0


def cmd_teardown(args: argparse.Namespace) -> int:
    sess = _boto_session(args.region, args.profile)
    ec2 = sess.client("ec2", region_name=args.region)
    instances = _list_cluster_instances(ec2, run_id=args.run_id)
    if not instances:
        print(json.dumps({"terminated_ids": [], "remaining_active": 0}))
        return 0
    ids = [inst["instance_id"] for inst in instances]
    ec2.terminate_instances(InstanceIds=ids)
    ec2.get_waiter("instance_terminated").wait(InstanceIds=ids)
    remaining = _list_cluster_instances(ec2, run_id=args.run_id)
    payload = {"terminated_ids": ids, "remaining_active": len(remaining)}
    print(json.dumps(payload, indent=2))
    return 0 if len(remaining) == 0 else 2


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)

    for name in ("dry-run", "launch", "status", "teardown"):
        p = sub.add_parser(name)
        p.add_argument("--run-id", default=f"k3s-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}")
        p.add_argument("--region", default="ap-southeast-2")
        p.add_argument("--profile", default=os.getenv("AWS_PROFILE", "wiki-obs"))
        if name in ("dry-run", "launch"):
            p.add_argument("--instance-type", default="m6i.large")
            p.add_argument("--worker-count", type=int, default=3)
            p.add_argument("--root-volume-gb", type=int, default=50)
            p.add_argument("--auto-shutdown-minutes", type=int, default=540)
        if name == "launch":
            p.add_argument("--instance-profile", default="wiki-obs-compute-role")
            p.add_argument("--ssh-sg-name", default="launch-wizard-1")
            p.add_argument("--k3s-version", default="v1.31.4+k3s1")
            p.add_argument("--out-dir", default="")
            p.add_argument("--key-path", default="")
            p.add_argument("--keep-on-error", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.action == "dry-run":
        plan = build_cluster_plan(
            run_id=args.run_id,
            region=args.region,
            instance_type=args.instance_type,
            worker_count=args.worker_count,
            root_volume_gb=args.root_volume_gb,
            auto_shutdown_minutes=args.auto_shutdown_minutes,
        )
        print(json.dumps(plan, indent=2))
        return 0
    if args.action == "launch":
        return cmd_launch(args)
    if args.action == "status":
        return cmd_status(args)
    if args.action == "teardown":
        return cmd_teardown(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
