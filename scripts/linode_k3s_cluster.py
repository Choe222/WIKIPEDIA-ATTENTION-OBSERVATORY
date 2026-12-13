#!/usr/bin/env python3
"""Manage Linode hosts and estimate compute and storage costs."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
from typing import Any
import urllib.error
import urllib.request

API_BASE = "https://api.linode.com/v4"
CLUSTER_TAG = "wiki-obs-k3s"
DEFAULT_STATE_FILE = Path("/tmp/wiki_obs_linode_cluster.json")
DEFAULT_SSH_KEY = Path.home() / ".ssh/wiki_obs_linode_ed25519"

TYPE_HOURLY_USD = {
    "g6-standard-4": 0.072,
    "g6-standard-6": 0.144,
    "g6-standard-8": 0.288,
    "g6-standard-16": 0.576,
    "g6-dedicated-8": 0.216,
    "g6-dedicated-16": 0.432,
}


def load_token() -> str:
    token = os.environ.get("LINODE_TOKEN", "").strip()
    if token:
        return token
    token_file = os.environ.get("LINODE_TOKEN_FILE")
    if token_file:
        token = Path(token_file).expanduser().read_text(encoding="utf-8").strip()
    if not token:
        raise RuntimeError("Set LINODE_TOKEN or LINODE_TOKEN_FILE")
    return token


def api_request(
    method: str,
    path: str,
    token: str,
    payload: dict[str, Any] | None = None,
    timeout: int = 30,
) -> Any:
    url = f"{API_BASE}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Linode API {method} {path} failed HTTP {exc.code}: {body}") from exc


def ensure_ssh_key(key_path: Path) -> str:
    pub_path = Path(f"{key_path}.pub")
    if not key_path.exists() or not pub_path.exists():
        key_path.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["ssh-keygen", "-t", "ed25519", "-N", "", "-f", str(key_path), "-q"],
            check=True,
        )
    os.chmod(key_path, 0o600)
    return pub_path.read_text(encoding="utf-8").strip()


def wait_ssh(host: str, port: int = 22, timeout_sec: int = 240) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=5):
                return
        except OSError:
            time.sleep(3)
    raise TimeoutError(f"Timed out waiting for SSH on {host}:{port}")


def _resolve_ssh_cidr(explicit_cidr: str, allow_open_ssh: bool) -> str:
    cidr = explicit_cidr.strip() or os.environ.get("WIKI_OBS_SSH_CIDR", "").strip()
    if cidr:
        return cidr
    if allow_open_ssh:
        return "0.0.0.0/0"
    raise ValueError(
        "Refusing to open SSH to 0.0.0.0/0: pass --ssh-cidr <your-ip/32> "
        "(or set WIKI_OBS_SSH_CIDR, or pass --allow-open-ssh explicitly)."
    )


def _ensure_firewall(token: str, ssh_cidr: str, label: str = "wiki-obs-fw") -> int:
    fws = api_request("GET", "/networking/firewalls", token).get("data", [])
    for fw in fws:
        if fw.get("label") == label:
            return int(fw["id"])
    created = api_request(
        "POST",
        "/networking/firewalls",
        token,
        {
            "label": label,
            "tags": [CLUSTER_TAG],
            "rules": {
                "inbound_policy": "DROP",
                "outbound_policy": "ACCEPT",
                "inbound": [
                    {
                        "label": "allow-ssh",
                        "action": "ACCEPT",
                        "protocol": "TCP",
                        "ports": "22",
                        "addresses": {"ipv4": [ssh_cidr]},
                    },
                    {
                        "label": "allow-vpc-tcp",
                        "action": "ACCEPT",
                        "protocol": "TCP",
                        "ports": "1-65535",
                        "addresses": {"ipv4": ["10.20.0.0/24"]},
                    },
                    {
                        "label": "allow-vpc-udp",
                        "action": "ACCEPT",
                        "protocol": "UDP",
                        "ports": "1-65535",
                        "addresses": {"ipv4": ["10.20.0.0/24"]},
                    },
                    {
                        "label": "allow-vpc-icmp",
                        "action": "ACCEPT",
                        "protocol": "ICMP",
                        "addresses": {"ipv4": ["10.20.0.0/24"]},
                    },
                ],
            },
        },
    )
    return int(created["id"])


def _ensure_vpc(token: str, region: str, label: str = "wiki-obs-vpc") -> tuple[int, int]:
    vpcs = api_request("GET", "/vpcs", token).get("data", [])
    for v in vpcs:
        if v.get("label") == label and v.get("subnets"):
            return int(v["id"]), int(v["subnets"][0]["id"])
    created = api_request(
        "POST",
        "/vpcs",
        token,
        {
            "label": label,
            "region": region,
            "subnets": [{"label": "cluster", "ipv4": "10.20.0.0/24"}],
        },
    )
    return int(created["id"]), int(created["subnets"][0]["id"])


def cmd_up(args: argparse.Namespace) -> int:
    token = load_token()
    ssh_cidr = _resolve_ssh_cidr(
        getattr(args, "ssh_cidr", ""),
        bool(getattr(args, "allow_open_ssh", False)),
    )
    pub_key = ensure_ssh_key(Path(args.ssh_key))
    vpc_id, subnet_id = _ensure_vpc(token, args.region)
    fw_id = _ensure_firewall(token, ssh_cidr=ssh_cidr)

    existing = {
        inst["label"]: inst
        for inst in api_request("GET", "/linode/instances", token).get("data", [])
        if CLUSTER_TAG in (inst.get("tags") or [])
    }

    node_specs = [("wiki-obs-ctrl", "server", "10.20.0.10")] + [
        (f"wiki-obs-w{i}", "worker", f"10.20.0.{10 + i}")
        for i in range(1, args.workers + 1)
    ]

    nodes: list[dict[str, Any]] = []
    created_ids: list[int] = []
    state_path = Path(args.state_file)
    try:
        for label, role, vpc_ip in node_specs:
            if label in existing:
                inst = existing[label]
            else:
                root_pass = secrets.token_urlsafe(24) + "!9Aa"
                inst = api_request(
                    "POST",
                    "/linode/instances",
                    token,
                    {
                        "label": label,
                        "region": args.region,
                        "type": args.type,
                        "image": args.image,
                        "authorized_keys": [pub_key],
                        "root_pass": root_pass,
                        "tags": [CLUSTER_TAG, f"role:{role}"],
                        "firewall_id": fw_id,
                        "booted": True,
                        "interfaces": [
                            {
                                "purpose": "vpc",
                                "primary": True,
                                "subnet_id": subnet_id,
                                "ipv4": {"vpc": vpc_ip, "nat_1_1": "any"},
                            }
                        ],
                    },
                )
                created_ids.append(int(inst["id"]))
            nodes.append(
                {
                    "id": int(inst["id"]),
                    "label": label,
                    "role": role,
                    "vpc_ip": vpc_ip,
                    "public_ip": (inst.get("ipv4") or [""])[0],
                }
            )

        state = {
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": args.region,
            "type": args.type,
            "hourly_rate_usd_total": round(
                TYPE_HOURLY_USD.get(args.type, 0.0) * len(nodes), 4
            ),
            "vpc_id": vpc_id,
            "subnet_id": subnet_id,
            "firewall_id": fw_id,
            "ssh_key": str(args.ssh_key),
            "nodes": nodes,
        }
        state_path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        os.chmod(state_path, 0o600)

        # Wait inside try/except so boot or SSH timeouts roll back newly created VMs.
        deadline = time.monotonic() + 300
        for node in nodes:
            while True:
                info = api_request("GET", f"/linode/instances/{node['id']}", token)
                node["public_ip"] = (info.get("ipv4") or [""])[0]
                if info.get("status") == "running" and node["public_ip"]:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError(f"Node {node['label']} failed to reach running state")
                time.sleep(4)
            wait_ssh(node["public_ip"], 22, timeout_sec=180)
    except Exception:
        for cid in created_ids:
            try:
                api_request("DELETE", f"/linode/instances/{cid}", token)
            except Exception:
                pass
        if state_path.exists():
            state_path.unlink()
        raise

    state_path.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    os.chmod(state_path, 0o600)
    print(json.dumps(state, indent=2))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    token = load_token()
    instances = api_request("GET", "/linode/instances", token).get("data", [])
    tagged = [
        {
            "id": i["id"],
            "label": i["label"],
            "status": i["status"],
            "type": i["type"],
            "region": i["region"],
            "ipv4": i.get("ipv4"),
            "created": i.get("created"),
        }
        for i in instances
        if CLUSTER_TAG in (i.get("tags") or [])
    ]
    print(
        json.dumps(
            {
                "total_account_linodes": len(instances),
                "cluster_linodes": len(tagged),
                "nodes": tagged,
            },
            indent=2,
        )
    )
    return 0


def cmd_cost(args: argparse.Namespace) -> int:
    token = load_token()
    instances = api_request("GET", "/linode/instances", token).get("data", [])
    buckets = api_request("GET", "/object-storage/buckets", token).get("data", [])
    bucket_info = next((b for b in buckets if b.get("label") == args.bucket), None)
    storage_gb = round((bucket_info.get("size", 0) if bucket_info else 0) / (1024**3), 4)
    obj_count = int(bucket_info.get("objects", 0)) if bucket_info else 0
    obj_base_usd = 5.00
    obj_overage_usd = round(max(0.0, storage_gb - 250.0) * 0.02, 4)

    hourly_rate = float(args.hourly_rate or 0.0)
    elapsed_hours = float(args.elapsed_hours or 0.0)
    if Path(args.state_file).exists():
        st = json.loads(Path(args.state_file).read_text(encoding="utf-8"))
        if hourly_rate <= 0.0:
            hourly_rate = float(st.get("hourly_rate_usd_total", 0.0))
        if elapsed_hours <= 0.0 and st.get("created_at"):
            created_dt = datetime.fromisoformat(st["created_at"].replace("Z", "+00:00"))
            elapsed_hours = max(0.0, (datetime.now(timezone.utc) - created_dt).total_seconds() / 3600.0)
    if not math.isfinite(hourly_rate) or hourly_rate <= 0:
        raise ValueError("Provide --hourly-rate for this cluster")
    if not math.isfinite(elapsed_hours) or elapsed_hours <= 0:
        raise ValueError("Provide --elapsed-hours or a valid cluster state file")

    compute_est_usd = round(elapsed_hours * hourly_rate, 4)
    total_est_usd = round(compute_est_usd + obj_base_usd + obj_overage_usd, 4)
    report = {
        "checked_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "cloud_provider": "akamai_linode",
        "region": args.region,
        "running_linodes_total": len(instances),
        "object_storage": {
            "bucket": args.bucket,
            "objects": obj_count,
            "size_gb": storage_gb,
            "base_monthly_usd": obj_base_usd,
            "storage_overage_usd": obj_overage_usd,
        },
        "compute_usage": {
            "elapsed_hours": round(elapsed_hours, 4),
            "hourly_rate_usd": hourly_rate,
            "estimated_compute_usd": compute_est_usd,
        },
        "estimated_total_usd": total_est_usd,
        "budget_usd": args.budget_usd,
        "within_budget": total_est_usd <= args.budget_usd,
    }
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if report["within_budget"] else 1


def cmd_down(args: argparse.Namespace) -> int:
    token = load_token()
    ids_to_delete: set[int] = set()
    state: dict[str, Any] = {}
    state_path = Path(args.state_file)
    if state_path.exists():
        state = json.loads(state_path.read_text(encoding="utf-8"))
        for n in state.get("nodes", []):
            ids_to_delete.add(int(n["id"]))

    for inst in api_request("GET", "/linode/instances", token).get("data", []):
        if CLUSTER_TAG in (inst.get("tags") or []):
            ids_to_delete.add(int(inst["id"]))

    for lid in sorted(ids_to_delete):
        try:
            api_request("DELETE", f"/linode/instances/{lid}", token)
            print(f"Deleted Linode {lid}")
        except RuntimeError as exc:
            print(f"Warn deleting Linode {lid}: {exc}")

    # Confirm 0 tagged Linodes remain
    for _ in range(30):
        left = [
            i["id"]
            for i in api_request("GET", "/linode/instances", token).get("data", [])
            if int(i["id"]) in ids_to_delete or CLUSTER_TAG in (i.get("tags") or [])
        ]
        if not left:
            break
        time.sleep(3)

    # Delete firewall(s) and VPC(s)
    fw_ids = {int(state["firewall_id"])} if state.get("firewall_id") else set()
    for fw in api_request("GET", "/networking/firewalls", token).get("data", []):
        if fw.get("label") == "wiki-obs-fw" or CLUSTER_TAG in (fw.get("tags") or []):
            fw_ids.add(int(fw["id"]))
    for fwid in sorted(fw_ids):
        for _ in range(10):
            try:
                api_request("DELETE", f"/networking/firewalls/{fwid}", token)
                print(f"Deleted Firewall {fwid}")
                break
            except RuntimeError:
                time.sleep(3)

    vpc_ids = {int(state["vpc_id"])} if state.get("vpc_id") else set()
    for v in api_request("GET", "/vpcs", token).get("data", []):
        if v.get("label") == "wiki-obs-vpc":
            vpc_ids.add(int(v["id"]))
    for vid in sorted(vpc_ids):
        for _ in range(12):
            try:
                api_request("DELETE", f"/vpcs/{vid}", token)
                print(f"Deleted VPC {vid}")
                break
            except RuntimeError:
                time.sleep(5)

    all_instances = api_request("GET", "/linode/instances", token).get("data", [])
    remaining_cluster = [
        i
        for i in all_instances
        if CLUSTER_TAG in (i.get("tags") or []) or int(i["id"]) in ids_to_delete
    ]
    print(
        json.dumps(
            {
                "remaining_cluster_linodes": len(remaining_cluster),
                "remaining_linodes": len(all_instances),
            },
            indent=2,
        )
    )
    return 0 if len(remaining_cluster) == 0 else 1


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    p_up = sub.add_parser("up", help="Create a VPC, firewall and cluster hosts")
    p_up.add_argument("--region", default="sg-sin-2")
    p_up.add_argument("--type", default="g6-standard-8")
    p_up.add_argument("--image", default="linode/ubuntu24.04")
    p_up.add_argument("--workers", type=int, default=3)
    p_up.add_argument("--state-file", default=str(DEFAULT_STATE_FILE))
    p_up.add_argument("--ssh-key", default=str(DEFAULT_SSH_KEY))
    p_up.add_argument("--ssh-cidr", default="")
    p_up.add_argument("--allow-open-ssh", action="store_true")

    sub.add_parser("status", help="Show active Linode cluster status")

    p_cost = sub.add_parser("cost", help="Compare estimated compute and storage costs with the configured budget")
    p_cost.add_argument("--region", default="sg-sin-2")
    p_cost.add_argument("--bucket", default=os.getenv("BUCKET"))
    p_cost.add_argument("--budget-usd", type=float, default=os.getenv("BUDGET_USD"))
    p_cost.add_argument("--hourly-rate", type=float, default=0.0)
    p_cost.add_argument("--elapsed-hours", type=float, default=0.0)
    p_cost.add_argument("--state-file", default=str(DEFAULT_STATE_FILE))
    p_cost.add_argument("--out", default="")

    p_down = sub.add_parser("down", help="Delete all cluster Linodes, Firewall, and VPC")
    p_down.add_argument("--state-file", default=str(DEFAULT_STATE_FILE))

    args = p.parse_args()
    if args.cmd == "up":
        return cmd_up(args)
    if args.cmd == "status":
        return cmd_status(args)
    if args.cmd == "cost":
        if not args.bucket:
            p_cost.error("set --bucket or BUCKET")
        if not args.budget_usd or not math.isfinite(args.budget_usd) or args.budget_usd <= 0:
            p_cost.error("set --budget-usd or BUDGET_USD to a positive finite amount")
        return cmd_cost(args)
    if args.cmd == "down":
        return cmd_down(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
