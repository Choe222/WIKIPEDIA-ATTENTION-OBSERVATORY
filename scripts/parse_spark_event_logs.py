#!/usr/bin/env python3
"""Parse Spark 3.5 JSON event logs (local or S3) for AR03 multi-node & O01/E03 stage metrics."""
from __future__ import annotations

import argparse
import gzip
import io
import json
from pathlib import Path
import statistics
import sys
from typing import Any, Iterable


def _open_event_lines(raw_bytes: bytes, name: str) -> list[str]:
    if name.endswith(".gz"):
        with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes), mode="rb") as gz:
            return gz.read().decode("utf-8", errors="replace").splitlines()
    if name.endswith(".zstd") or name.endswith(".lz4") or name.endswith(".snappy"):
        return []
    return raw_bytes.decode("utf-8", errors="replace").splitlines()


def parse_event_log_lines(lines: Iterable[str], source_name: str = "") -> dict[str, Any]:
    """Summarize one Spark application's event log lines."""
    app_id = ""
    app_name = ""
    executors: dict[str, dict[str, Any]] = {}
    stage_task_durations: dict[tuple[int, int], list[int]] = {}
    stage_names: dict[tuple[int, int], str] = {}

    total_input_bytes = 0
    total_output_bytes = 0
    total_shuffle_read_bytes = 0
    total_shuffle_write_bytes = 0
    total_disk_spill_bytes = 0
    total_memory_spill_bytes = 0
    total_tasks = 0
    failed_tasks = 0

    for line in lines:
        text = line.strip()
        if not text:
            continue
        try:
            ev = json.loads(text)
        except json.JSONDecodeError:
            continue
        etype = ev.get("Event")
        if etype == "SparkListenerApplicationStart":
            app_id = str(ev.get("App ID", app_id))
            app_name = str(ev.get("App Name", app_name))
        elif etype == "SparkListenerExecutorAdded":
            exec_id = str(ev.get("Executor ID", ""))
            info = ev.get("Executor Info") or {}
            if exec_id and exec_id != "driver":
                executors[exec_id] = {
                    "executor_id": exec_id,
                    "host": str(info.get("Host", "")),
                    "total_cores": int(info.get("Total Cores", 0) or 0),
                }
        elif etype == "SparkListenerStageCompleted":
            s_info = ev.get("Stage Info") or {}
            sid = int(s_info.get("Stage ID", -1))
            satt = int(s_info.get("Stage Attempt ID", 0))
            stage_names[(sid, satt)] = str(s_info.get("Stage Name", ""))
        elif etype == "SparkListenerTaskEnd":
            total_tasks += 1
            reason = (ev.get("Task End Reason") or {}).get("Reason")
            if reason and reason != "Success":
                failed_tasks += 1
            sid = int(ev.get("Stage ID", -1))
            satt = int(ev.get("Stage Attempt ID", 0))
            t_info = ev.get("Task Info") or {}
            dur_ms = t_info.get("Duration")
            if dur_ms is None and "Finish Time" in t_info and "Launch Time" in t_info:
                dur_ms = max(0, int(t_info["Finish Time"]) - int(t_info["Launch Time"]))
            if dur_ms is not None and reason == "Success":
                stage_task_durations.setdefault((sid, satt), []).append(max(0, int(dur_ms)))

            host = str(t_info.get("Host", ""))
            exec_id = str(t_info.get("Executor ID", ""))
            if exec_id and exec_id != "driver" and exec_id not in executors and host:
                executors[exec_id] = {"executor_id": exec_id, "host": host, "total_cores": 0}

            metrics = ev.get("Task Metrics") or {}
            total_input_bytes += int((metrics.get("Input Metrics") or {}).get("Bytes Read", 0) or 0)
            total_output_bytes += int((metrics.get("Output Metrics") or {}).get("Bytes Written", 0) or 0)
            sr = metrics.get("Shuffle Read Metrics") or {}
            total_shuffle_read_bytes += int(sr.get("Remote Bytes Read", 0) or 0) + int(
                sr.get("Local Bytes Read", 0) or 0
            )
            sw = metrics.get("Shuffle Write Metrics") or {}
            total_shuffle_write_bytes += int(sw.get("Shuffle Bytes Written", 0) or 0)
            total_disk_spill_bytes += int(metrics.get("Disk Bytes Spilled", 0) or 0)
            total_memory_spill_bytes += int(metrics.get("Memory Bytes Spilled", 0) or 0)

    stage_summaries: list[dict[str, Any]] = []
    max_straggler_ratio = 0.0
    for key in sorted(stage_task_durations):
        durs = stage_task_durations[key]
        if not durs:
            continue
        med = float(statistics.median(durs))
        mx = float(max(durs))
        ratio = round(mx / max(med, 1.0), 3)
        if ratio > max_straggler_ratio:
            max_straggler_ratio = ratio
        stage_summaries.append(
            {
                "stage_id": key[0],
                "attempt_id": key[1],
                "stage_name": stage_names.get(key, ""),
                "task_count": len(durs),
                "median_task_ms": round(med, 2),
                "max_task_ms": round(mx, 2),
                "straggler_ratio": ratio,
            }
        )

    distinct_hosts = sorted({ex["host"] for ex in executors.values() if ex.get("host")})
    denom = float(total_input_bytes) if total_input_bytes > 0 else 0.0
    shuffle_read_ratio = round(total_shuffle_read_bytes / denom, 4) if denom > 0 else 0.0
    shuffle_write_ratio = round(total_shuffle_write_bytes / denom, 4) if denom > 0 else 0.0

    return {
        "source": source_name,
        "app_id": app_id,
        "app_name": app_name,
        "executor_count": len(executors),
        "distinct_executor_hosts": distinct_hosts,
        "distinct_host_count": len(distinct_hosts),
        "total_executor_cores": sum(int(ex.get("total_cores", 0)) for ex in executors.values()),
        "total_tasks": total_tasks,
        "failed_tasks": failed_tasks,
        "input_bytes": total_input_bytes,
        "output_bytes": total_output_bytes,
        "shuffle_read_bytes": total_shuffle_read_bytes,
        "shuffle_write_bytes": total_shuffle_write_bytes,
        "shuffle_read_ratio": shuffle_read_ratio,
        "shuffle_write_ratio": shuffle_write_ratio,
        "disk_spill_bytes": total_disk_spill_bytes,
        "memory_spill_bytes": total_memory_spill_bytes,
        "max_straggler_ratio": round(max_straggler_ratio, 3),
        "stages": stage_summaries,
    }


def _collect_local_logs(path: Path) -> list[tuple[str, bytes]]:
    if path.is_file():
        return [(path.name, path.read_bytes())]
    items: list[tuple[str, bytes]] = []
    for p in sorted(path.rglob("*")):
        if not p.is_file():
            continue
        if p.name.startswith(".") or p.suffix in {".crc"}:
            continue
        items.append((str(p.relative_to(path)), p.read_bytes()))
    return items


def _collect_s3_logs(s3_uri: str, region: str, profile: str = "") -> list[tuple[str, bytes]]:
    import boto3

    without_scheme = s3_uri[len("s3://") :]
    bucket, _, prefix = without_scheme.partition("/")
    kwargs: dict[str, Any] = {"region_name": region}
    if profile:
        kwargs["profile_name"] = profile
    s3 = boto3.Session(**kwargs).client("s3", region_name=region)
    paginator = s3.get_paginator("list_objects_v2")
    items: list[tuple[str, bytes]] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/") or int(obj.get("Size", 0)) == 0:
                continue
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            items.append((f"s3://{bucket}/{key}", body))
    return items


def analyze_event_logs(
    input_path: str,
    *,
    region: str = "ap-southeast-2",
    profile: str = "",
) -> dict[str, Any]:
    """Load and aggregate Spark event logs from a local file/directory or S3 URI prefix."""
    if input_path.startswith("s3://"):
        raw_items = _collect_s3_logs(input_path, region=region, profile=profile)
    else:
        raw_items = _collect_local_logs(Path(input_path))

    apps: list[dict[str, Any]] = []
    for name, body in raw_items:
        lines = _open_event_lines(body, name)
        if not lines:
            continue
        summary = parse_event_log_lines(lines, source_name=name)
        if summary["app_id"] or summary["total_tasks"] > 0 or summary["executor_count"] > 0:
            apps.append(summary)

    all_hosts = sorted({h for app in apps for h in app.get("distinct_executor_hosts", [])})
    return {
        "input": input_path,
        "applications_analyzed": len(apps),
        "all_distinct_executor_hosts": all_hosts,
        "max_distinct_hosts_per_app": max((a["distinct_host_count"] for a in apps), default=0),
        "total_disk_spill_bytes": sum(a["disk_spill_bytes"] for a in apps),
        "total_memory_spill_bytes": sum(a["memory_spill_bytes"] for a in apps),
        "applications": apps,
    }


def render_markdown(report: dict[str, Any]) -> str:
    lines = [
        "### Spark Event Log Analysis (AR03 Multi-Node + O01 Shuffle/Straggler/Spill)",
        "",
        f"- **Applications analyzed**: {report['applications_analyzed']}",
        f"- **Distinct executor hosts observed**: {', '.join(report['all_distinct_executor_hosts']) or 'none'}",
        f"- **Max distinct hosts in a single app**: {report['max_distinct_hosts_per_app']}",
        "",
        "| App Name | App ID | Executors | Distinct Hosts | Input (MiB) | Shuffle W (MiB) | Shuffle W Ratio | Max Straggler Ratio | Disk Spill (MiB) |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for a in report["applications"]:
        in_mib = a["input_bytes"] / (1024.0 * 1024.0)
        sw_mib = a["shuffle_write_bytes"] / (1024.0 * 1024.0)
        ds_mib = a["disk_spill_bytes"] / (1024.0 * 1024.0)
        lines.append(
            f"| {a['app_name'] or a['source']} | `{a['app_id']}` | {a['executor_count']} | "
            f"{a['distinct_host_count']} | {in_mib:.2f} | {sw_mib:.2f} | "
            f"{a['shuffle_write_ratio']:.4f} | {a['max_straggler_ratio']:.2f} | {ds_mib:.2f} |"
        )
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Local directory/file or s3://bucket/prefix")
    parser.add_argument("--region", default="ap-southeast-2")
    parser.add_argument("--profile", default="")
    parser.add_argument("--out-json", default="", help="Optional output JSON file")
    parser.add_argument("--out-md", default="", help="Optional output Markdown report file")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = analyze_event_logs(args.input, region=args.region, profile=args.profile)
    md = render_markdown(report)
    if args.out_json:
        p = Path(args.out_json)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    if args.out_md:
        p = Path(args.out_md)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(md, encoding="utf-8")
    print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
