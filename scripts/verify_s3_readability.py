#!/usr/bin/env python3
"""Read-only S3 lakehouse inventory & Parquet/Iceberg readability audit."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import sys
from typing import Any

import fastavro
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from processing.common.s3a import create_s3_client


def make_s3_client(endpoint: str, region: str):
    return create_s3_client(region, endpoint=endpoint, connect_timeout=10, read_timeout=30, max_attempts=2)


def _s3_key_from_uri(uri: str, bucket: str) -> str:
    for prefix in (f"s3a://{bucket}/", f"s3://{bucket}/"):
        if uri.startswith(prefix):
            return uri[len(prefix):]
    raise ValueError(f"URI does not match bucket: {uri}")


def read_avro_records(data: bytes) -> list[dict[str, Any]]:
    return list(fastavro.reader(io.BytesIO(data)))


def audit_iceberg_table(s3, bucket: str, table_prefix: str, existing_keys: set[str] | None = None) -> dict[str, Any]:
    hint_key = f"{table_prefix}/metadata/version-hint.text"
    version = s3.get_object(Bucket=bucket, Key=hint_key)["Body"].read().decode("utf-8").strip()
    meta_key = f"{table_prefix}/metadata/v{version}.metadata.json"
    meta = json.loads(s3.get_object(Bucket=bucket, Key=meta_key)["Body"].read().decode("utf-8"))

    snap_id = str(meta["current-snapshot-id"])
    snap = next(s for s in meta["snapshots"] if str(s["snapshot-id"]) == snap_id)
    schema = next(sc for sc in meta["schemas"] if sc["schema-id"] == meta["current-schema-id"])
    spec = next(sp for sp in meta["partition-specs"] if sp["spec-id"] == meta["default-spec-id"])

    mlist_uri = snap["manifest-list"]
    mlist_key = _s3_key_from_uri(mlist_uri, bucket)
    mlist_bytes = s3.get_object(Bucket=bucket, Key=mlist_key)["Body"].read()
    manifest_records = read_avro_records(mlist_bytes)

    active_data_files: list[dict[str, Any]] = []
    missing_manifests: list[str] = []
    missing_data_files: list[str] = []

    for mrec in manifest_records:
        m_key = _s3_key_from_uri(mrec["manifest_path"], bucket)
        if existing_keys is not None and m_key not in existing_keys:
            missing_manifests.append(m_key)
            continue
        m_bytes = s3.get_object(Bucket=bucket, Key=m_key)["Body"].read()
        for entry in read_avro_records(m_bytes):
            if entry.get("status", 1) == 2:  # DELETED
                continue
            df = entry["data_file"]
            df_key = _s3_key_from_uri(df["file_path"], bucket)
            if existing_keys is not None and df_key not in existing_keys:
                missing_data_files.append(df_key)
            active_data_files.append(
                {
                    "key": df_key,
                    "record_count": int(df["record_count"]),
                    "file_size_in_bytes": int(df["file_size_in_bytes"]),
                    "partition": {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in (df.get("partition") or {}).items()},
                }
            )

    return {
        "table_prefix": table_prefix,
        "version_hint": int(version),
        "current_snapshot_id": snap_id,
        "schema_fields": [{"name": f["name"], "type": str(f["type"]), "required": bool(f.get("required"))} for f in schema["fields"]],
        "partition_fields": [{"name": f["name"], "transform": f["transform"], "source_id": f["source-id"]} for f in spec["fields"]],
        "summary": snap.get("summary", {}),
        "manifest_list_key": mlist_key,
        "manifest_files_count": len(manifest_records),
        "missing_manifests": missing_manifests,
        "active_data_files_count": len(active_data_files),
        "missing_data_files": missing_data_files,
        "total_active_records": sum(d["record_count"] for d in active_data_files),
        "total_active_bytes": sum(d["file_size_in_bytes"] for d in active_data_files),
        "active_data_files": active_data_files,
    }


def sample_read_parquet(s3, bucket: str, key: str) -> dict[str, Any]:
    raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    pf = pq.ParquetFile(io.BytesIO(raw))
    tbl = pf.read()
    sample_tz = None
    if "event_hour" in tbl.column_names and tbl.num_rows > 0:
        dt_type = tbl.schema.field("event_hour").type
        sample_tz = getattr(dt_type, "tz", None)
    return {
        "key": key,
        "bytes": len(raw),
        "num_row_groups": pf.num_row_groups,
        "num_rows": tbl.num_rows,
        "columns": [f"{f.name}:{f.type}" for f in tbl.schema],
        "event_hour_tz": sample_tz,
        "total_views_sum": int(sum(tbl["view_count"].to_pylist())) if "view_count" in tbl.column_names else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=os.getenv("BUCKET", ""))
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "https://sg-sin-1.linodeobjects.com"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "sg-sin-1"))
    parser.add_argument("--tsv-dir", type=Path, default=None)
    parser.add_argument("--out-dir", type=Path, default=Path("results/verification-offline"))
    args = parser.parse_args()
    if not args.bucket.strip():
        parser.error("--bucket or BUCKET env var is required")

    args.out_dir.mkdir(parents=True, exist_ok=True)
    s3 = make_s3_client(args.endpoint, args.region)

    # Load optional local TSV keys if provided
    tsv_counts: dict[str, dict[str, int]] = {}
    existing_keys: set[str] = set()
    if args.tsv_dir is not None:
        for name in ("raw", "iceberg-warehouse-k3s-v2", "iceberg-warehouse-k3s-v2-stream", "manifests", "checkpoints", "experiments"):
            p = args.tsv_dir / f"{name}.tsv"
            if p.exists():
                lines = [ln.split("\t") for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
                tsv_counts[name] = {"objects": len(lines), "bytes": sum(int(sz) for _, sz in lines)}
                for k, _ in lines:
                    existing_keys.add(k)

    # 1. Ingestion manifests
    ingest_summary = []
    total_ing_hours = 0
    total_ing_raw_rows = 0
    total_ing_kept_rows = 0
    total_ing_orig_bytes = 0
    total_ing_comp_bytes = 0
    for i in range(1, 6):
        k = f"manifests/ingestion/k3s-linode-20261213T021810Z-ingest-{i}.json"
        doc = json.loads(s3.get_object(Bucket=args.bucket, Key=k)["Body"].read().decode("utf-8"))
        t = doc.get("totals", {})
        hrs = doc.get("hours", [])
        total_ing_hours += len(hrs)
        total_ing_raw_rows += int(t.get("total_rows", 0))
        total_ing_kept_rows += int(t.get("kept_rows", 0))
        total_ing_orig_bytes += int(t.get("total_original_bytes", 0))
        total_ing_comp_bytes += int(t.get("total_compressed_bytes", 0))
        ingest_summary.append(
            {
                "key": k,
                "start": doc.get("start"),
                "end": doc.get("end"),
                "hours_count": len(hrs),
                "coverage_status": doc.get("coverage_status"),
                "totals": t,
            }
        )

    # 2. Audit Iceberg tables
    tables_to_audit = [
        "iceberg-warehouse-k3s-v2/silver/pageviews_hourly",
        "iceberg-warehouse-k3s-v2/silver/layout_day_only",
        "iceberg-warehouse-k3s-v2/silver/layout_day_lang",
        "iceberg-warehouse-k3s-v2/gold/pageviews_daily",
        "iceberg-warehouse-k3s-v2/gold/hourly_traffic_summary",
        "iceberg-warehouse-k3s-v2/gold/pageviews_hourly_top",
        "iceberg-warehouse-k3s-v2/gold/attention_bursts",
    ]
    iceberg_audits: dict[str, Any] = {}
    for tp in tables_to_audit:
        res = audit_iceberg_table(s3, args.bucket, tp, existing_keys=existing_keys or None)
        short = tp.split("/", 1)[1]
        # Keep active_data_files out of compact summary unless silver/pageviews_hourly
        compact = dict(res)
        if short != "silver/pageviews_hourly":
            compact.pop("active_data_files", None)
        iceberg_audits[short] = compact

    # 3. Sample-read Silver Parquet files (beginning, middle, end)
    silver_files = iceberg_audits["silver/pageviews_hourly"]["active_data_files"]
    sorted_files = sorted(silver_files, key=lambda d: d["key"])
    sample_targets = [
        sorted_files[0]["key"],
        next(d["key"] for d in sorted_files if "2026-11-12" in d["key"]),
        sorted_files[-1]["key"],
    ]
    parquet_samples = [sample_read_parquet(s3, args.bucket, k) for k in sample_targets]

    # 4. Cross-check Gold latest.json and active_pins.json
    gold_latest = json.loads(
        s3.get_object(Bucket=args.bucket, Key="iceberg-warehouse-k3s-v2/manifests/gold/latest.json")["Body"].read().decode("utf-8")
    )
    active_pins = json.loads(
        s3.get_object(Bucket=args.bucket, Key="iceberg-warehouse-k3s-v2/manifests/serving/active_pins.json")["Body"].read().decode("utf-8")
    )

    gold_pin_checks = {}
    for tbl_key, tbl_info in gold_latest.get("tables", {}).items():
        short_tbl = f"gold/{tbl_key}"
        ice_snap = iceberg_audits[short_tbl]["current_snapshot_id"]
        manifest_snap = str(tbl_info.get("snapshot_id"))
        gold_pin_checks[tbl_key] = {
            "manifest_snapshot_id": manifest_snap,
            "iceberg_snapshot_id": ice_snap,
            "matches_iceberg": manifest_snap == ice_snap,
            "expected_rows": tbl_info.get("expected_rows"),
            "expected_views": tbl_info.get("expected_views"),
        }

    latest_pin = active_pins["retained_generations"][0]
    pin_snapshot_matches = {
        k: str(v) == iceberg_audits[f"gold/{k}"]["current_snapshot_id"]
        for k, v in latest_pin.get("gold_snapshots", {}).items()
    }

    # Drop full active_data_files list from saved JSON to keep audit readable; store separately
    silver_file_index = iceberg_audits["silver/pageviews_hourly"].pop("active_data_files")
    (args.out_dir / "silver_active_files_index.json").write_text(
        json.dumps(silver_file_index, indent=2) + "\n", encoding="utf-8"
    )

    audit_report = {
        "audited_at_utc": datetime.now(timezone.utc).isoformat(),
        "endpoint": args.endpoint,
        "region": args.region,
        "tsv_inventory": tsv_counts,
        "total_objects": sum(v["objects"] for v in tsv_counts.values()),
        "total_bytes": sum(v["bytes"] for v in tsv_counts.values()),
        "ingestion_manifests": {
            "files": ingest_summary,
            "total_hours": total_ing_hours,
            "total_raw_rows": total_ing_raw_rows,
            "total_kept_rows": total_ing_kept_rows,
            "total_original_bytes": total_ing_orig_bytes,
            "total_compressed_bytes": total_ing_comp_bytes,
        },
        "iceberg_tables": iceberg_audits,
        "silver_parquet_samples": parquet_samples,
        "gold_latest_manifest_summary": {
            "run_id": gold_latest.get("run_id"),
            "available_hours": gold_latest.get("available_hours"),
            "expected_hours": gold_latest.get("expected_hours"),
            "cutoff_hour": gold_latest.get("cutoff_hour"),
            "coverage_status": gold_latest.get("coverage_status"),
            "publication_status": gold_latest.get("publication_status"),
            "snapshot_checks": gold_pin_checks,
        },
        "active_pins_latest": {
            "generation_id": latest_pin.get("generation_id"),
            "cutoff_hour": latest_pin.get("cutoff_hour"),
            "gold_snapshots": {k: str(v) for k, v in latest_pin.get("gold_snapshots", {}).items()},
            "matches_iceberg_metadata": pin_snapshot_matches,
        },
    }

    (args.out_dir / "s3_readability_audit.json").write_text(
        json.dumps(audit_report, indent=2) + "\n", encoding="utf-8"
    )

    inv_summary = {
        "total_objects": audit_report["total_objects"],
        "total_bytes": audit_report["total_bytes"],
        "prefixes": tsv_counts,
        "iceberg_snapshots": {
            k: {
                "version_hint": v["version_hint"],
                "current_snapshot_id": v["current_snapshot_id"],
                "active_data_files_count": v["active_data_files_count"],
                "total_active_records": v["total_active_records"],
                "total_active_bytes": v["total_active_bytes"],
                "missing_manifests": len(v["missing_manifests"]),
                "missing_data_files": len(v["missing_data_files"]),
            }
            for k, v in iceberg_audits.items()
        },
    }
    (args.out_dir / "s3_inventory_report.json").write_text(
        json.dumps(inv_summary, indent=2) + "\n", encoding="utf-8"
    )

    md_lines = [
        "# Read-Only S3 Inventory & Readability Audit",
        "",
        f"- **Total objects:** {audit_report['total_objects']:,} ({audit_report['total_bytes']:,} bytes)",
        f"- **Ingestion manifests:** 5 files, {total_ing_hours} hours, {total_ing_raw_rows:,} raw rows, {total_ing_kept_rows:,} kept-domain rows",
        "",
        "| Table | Version | Snapshot ID | Active Files | Active Records | Missing Files |",
        "|---|---:|---|---:|---:|---:|",
    ]
    for k, v in iceberg_audits.items():
        md_lines.append(
            f"| `{k}` | v{v['version_hint']} | `{v['current_snapshot_id']}` | {v['active_data_files_count']} | {v['total_active_records']:,} | {len(v['missing_data_files'])} |"
        )
    md_lines.extend([
        "",
        "## Sampled Silver Parquet Reads",
        "",
        "| File (short) | Rows | Bytes | event_hour TZ | Sum(view_count) |",
        "|---|---:|---:|---|---:|",
    ])
    for s in parquet_samples:
        md_lines.append(
            f"| `{s['key'].split('/')[-1]}` | {s['num_rows']:,} | {s['bytes']:,} | `{s['event_hour_tz']}` | {s['total_views_sum']:,} |"
        )
    (args.out_dir / "s3_inventory_report.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    print(json.dumps({
        "ok": True,
        "total_objects": audit_report["total_objects"],
        "silver_files": len(silver_file_index),
        "samples_read": len(parquet_samples),
        "gold_pin_matches": pin_snapshot_matches,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
