#!/usr/bin/env python3
"""Independent 0A streaming reference parser & Silver full-outer-join verifier.

Strictly independent of `processing.common.normalization`, project SQL, and project tests.
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
from urllib.parse import unquote

import pyarrow.compute as pc
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from processing.common.s3a import create_s3_client
from scripts.verification_checks import compare_key_view_maps

REF_ALLOWED_DOMAINS = frozenset({"en", "en.m", "vi", "vi.m"})
REF_ALLOWED_DOMAIN_BYTES = frozenset(d.encode("ascii") for d in REF_ALLOWED_DOMAINS)
REF_EXCLUDED_NAMESPACES = (
    "Special:",
    "File:",
    "User:",
    "User_talk:",
    "Talk:",
    "Wikipedia:",
    "Wikipedia_talk:",
    "Help:",
    "Portal:",
    "Template:",
    "Category:",
    "Module:",
    "MediaWiki:",
    "Draft:",
    "Đặc_biệt:",
    "Tập_tin:",
    "Thành_viên:",
    "Thảo_luận:",
    "Thảo_luận_Thành_viên:",
    "Thể_loại:",
    "Bản_mẫu:",
    "Trợ_giúp:",
    "Cổng_thông_tin:",
)
_REF_NS_RE = re.compile("^(?:" + "|".join(re.escape(p) for p in REF_EXCLUDED_NAMESPACES) + ")")
_REF_BAD_PCT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")

DEFAULT_HOURS = (
    "2026-11-01T00",  # historical parity hour
    "2026-11-07T12",  # high-VI traffic day (do not call peak without full-day check)
    "2026-11-05T23",  # Gold chunk seam before
    "2026-11-06T00",  # Gold chunk seam after
)


def make_s3(endpoint: str, region: str):
    return create_s3_client(region, endpoint=endpoint, connect_timeout=10, read_timeout=60, max_attempts=2)


def ref_percent_decode(raw_title: str) -> str:
    if "%" in raw_title and not _REF_BAD_PCT_RE.search(raw_title):
        return unquote(raw_title)
    return raw_title


def ref_classify_and_parse(raw_line: bytes) -> tuple[str, tuple[str, str, str, int] | None]:
    """Mutually exclusive classification matching Wikimedia pageviews contract."""
    text = raw_line.decode("utf-8", errors="replace").strip()
    if not text:
        return "empty_line", None
    parts = text.split(" ")
    if len(parts) < 3:
        return "fewer_than_3_cols", None
    domain, raw_title, raw_views = parts[0], parts[1], parts[2]
    if domain not in REF_ALLOWED_DOMAINS:
        return "disallowed_domain", None
    try:
        views = int(raw_views)
    except ValueError:
        return "non_integer_views", None
    if views <= 0:
        return "non_positive_views", None
    title = ref_percent_decode(raw_title)
    if not title or title == "-":
        return "empty_or_dash_title", None
    if _REF_NS_RE.match(title):
        return "excluded_namespace", None
    lang = domain.split(".")[0]
    plat = "mobile" if domain.endswith(".m") else "desktop"
    return "accepted", (lang, plat, title, views)


def stream_s3_gzip_lines(s3, bucket: str, key: str):
    obj = s3.get_object(Bucket=bucket, Key=key)
    meta = {str(k).lower(): str(v) for k, v in (obj.get("Metadata") or {}).items()}
    body = obj["Body"]
    try:
        with gzip.GzipFile(fileobj=body, mode="rb") as gz:
            for line in gz:
                yield line
    finally:
        body.close()
    return meta


def inspect_originals_vs_pageviews(s3, bucket: str, dt: datetime) -> dict[str, Any]:
    prefix_tail = f"year={dt:%Y}/month={dt:%m}/day={dt:%d}/hour={dt:%H}/pageviews-{dt:%Y%m%d-%H}0000.gz"
    orig_key = f"raw/originals/{prefix_tail}"
    pv_key = f"raw/pageviews/{prefix_tail}"

    orig_total_lines = 0
    orig_domain_lines = 0
    orig_domain_bytes = 0
    orig_domain_hash = hashlib.sha256()

    obj_orig = s3.get_object(Bucket=bucket, Key=orig_key)
    try:
        with gzip.GzipFile(fileobj=obj_orig["Body"], mode="rb") as gz:
            for line in gz:
                orig_total_lines += 1
                sp = line.find(b" ")
                if sp != -1 and line[:sp] in REF_ALLOWED_DOMAIN_BYTES:
                    orig_domain_lines += 1
                    orig_domain_bytes += len(line)
                    orig_domain_hash.update(line)
    finally:
        obj_orig["Body"].close()

    pv_head = s3.head_object(Bucket=bucket, Key=pv_key)
    pv_meta = {str(k).lower(): str(v) for k, v in (pv_head.get("Metadata") or {}).items()}

    pv_lines = 0
    pv_bytes = 0
    pv_hash = hashlib.sha256()
    rejections: Counter[str] = Counter()
    valid_events = 0
    valid_event_views = 0
    grouped: dict[tuple[str, str, str], int] = {}

    obj_pv = s3.get_object(Bucket=bucket, Key=pv_key)
    try:
        with gzip.GzipFile(fileobj=obj_pv["Body"], mode="rb") as gz:
            for line in gz:
                pv_lines += 1
                pv_bytes += len(line)
                pv_hash.update(line)
                reason, parsed = ref_classify_and_parse(line)
                if parsed is None:
                    rejections[reason] += 1
                    continue
                valid_events += 1
                lang, plat, title, views = parsed
                valid_event_views += views
                key = (lang, plat, title)
                grouped[key] = grouped.get(key, 0) + views
    finally:
        obj_pv["Body"].close()

    return {
        "originals_key": orig_key,
        "pageviews_key": pv_key,
        "orig_total_lines": orig_total_lines,
        "orig_domain_lines": orig_domain_lines,
        "orig_domain_bytes": orig_domain_bytes,
        "orig_domain_sha256": orig_domain_hash.hexdigest(),
        "pv_lines": pv_lines,
        "pv_bytes": pv_bytes,
        "pv_sha256": pv_hash.hexdigest(),
        "pv_metadata_kept_rows": int(pv_meta.get("kept_rows")) if pv_meta.get("kept_rows") else None,
        "originals_to_pageviews_exact_match": (
            orig_domain_lines == pv_lines
            and orig_domain_bytes == pv_bytes
            and orig_domain_hash.hexdigest() == pv_hash.hexdigest()
        ),
        "rejections": dict(sorted(rejections.items())),
        "total_rejected_in_pageviews": sum(rejections.values()),
        "valid_events": valid_events,
        "valid_event_views": valid_event_views,
        "grouped_map": grouped,
    }


def read_silver_hour_rows(
    s3, bucket: str, silver_files: list[dict[str, Any]], dt: datetime
) -> tuple[list[tuple[tuple[str, str, str], int]], list[str]]:
    day_str = dt.strftime("%Y-%m-%d")
    candidate_files = [
        f["key"] for f in silver_files
        if str(f.get("partition", {}).get("event_hour_day", "")) == day_str
        or f"event_hour_day={day_str}/" in f["key"]
    ]
    target_ts = dt.replace(tzinfo=timezone.utc)
    rows: list[tuple[tuple[str, str, str], int]] = []
    for key in sorted(candidate_files):
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        tbl = pq.read_table(io.BytesIO(raw), columns=["event_hour", "language", "platform", "page_title", "view_count"])
        filtered = tbl.filter(pc.equal(tbl["event_hour"], target_ts))
        if filtered.num_rows == 0:
            continue
        langs = filtered["language"].to_pylist()
        plats = filtered["platform"].to_pylist()
        titles = filtered["page_title"].to_pylist()
        views = filtered["view_count"].to_pylist()
        for l, p, t, v in zip(langs, plats, titles, views):
            rows.append(((l, p, t), int(v)))
    return rows, candidate_files


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", default=os.getenv("BUCKET", ""))
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "https://sg-sin-1.linodeobjects.com"))
    parser.add_argument("--region", default=os.getenv("AWS_REGION", "sg-sin-1"))
    parser.add_argument("--hours", nargs="+", default=list(DEFAULT_HOURS))
    parser.add_argument("--silver-index", type=Path, default=Path("results/verification-offline/silver_active_files_index.json"))
    parser.add_argument("--out-dir", type=Path, default=Path("results/verification-offline"))
    args = parser.parse_args()
    if not args.bucket.strip():
        parser.error("--bucket or BUCKET env var is required")

    args.out_dir.mkdir(parents=True, exist_ok=True)
    silver_files = json.loads(args.silver_index.read_text(encoding="utf-8"))
    s3 = make_s3(args.endpoint, args.region)

    ledger_rows: list[dict[str, Any]] = []
    all_ok = True

    for hour_str in args.hours:
        dt = datetime.strptime(hour_str, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
        raw_res = inspect_originals_vs_pageviews(s3, args.bucket, dt)
        grouped = raw_res.pop("grouped_map")
        silver_rows, parquet_keys = read_silver_hour_rows(s3, args.bucket, silver_files, dt)
        join_res = compare_key_view_maps(grouped, silver_rows)

        hour_ok = bool(raw_res["originals_to_pageviews_exact_match"] and join_res["ok"])
        if not hour_ok:
            all_ok = False

        rec = {
            "utc_hour": hour_str,
            "originals_total_lines": raw_res["orig_total_lines"],
            "originals_valid_domain_lines": raw_res["orig_domain_lines"],
            "pageviews_lines": raw_res["pv_lines"],
            "pageviews_metadata_kept_rows": raw_res["pv_metadata_kept_rows"],
            "originals_to_pageviews_exact_match": raw_res["originals_to_pageviews_exact_match"],
            "rejections": raw_res["rejections"],
            "total_rejected_in_pageviews": raw_res["total_rejected_in_pageviews"],
            "valid_events": raw_res["valid_events"],
            "valid_event_views": raw_res["valid_event_views"],
            "grouped_distinct_keys": join_res["expected_distinct_keys"],
            "silver_parquet_files": [k.split("/")[-1] for k in parquet_keys],
            "silver_row_count": join_res["observed_row_count"],
            "silver_distinct_keys": join_res["observed_distinct_keys"],
            "silver_total_views": join_res["observed_total_views"],
            "missing_in_silver": join_res["missing_keys_count"],
            "extra_in_silver": join_res["extra_keys_count"],
            "view_mismatches": join_res["view_mismatches_count"],
            "duplicate_silver_keys": join_res["duplicate_keys_count"],
            "ref_checksum": join_res["expected_checksum"],
            "silver_checksum": join_res["observed_checksum"],
            "checksum_match": join_res["checksum_match"],
            "hour_ok": hour_ok,
        }
        ledger_rows.append(rec)
        print(
            f"[{hour_str}] orig={rec['originals_total_lines']:,} domain={rec['originals_valid_domain_lines']:,} "
            f"rejected={rec['total_rejected_in_pageviews']:,} valid_events={rec['valid_events']:,} "
            f"keys={rec['grouped_distinct_keys']:,} views={rec['valid_event_views']:,} "
            f"silver_ok={hour_ok}",
            flush=True,
        )

    out_json = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "all_hours_ok": all_ok,
        "hours": ledger_rows,
    }
    (args.out_dir / "0a_hourly_reconciliation.json").write_text(
        json.dumps(out_json, indent=2) + "\n", encoding="utf-8"
    )

    csv_fields = [
        "utc_hour",
        "originals_total_lines",
        "originals_valid_domain_lines",
        "pageviews_lines",
        "originals_to_pageviews_exact_match",
        "total_rejected_in_pageviews",
        "valid_events",
        "grouped_distinct_keys",
        "valid_event_views",
        "silver_distinct_keys",
        "silver_total_views",
        "missing_in_silver",
        "extra_in_silver",
        "view_mismatches",
        "duplicate_silver_keys",
        "checksum_match",
        "hour_ok",
        "ref_checksum",
        "silver_checksum",
    ]
    with (args.out_dir / "0a_hourly_reconciliation.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=csv_fields)
        writer.writeheader()
        for r in ledger_rows:
            writer.writerow({k: r[k] for k in csv_fields})

    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
