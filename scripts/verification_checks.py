#!/usr/bin/env python3
"""Independent verification primitives for key/value joins, markers, and checkpoints."""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
import hashlib
from typing import Any


def canonical_kv_checksum(kv_map: dict[tuple[str, ...], int]) -> str:
    """Compute SHA-256 over sorted canonical key|view_count pairs."""
    h = hashlib.sha256()
    for key in sorted(kv_map):
        joined = "|".join(str(part) for part in key)
        h.update(f"{joined}|{int(kv_map[key])}\n".encode("utf-8"))
    return h.hexdigest()


def compare_key_view_maps(
    expected: dict[tuple[str, ...], int],
    observed_rows: Iterable[tuple[tuple[str, ...], int]],
    sample_limit: int = 10,
) -> dict[str, Any]:
    """Full-outer-join comparison separating key presence, duplicates, counts, and checksum."""
    key_counts: Counter[tuple[str, ...]] = Counter()
    observed: dict[tuple[str, ...], int] = {}
    observed_row_count = 0

    for key, views in observed_rows:
        observed_row_count += 1
        key_counts[key] += 1
        observed[key] = observed.get(key, 0) + int(views)

    duplicates = [k for k, cnt in key_counts.items() if cnt > 1]
    expected_keys = set(expected.keys())
    observed_keys = set(observed.keys())

    missing_keys = sorted(expected_keys - observed_keys)
    extra_keys = sorted(observed_keys - expected_keys)
    common_keys = sorted(expected_keys & observed_keys)

    mismatches: list[dict[str, Any]] = []
    mismatch_count = 0
    for k in common_keys:
        if int(expected[k]) != int(observed[k]):
            mismatch_count += 1
            if len(mismatches) < sample_limit:
                mismatches.append(
                    {
                        "key": list(k),
                        "expected_views": int(expected[k]),
                        "observed_views": int(observed[k]),
                    }
                )

    exp_checksum = canonical_kv_checksum(expected)
    obs_checksum = canonical_kv_checksum(observed) if not duplicates else None
    exp_views = sum(int(v) for v in expected.values())
    obs_views = sum(int(v) for v in observed.values())

    ok = (
        len(missing_keys) == 0
        and len(extra_keys) == 0
        and mismatch_count == 0
        and len(duplicates) == 0
        and exp_views == obs_views
        and exp_checksum == obs_checksum
    )

    return {
        "ok": ok,
        "expected_distinct_keys": len(expected),
        "observed_row_count": observed_row_count,
        "observed_distinct_keys": len(observed),
        "missing_keys_count": len(missing_keys),
        "extra_keys_count": len(extra_keys),
        "duplicate_keys_count": len(duplicates),
        "view_mismatches_count": mismatch_count,
        "expected_total_views": exp_views,
        "observed_total_views": obs_views,
        "expected_checksum": exp_checksum,
        "observed_checksum": obs_checksum,
        "checksum_match": exp_checksum == obs_checksum,
        "sample_missing_keys": [list(k) for k in missing_keys[:sample_limit]],
        "sample_extra_keys": [list(k) for k in extra_keys[:sample_limit]],
        "sample_duplicate_keys": [list(k) for k in sorted(duplicates)[:sample_limit]],
        "sample_mismatches": mismatches,
    }


def verify_completion_marker(
    marker: dict[str, Any],
    *,
    expected_record_count: int,
    expected_total_views: int,
    expected_checksum: str,
) -> dict[str, Any]:
    """Validate a completion marker against independent event totals and checksum."""
    errors: list[str] = []
    if marker.get("record_type") != "completion":
        errors.append(f"invalid record_type={marker.get('record_type')!r}")
    if int(marker.get("expected_record_count", -1)) != int(expected_record_count):
        errors.append(
            f"record_count mismatch: marker={marker.get('expected_record_count')} != {expected_record_count}"
        )
    if int(marker.get("expected_total_views", -1)) != int(expected_total_views):
        errors.append(
            f"total_views mismatch: marker={marker.get('expected_total_views')} != {expected_total_views}"
        )
    if str(marker.get("canonical_checksum", "")).lower() != str(expected_checksum).lower():
        errors.append("canonical_checksum mismatch")
    return {"ok": len(errors) == 0, "errors": errors}


def verify_checkpoint_parity(
    offset_ids: set[int],
    commit_ids: set[int],
    *,
    start_offsets: dict[str, int] | None = None,
    end_offsets: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Verify Spark Streaming offset/commit ID parity and multi-partition offset progression."""
    errors: list[str] = []
    if not offset_ids:
        errors.append("no offset files present")
    if not commit_ids:
        errors.append("no commit files present")
    uncommitted = sorted(offset_ids - commit_ids)
    orphan_commits = sorted(commit_ids - offset_ids)
    if uncommitted:
        errors.append(f"uncommitted offset batch IDs: {uncommitted}")
    if orphan_commits:
        errors.append(f"orphan commit batch IDs without offsets: {orphan_commits}")

    advanced_total = 0
    partition_deltas: dict[str, int] = {}
    if start_offsets is not None and end_offsets is not None:
        all_parts = sorted(set(start_offsets.keys()) | set(end_offsets.keys()))
        for part in all_parts:
            if part not in start_offsets or part not in end_offsets:
                errors.append(f"partition {part} missing in start or end offsets")
                continue
            s_off = int(start_offsets[part])
            e_off = int(end_offsets[part])
            if s_off < 0 or e_off < s_off:
                errors.append(f"partition {part} invalid offset regression: {s_off} -> {e_off}")
            delta = e_off - s_off
            partition_deltas[part] = delta
            advanced_total += delta

    return {
        "ok": len(errors) == 0,
        "offset_ids": sorted(offset_ids),
        "commit_ids": sorted(commit_ids),
        "uncommitted_batches": uncommitted,
        "orphan_commits": orphan_commits,
        "partition_deltas": partition_deltas,
        "total_advanced_offsets": advanced_total,
        "errors": errors,
    }
