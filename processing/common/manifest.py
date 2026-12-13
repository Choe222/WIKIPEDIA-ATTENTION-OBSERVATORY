from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import re
from typing import Any

REQUIRED_GOLD_TABLES: tuple[str, ...] = (
    "pageviews_daily",
    "hourly_traffic_summary",
    "pageviews_hourly_top",
    "attention_bursts",
)

SUPPORTED_MANIFEST_VERSIONS: tuple[int, ...] = (1, 2)

STREAM_MANIFEST_SCHEMA_VERSION = 1
REQUIRED_STREAM_TABLES: tuple[str, ...] = (
    "hourly_traffic_summary",
    "pageviews_hourly_top",
)


class ManifestValidationError(ValueError):
    """Raised when a Gold publication manifest violates the strict publication contract."""


def normalize_warehouse_root(uri: str) -> str:
    """Normalize S3/S3A or local warehouse root URIs for strict comparison."""
    cleaned = str(uri or "").strip().rstrip("/")
    if cleaned.startswith("s3a://"):
        cleaned = "s3://" + cleaned[len("s3a://") :]
    return cleaned


def _parse_iso_date(value: Any, field_name: str) -> date:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    if not isinstance(value, str) or not value.strip():
        raise ManifestValidationError(f"Manifest field '{field_name}' must be an ISO date string.")
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError as exc:
        raise ManifestValidationError(
            f"Manifest field '{field_name}' has invalid ISO date '{value}'."
        ) from exc


def _parse_iso_utc_datetime(value: Any, field_name: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise ManifestValidationError(
            f"Manifest field '{field_name}' must be a non-empty ISO UTC timestamp string."
        )
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ManifestValidationError(
            f"Manifest field '{field_name}' has invalid timestamp '{value}'."
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_publication_manifest(
    manifest: Any,
    expected_catalog_type: str | None = None,
    expected_warehouse_root: str | None = None,
    req_start_date: date | str | None = None,
    req_end_date: date | str | None = None,
) -> dict[str, Any]:
    """Validate a Gold publication manifest strictly before any downstream mutation."""
    if not isinstance(manifest, dict):
        raise ManifestValidationError("Manifest must be a JSON object.")

    schema_version = manifest.get("schema_version")
    if not _is_strict_int(schema_version) or schema_version not in SUPPORTED_MANIFEST_VERSIONS:
        raise ManifestValidationError(
            f"Unsupported or missing manifest schema_version={schema_version!r}; "
            f"expected one of {SUPPORTED_MANIFEST_VERSIONS}."
        )

    run_id = manifest.get("run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ManifestValidationError("Manifest field 'run_id' must be a non-empty string.")

    status = manifest.get("status")
    if status != "COMMITTED":
        raise ManifestValidationError(
            f"Refusing non-COMMITTED manifest: status={status!r}."
        )

    catalog_type = manifest.get("catalog_type")
    if not isinstance(catalog_type, str) or not catalog_type.strip():
        raise ManifestValidationError("Manifest field 'catalog_type' must be a non-empty string.")
    if expected_catalog_type is not None and catalog_type != expected_catalog_type:
        raise ManifestValidationError(
            f"Manifest catalog_type={catalog_type!r} does not match expected {expected_catalog_type!r}."
        )

    warehouse_root = manifest.get("warehouse_root")
    if not isinstance(warehouse_root, str) or not warehouse_root.strip():
        raise ManifestValidationError("Manifest field 'warehouse_root' must be a non-empty string.")
    if expected_warehouse_root is not None:
        norm_actual = normalize_warehouse_root(warehouse_root)
        norm_expected = normalize_warehouse_root(expected_warehouse_root)
        if norm_actual != norm_expected:
            raise ManifestValidationError(
                f"Manifest warehouse_root={warehouse_root!r} (normalized {norm_actual!r}) "
                f"does not match expected {expected_warehouse_root!r} (normalized {norm_expected!r})."
            )

    m_start = _parse_iso_date(manifest.get("start_date"), "start_date")
    m_end = _parse_iso_date(manifest.get("end_date"), "end_date")
    if m_end < m_start:
        raise ManifestValidationError(
            f"Manifest end_date ({m_end}) is earlier than start_date ({m_start})."
        )
    if req_start_date is not None:
        r_start = _parse_iso_date(req_start_date, "req_start_date")
        if m_start > r_start:
            raise ManifestValidationError(
                f"Manifest date range {m_start}..{m_end} does not cover requested start_date {r_start}."
            )
    if req_end_date is not None:
        r_end = _parse_iso_date(req_end_date, "req_end_date")
        if m_end < r_end:
            raise ManifestValidationError(
                f"Manifest date range {m_start}..{m_end} does not cover requested end_date {r_end}."
            )

    tables = manifest.get("tables")
    if not isinstance(tables, dict):
        raise ManifestValidationError("Manifest field 'tables' must be a JSON object.")

    for tbl_name in REQUIRED_GOLD_TABLES:
        entry = tables.get(tbl_name)
        if not isinstance(entry, dict):
            raise ManifestValidationError(
                f"Manifest missing required Gold table entry '{tbl_name}'."
            )
        snap_id = entry.get("snapshot_id")
        if not _is_strict_int(snap_id) or snap_id <= 0:
            raise ManifestValidationError(
                f"Manifest table '{tbl_name}' has invalid snapshot_id={snap_id!r}; "
                "must be a positive integer."
            )

    if schema_version >= 2:
        coverage_status = manifest.get("coverage_status")
        if coverage_status not in ("complete", "partial"):
            raise ManifestValidationError(
                f"Manifest v2 field 'coverage_status' must be 'complete' or 'partial', got {coverage_status!r}."
            )
        publication_status = manifest.get("publication_status")
        if publication_status not in ("final", "provisional"):
            raise ManifestValidationError(
                f"Manifest v2 field 'publication_status' must be 'final' or 'provisional', got {publication_status!r}."
            )
        if (coverage_status == "complete" and publication_status != "final") or (
            coverage_status == "partial" and publication_status != "provisional"
        ):
            raise ManifestValidationError(
                f"Inconsistent manifest v2 status pair: coverage_status={coverage_status!r}, "
                f"publication_status={publication_status!r}."
            )
        _parse_iso_utc_datetime(manifest.get("cutoff_hour"), "cutoff_hour")
        expected_hours = manifest.get("expected_hours")
        available_hours = manifest.get("available_hours")
        if not _is_strict_int(expected_hours) or expected_hours < 0:
            raise ManifestValidationError(
                f"Manifest v2 field 'expected_hours' must be a non-negative integer, got {expected_hours!r}."
            )
        if not _is_strict_int(available_hours) or available_hours < 0 or available_hours > expected_hours:
            raise ManifestValidationError(
                f"Manifest v2 field 'available_hours' ({available_hours!r}) must be in [0, expected_hours={expected_hours}]."
            )

        if coverage_status == "complete" and (
            expected_hours != (m_end - m_start).days * 24 + 24
            or available_hours != expected_hours
            or manifest.get("missing_hours")
            or manifest.get("unpublished_hours")
        ):
            raise ManifestValidationError("Final coverage must include every hour of the date range.")
    return manifest


def parse_utc_hour_iso(value: str) -> datetime:
    """Parse YYYY-MM-DDTHH or ISO UTC timestamp into a UTC datetime truncated to the hour."""
    text = value.strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}", text):
        return datetime.strptime(text, "%Y-%m-%dT%H").replace(tzinfo=timezone.utc)
    dt = _parse_iso_utc_datetime(text, "cutoff_hour")
    return dt.replace(minute=0, second=0, microsecond=0)


def compute_cutoff_hour(
    end_date: date,
    now_utc: datetime | None = None,
    explicit_cutoff: datetime | str | None = None,
) -> datetime:
    """Compute the UTC cutoff hour for [start_date, end_date]."""
    if explicit_cutoff is not None and explicit_cutoff != "":
        if isinstance(explicit_cutoff, str):
            return parse_utc_hour_iso(explicit_cutoff)
        return explicit_cutoff.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)

    now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    )
    end_day_last_hour = datetime.combine(
        end_date, datetime.min.time(), tzinfo=timezone.utc
    ) + timedelta(hours=23)
    if end_date < now.date():
        return end_day_last_hour
    return min(now - timedelta(hours=2), end_day_last_hour)


def classify_hourly_coverage(
    start_date: date,
    end_date: date,
    cutoff_hour: datetime,
    silver_present_hours: set[datetime],
    silver_markers: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Classify every UTC hour in [start_date 00:00, end_date 23:00] into 4 coverage states."""
    markers = silver_markers or {}
    cutoff = cutoff_hour.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    normalized_present = {
        dt.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
        for dt in silver_present_hours
    }

    start_hour = datetime.combine(start_date, datetime.min.time(), tzinfo=timezone.utc)
    end_hour = datetime.combine(end_date, datetime.min.time(), tzinfo=timezone.utc) + timedelta(hours=23)

    covered_hours: list[str] = []
    zero_view_hours: list[str] = []
    missing_hours: list[str] = []
    unpublished_hours: list[str] = []
    expected_hours = 0
    expected_through_cutoff_hours = 0

    current = start_hour
    while current <= end_hour:
        expected_hours += 1
        if current <= cutoff:
            expected_through_cutoff_hours += 1
        hour_iso = current.strftime("%Y-%m-%dT%H:00:00Z")
        hour_key = current.strftime("%Y-%m-%dT%H")
        marker = markers.get(hour_key) or markers.get(hour_iso)

        if current in normalized_present:
            covered_hours.append(hour_iso)
        elif isinstance(marker, dict) and marker.get("status") == "zero_view":
            zero_view_hours.append(hour_iso)
        elif current <= cutoff:
            missing_hours.append(hour_iso)
        else:
            unpublished_hours.append(hour_iso)

        current += timedelta(hours=1)

    available_hours = len(covered_hours) + len(zero_view_hours)
    coverage_status = (
        "complete" if (len(missing_hours) == 0 and len(unpublished_hours) == 0) else "partial"
    )
    publication_status = "final" if coverage_status == "complete" else "provisional"

    return {
        "cutoff_hour": cutoff.strftime("%Y-%m-%dT%H:00:00Z"),
        "expected_hours": expected_hours,
        "expected_through_cutoff_hours": expected_through_cutoff_hours,
        "available_hours": available_hours,
        "covered_hours": sorted(covered_hours),
        "zero_view_hours": sorted(zero_view_hours),
        "missing_hours": sorted(missing_hours),
        "unpublished_hours": sorted(unpublished_hours),
        "coverage_status": coverage_status,
        "publication_status": publication_status,
    }


def validate_stream_manifest(
    manifest: Any,
    expected_catalog_type: str | None = None,
    expected_warehouse_root: str | None = None,
    expected_session_id: str | None = None,
) -> dict[str, Any]:
    """Validate a Stream Serving Manifest v1 strictly before any downstream ClickHouse mutation."""
    if not isinstance(manifest, dict):
        raise ManifestValidationError("Stream manifest must be a JSON object.")

    schema_version = manifest.get("schema_version")
    if not _is_strict_int(schema_version) or schema_version != STREAM_MANIFEST_SCHEMA_VERSION:
        raise ManifestValidationError(
            f"Unsupported stream manifest schema_version={schema_version!r}; "
            f"expected {STREAM_MANIFEST_SCHEMA_VERSION}."
        )

    source_mode = manifest.get("source_mode")
    if source_mode != "stream":
        raise ManifestValidationError(
            f"Stream manifest source_mode must be 'stream', got {source_mode!r}."
        )

    status = manifest.get("status")
    if status != "COMMITTED":
        raise ManifestValidationError(
            f"Refusing non-COMMITTED stream manifest: status={status!r}."
        )

    publication_status = manifest.get("publication_status")
    if publication_status != "provisional":
        raise ManifestValidationError(
            f"Stream manifest publication_status must be 'provisional', got {publication_status!r}."
        )

    for req_str in ("run_id", "session_id", "catalog_type", "warehouse_root"):
        val = manifest.get(req_str)
        if not isinstance(val, str) or not val.strip():
            raise ManifestValidationError(
                f"Stream manifest field '{req_str}' must be a non-empty string."
            )

    if expected_session_id is not None and manifest["session_id"] != expected_session_id:
        raise ManifestValidationError(
            f"Stream manifest session_id={manifest['session_id']!r} does not match expected {expected_session_id!r}."
        )
    if expected_catalog_type is not None and manifest["catalog_type"] != expected_catalog_type:
        raise ManifestValidationError(
            f"Stream manifest catalog_type={manifest['catalog_type']!r} does not match expected {expected_catalog_type!r}."
        )
    if expected_warehouse_root is not None:
        norm_actual = normalize_warehouse_root(manifest["warehouse_root"])
        norm_expected = normalize_warehouse_root(expected_warehouse_root)
        if norm_actual != norm_expected:
            raise ManifestValidationError(
                f"Stream manifest warehouse_root={manifest['warehouse_root']!r} "
                f"does not match expected {expected_warehouse_root!r}."
            )

    tables = manifest.get("tables")
    if not isinstance(tables, dict):
        raise ManifestValidationError("Stream manifest field 'tables' must be a JSON object.")
    for tbl_name in REQUIRED_STREAM_TABLES:
        entry = tables.get(tbl_name)
        if not isinstance(entry, dict):
            raise ManifestValidationError(
                f"Stream manifest missing required table entry '{tbl_name}'."
            )
        snap_id = entry.get("snapshot_id")
        if not _is_strict_int(snap_id) or snap_id <= 0:
            raise ManifestValidationError(
                f"Stream manifest table '{tbl_name}' has invalid snapshot_id={snap_id!r}; "
                "must be a positive integer."
            )

    event_time_range = manifest.get("event_time_range")
    if not isinstance(event_time_range, dict):
        raise ManifestValidationError("Stream manifest field 'event_time_range' must be an object.")
    start_raw = event_time_range.get("start_hour")
    end_raw = event_time_range.get("end_hour")
    if start_raw == "" and end_raw == "":
        pass
    elif isinstance(start_raw, str) and isinstance(end_raw, str) and start_raw and end_raw:
        start_dt = _parse_iso_utc_datetime(start_raw, "event_time_range.start_hour")
        end_dt = _parse_iso_utc_datetime(end_raw, "event_time_range.end_hour")
        if end_dt < start_dt:
            raise ManifestValidationError(
                f"Stream manifest event_time_range end_hour ({end_dt}) is earlier than start_hour ({start_dt})."
            )
    else:
        raise ManifestValidationError(
            "Stream manifest 'event_time_range' must provide both 'start_hour' and 'end_hour' "
            "(either ISO UTC strings or both empty '')."
        )

    _parse_iso_utc_datetime(manifest.get("cutoff_hour"), "cutoff_hour")

    coverage = manifest.get("coverage")
    if not isinstance(coverage, dict):
        raise ManifestValidationError("Stream manifest field 'coverage' must be a JSON object.")
    for int_key in (
        "expected_hours",
        "complete_hours",
        "in_progress_hours",
        "missing_hours",
        "zero_view_hours",
    ):
        val = coverage.get(int_key)
        if not _is_strict_int(val) or val < 0:
            raise ManifestValidationError(
                f"Stream manifest coverage.{int_key} must be a non-negative integer, got {val!r}."
            )
    coverage_scope = coverage.get("coverage_scope")
    if coverage_scope not in ("full", "subset"):
        raise ManifestValidationError(
            f"Stream manifest coverage.coverage_scope must be 'full' or 'subset', got {coverage_scope!r}."
        )

    source_versions = manifest.get("source_versions")
    if not isinstance(source_versions, dict):
        raise ManifestValidationError("Stream manifest field 'source_versions' must be a JSON object.")
    for hr_key, sv_meta in source_versions.items():
        _parse_iso_utc_datetime(hr_key, "source_versions key")
        if not isinstance(sv_meta, dict):
            raise ManifestValidationError(
                f"Stream manifest source_versions[{hr_key!r}] must be an object."
            )

    return manifest
