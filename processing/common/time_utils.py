"""Shared UTC date/hour parsing and iteration helpers across pipeline layers."""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterator


def parse_utc_date(value: str) -> date:
    """Parse YYYY-MM-DD into a date object."""
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid date format '{value}'. Expected YYYY-MM-DD."
        ) from exc


def parse_utc_hour(value: str, *, allow_iso_suffix: bool = False) -> datetime:
    """Parse a UTC hour string into a timezone-aware UTC datetime."""
    cleaned = value.strip()
    if allow_iso_suffix:
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1]
        for fmt in ("%Y-%m-%dT%H", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M"):
            try:
                return datetime.strptime(cleaned, fmt).replace(tzinfo=timezone.utc)
            except ValueError:
                continue
        raise argparse.ArgumentTypeError(
            f"Invalid UTC hour '{value}'. Expected YYYY-MM-DDTHH (e.g. 2026-11-16T16)."
        )

    try:
        dt = datetime.strptime(cleaned, "%Y-%m-%dT%H")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"Invalid hour format '{value}'. Expected YYYY-MM-DDTHH."
        ) from exc
    return dt.replace(tzinfo=timezone.utc)


def iter_hours(start: datetime, end: datetime) -> Iterator[datetime]:
    """Yield every UTC hour in [start, end] inclusive."""
    current = start
    while current <= end:
        yield current
        current += timedelta(hours=1)


def coerce_utc_datetime(value: Any) -> datetime | None:
    """Coerce a datetime or ISO-8601 string (including trailing Z) to UTC datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
