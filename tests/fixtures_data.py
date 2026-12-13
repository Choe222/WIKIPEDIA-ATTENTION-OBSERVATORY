"""Shared deterministic test fixtures for P0/P1/P3 verification across batch, streaming, and serving."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import gzip
from pathlib import Path

BASE_HOUR = datetime(2026, 11, 16, 0, tzinfo=timezone.utc)

# Raw Wikimedia lines covering:
# - EN/VI + desktop/mobile (en, en.m, vi, vi.m)
# - Percent-encoded UTF-8 titles, literal '+', malformed '%' escapes
# - Excluded namespaces (Special:, File:, Tập_tin:, Đặc_biệt:, Thể_loại:)
# - Duplicate/split lines for the same (lang, platform, page_title)
# - Zero-view / malformed lines
STANDARD_RAW_LINES: list[str] = [
    "en Main_Page 1200 0",
    "en.m Main_Page 800 0",
    'en "Quoted" 12 0',
    r'vi.m A\B 13 0',
    "en C++ 150 0",
    "en 100%_Pure 75 0",
    "en OpenAI_GPT 300 0",
    "en OpenAI_GPT 50 0",
    "vi L%C3%AA_Qu%E1%BB%91c_Phong 400 0",
    "vi.m L%C3%AA_Qu%E1%BB%91c_Phong 600 0",
    "en Special:Search 999 0",
    "en File:Example_Diagram.png 444 0",
    "vi Tập_tin:Minh_họa.png 333 0",
    "vi Đặc_biệt:Tìm_kiếm 222 0",
    "vi Th%E1%BB%83_lo%E1%BA%A1i:Khoa_h%E1%BB%8Dc 111 0",
    "fr Paris 500 0",
    "en Zero_Views 0 0",
]

# Expected normalized Silver/Stream aggregates for STANDARD_RAW_LINES:
# (language, platform, page_title) -> view_count
STANDARD_EXPECTED_AGGREGATES: dict[tuple[str, str, str], int] = {
    ("en", "desktop", "Main_Page"): 1200,
    ("en", "mobile", "Main_Page"): 800,
    ("en", "desktop", '"Quoted"'): 12,
    ("vi", "mobile", r"A\B"): 13,
    ("en", "desktop", "C++"): 150,
    ("en", "desktop", "100%_Pure"): 75,
    ("en", "desktop", "OpenAI_GPT"): 350,
    ("vi", "desktop", "Lê_Quốc_Phong"): 400,
    ("vi", "mobile", "Lê_Quốc_Phong"): 600,
}

# All-excluded / zero-accepted hour (valid empty hour, NOT a missing hour).
ALL_EXCLUDED_RAW_LINES: list[str] = [
    "en Special:RecentChanges 250 0",
    "vi Tập_tin:Unused.png 90 0",
    "en Zero_View_Page 0 0",
]

# Corrected version for the same hour:
# - Main_Page updated (1200 -> 1500)
# - OpenAI_GPT vanished (must be deleted on reconciliation)
# - New_Topic added
CORRECTED_RAW_LINES: list[str] = [
    "en Main_Page 1500 0",
    "en.m Main_Page 900 0",
    'en "Quoted" 12 0',
    r'vi.m A\B 13 0',
    "en C++ 150 0",
    "en 100%_Pure 75 0",
    "vi L%C3%AA_Qu%E1%BB%91c_Phong 400 0",
    "vi.m L%C3%AA_Qu%E1%BB%91c_Phong 600 0",
    "en New_Topic 250 0",
]

CORRECTED_EXPECTED_AGGREGATES: dict[tuple[str, str, str], int] = {
    ("en", "desktop", "Main_Page"): 1500,
    ("en", "mobile", "Main_Page"): 900,
    ("en", "desktop", '"Quoted"'): 12,
    ("vi", "mobile", r"A\B"): 13,
    ("en", "desktop", "C++"): 150,
    ("en", "desktop", "100%_Pure"): 75,
    ("vi", "desktop", "Lê_Quốc_Phong"): 400,
    ("vi", "mobile", "Lê_Quốc_Phong"): 600,
    ("en", "desktop", "New_Topic"): 250,
}


def write_raw_hour_gz(root: Path, ts: datetime, lines: list[str]) -> Path:
    """Write a Hive-partitioned Wikimedia raw pageviews gzip file and return its path."""
    target = (
        root
        / f"year={ts.strftime('%Y')}"
        / f"month={ts.strftime('%m')}"
        / f"day={ts.strftime('%d')}"
        / f"hour={ts.strftime('%H')}"
        / f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    body = ("\n".join(lines) + "\n") if lines else ""
    with gzip.open(target, "wt", encoding="utf-8") as fh:
        fh.write(body)
    return target


def build_midnight_burst_rows() -> list[tuple[datetime, str, str, str, int]]:
    """Build deterministic hourly Silver rows for a burst crossing UTC midnight with a 1h gap."""
    rows: list[tuple[datetime, str, str, str, int]] = []
    base_start = datetime(2026, 11, 9, 10, tzinfo=timezone.utc)
    for i in range(34):
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", 10))
        rows.append((base_start + timedelta(hours=i), "en", "desktop", "Gap_Event", 10))

    burst_start = datetime(2026, 11, 10, 20, tzinfo=timezone.utc)
    for i in range(26):
        rows.append((burst_start + timedelta(hours=i), "en", "desktop", "Midnight_Event", 5000))

    # 22:00Z and 00:00Z (next day): 1-hour gap -> elapsed=3, active=2
    rows.append((datetime(2026, 11, 10, 22, tzinfo=timezone.utc), "en", "desktop", "Gap_Event", 5000))
    rows.append((datetime(2026, 11, 11, 0, tzinfo=timezone.utc), "en", "desktop", "Gap_Event", 5000))
    return rows
