"""Single source of truth for Wikimedia pageview normalization & filtering rules.

Used across Batch Silver, Streaming Producer/Consumer, and Raw-vs-Preagg Benchmarks
so every pipeline layer enforces identical domain, namespace, and URL-decoding contracts.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from urllib.parse import unquote

ALLOWED_DOMAINS: tuple[str, ...] = ("en", "en.m", "vi", "vi.m")

EXCLUDED_NAMESPACE_PREFIXES: tuple[str, ...] = (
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

EXCLUDED_NAMESPACE_REGEX: str = (
    "^(?:" + "|".join(re.escape(p) for p in EXCLUDED_NAMESPACE_PREFIXES) + ")"
)
_EXCLUDED_NAMESPACE_PATTERN = re.compile(EXCLUDED_NAMESPACE_REGEX)

INVALID_PERCENT_ESCAPE_REGEX: str = r"%(?![0-9A-Fa-f]{2})"
_INVALID_PERCENT_ESCAPE_PATTERN = re.compile(INVALID_PERCENT_ESCAPE_REGEX)


def canonical_domains_csv(domains: Collection[str]) -> str:
    """Return a deterministic comma-separated domain string for metadata/manifest comparison."""
    return ",".join(sorted({d.strip() for d in domains if d.strip()}))


def safe_url_decode(raw_title: str) -> str:
    """Percent-decode page titles matching Silver's JVM url_decode contract.

    Preserves literal '+' characters and leaves strings with malformed '%' escapes
    unchanged rather than corrupting or raising.
    """
    if "%" in raw_title and not _INVALID_PERCENT_ESCAPE_PATTERN.search(raw_title):
        return unquote(raw_title)
    return raw_title


def is_excluded_title(title: str) -> bool:
    """Return True if a decoded page title should be filtered out by the Silver contract."""
    if not title or title == "-":
        return True
    return bool(_EXCLUDED_NAMESPACE_PATTERN.match(title))


def normalize_raw_pageview_line(
    raw_line: bytes,
    allowed_domains: Collection[str] = ALLOWED_DOMAINS,
) -> tuple[str, str, str, int] | None:
    """Parse and normalize one raw Wikimedia pageview line.

    Returns (language, platform, decoded_page_title, view_count) or None if the line
    is malformed, outside allowed_domains, non-positive, or in an excluded namespace.
    """
    text = raw_line.decode("utf-8", errors="replace").strip()
    if not text:
        return None
    parts = text.split(" ")
    if len(parts) < 3:
        return None

    domain_code, raw_title, raw_views = parts[0], parts[1], parts[2]
    if domain_code not in allowed_domains:
        return None

    try:
        views = int(raw_views)
    except ValueError:
        return None
    if views <= 0:
        return None

    title = safe_url_decode(raw_title)
    if is_excluded_title(title):
        return None

    language = domain_code.split(".")[0]
    platform = "mobile" if domain_code.endswith(".m") else "desktop"
    return (language, platform, title, views)
