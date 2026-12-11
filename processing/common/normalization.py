"""Single source of truth for Wikimedia pageview normalization & filtering rules.

Used across Batch Silver, Streaming Producer/Consumer, and Raw-vs-Preagg Benchmarks
so every pipeline layer enforces identical domain, namespace, and URL-decoding contracts.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
import hashlib
import re
from urllib.parse import unquote

EMPTY_CANONICAL_CHECKSUM: str = "0" * 64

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


def compute_source_version(payload_digest_or_etag: str) -> str:
    """Normalize a SHA-256 hex digest, ETag, or explicit version tag into a compact source_version token.

    - 64-char hex digest (or `sha256:<hex>`) -> `sha256:<12-hex-lower>`
    - Other non-empty token (e.g., ETag or caller `--source-version`) -> sanitized compact string
      with quotes/whitespace stripped and `|` replaced so `build_versioned_line_id` stays unambiguous.
    """
    raw = str(payload_digest_or_etag).strip().strip('"').strip("'")
    if not raw:
        raise ValueError("payload_digest_or_etag must be a non-empty string")

    if raw.lower().startswith("sha256:"):
        digest = raw.split(":", 1)[1].strip().lower()
        if not digest:
            raise ValueError("sha256: source version must include a non-empty digest")
        return f"sha256:{digest[:12]}"

    if re.fullmatch(r"[0-9a-fA-F]{64}", raw):
        return f"sha256:{raw[:12].lower()}"

    sanitized = raw.replace("|", "-")
    return sanitized


def build_versioned_line_id(event_hour_iso: str, source_version: str, line_no: int) -> str:
    """Build an immutable, source-versioned line_id: `{event_hour_iso}|{source_version}|{line_no}`."""
    if not event_hour_iso:
        raise ValueError("event_hour_iso must be non-empty")
    if not source_version:
        raise ValueError("source_version must be non-empty")
    if line_no < 0:
        raise ValueError("line_no must be >= 0")
    return f"{event_hour_iso}|{source_version}|{line_no}"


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


def canonical_event_line(
    event_hour_iso: str,
    source_version: str,
    line_id: str,
    language: str,
    platform: str,
    page_title: str,
    view_count: int,
) -> str:
    """Return the stable canonical string representation of one accepted data record."""
    return (
        f"{event_hour_iso}|{source_version}|{line_id}|"
        f"{language}|{platform}|{page_title}|{int(view_count)}"
    )


def canonical_event_hash_hex(
    event_hour_iso: str,
    source_version: str,
    line_id: str,
    language: str,
    platform: str,
    page_title: str,
    view_count: int,
) -> str:
    """Compute the 64-char lowercase SHA-256 hex digest for one canonical event record."""
    line = canonical_event_line(
        event_hour_iso=event_hour_iso,
        source_version=source_version,
        line_id=line_id,
        language=language,
        platform=platform,
        page_title=page_title,
        view_count=view_count,
    )
    return hashlib.sha256(line.encode("utf-8")).hexdigest()


def xor_hex_digests(digests: Iterable[str]) -> str:
    """Order-independently XOR-fold 64-char hex SHA-256 digests into one 64-char hex string."""
    acc = 0
    count = 0
    for digest in digests:
        cleaned = str(digest).strip().lower()
        if len(cleaned) != 64:
            raise ValueError(f"Expected 64-char hex digest, got {digest!r}")
        acc ^= int(cleaned, 16)
        count += 1
    if count == 0:
        return EMPTY_CANONICAL_CHECKSUM
    return f"{acc:064x}"


class SourceChecksumAccumulator:
    """Incremental O(1)-memory accumulator for source completion count, views, and XOR checksum."""

    def __init__(self) -> None:
        self.record_count: int = 0
        self.total_views: int = 0
        self._xor_acc: int = 0

    def add(
        self,
        event_hour_iso: str,
        source_version: str,
        line_id: str,
        language: str,
        platform: str,
        page_title: str,
        view_count: int,
    ) -> None:
        digest = canonical_event_hash_hex(
            event_hour_iso=event_hour_iso,
            source_version=source_version,
            line_id=line_id,
            language=language,
            platform=platform,
            page_title=page_title,
            view_count=view_count,
        )
        self._xor_acc ^= int(digest, 16)
        self.record_count += 1
        self.total_views += int(view_count)

    @property
    def canonical_checksum(self) -> str:
        if self.record_count == 0:
            return EMPTY_CANONICAL_CHECKSUM
        return f"{self._xor_acc:064x}"
