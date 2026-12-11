from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError

from ingestion import ingest_pageviews as ing


class _FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, dict[str, str]]] = {}

    def head_object(self, Bucket: str, Key: str):
        if Key not in self.objects:
            raise ClientError(
                {"Error": {"Code": "404"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "HeadObject",
            )
        _, meta = self.objects[Key]
        return {"Metadata": dict(meta)}

    def upload_fileobj(self, Fileobj, Bucket: str, Key: str, ExtraArgs=None):
        meta = (ExtraArgs or {}).get("Metadata", {})
        self.objects[Key] = (Fileobj.read(), dict(meta))

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str = ""):
        self.objects[Key] = (Body, {"content_type": ContentType})


class _FakeResponse:
    def __init__(self, status_code: int, body: bytes = b"") -> None:
        self.status_code = status_code
        self.raw = io.BytesIO(body)
        self.raw.decode_content = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def _gzip_bytes(text: str) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(text.encode("utf-8"))
    return buf.getvalue()


def test_ingest_missing_404_fails_strict_and_writes_partial_manifest(tmp_path):
    fake_s3 = _FakeS3()
    fake_session = MagicMock()
    fake_session.get.return_value = _FakeResponse(status_code=404)
    manifest_file = tmp_path / "ingest_manifest.json"

    with patch.object(ing, "get_thread_clients", return_value=(fake_session, fake_s3)):
        rc_strict = ing.main(
            [
                "--bucket",
                "wiki-obs-test",
                "--start",
                "2026-11-01T00",
                "--end",
                "2026-11-01T00",
                "--sleep-seconds",
                "0",
                "--manifest-s3-prefix",
                "",
                "--manifest-out",
                str(manifest_file),
            ]
        )

    assert rc_strict == 3
    manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
    assert manifest["coverage_status"] == "partial"
    assert manifest["counts"]["missing"] == 1
    assert manifest["totals"]["total_compressed_bytes"] == 0
    assert manifest["hours"][0]["source_url"].endswith("pageviews-20261101-000000.gz")

    with patch.object(ing, "get_thread_clients", return_value=(fake_session, fake_s3)):
        rc_allow = ing.main(
            [
                "--bucket",
                "wiki-obs-test",
                "--start",
                "2026-11-01T00",
                "--end",
                "2026-11-01T00",
                "--sleep-seconds",
                "0",
                "--manifest-s3-prefix",
                "",
                "--allow-missing",
            ]
        )
    assert rc_allow == 0


def test_ingest_detects_domain_metadata_mismatch_and_supports_overwrite():
    ts = datetime(2026, 11, 1, 0, tzinfo=timezone.utc)
    key = ing.build_s3_key(ts)
    fake_s3 = _FakeS3()
    fake_s3.objects[key] = (
        _gzip_bytes("en Main_Page 100 0\n"),
        {"domains": "en,en.m", "total_rows": "1", "kept_rows": "1"},
    )
    fake_session = MagicMock()
    raw_gz = _gzip_bytes("en Main_Page 100 0\nvi Trang_Ch%C3%ADnh 50 0\nfr Paris 20 0\n")
    fake_session.get.return_value = _FakeResponse(status_code=200, body=raw_gz)

    # Without overwrite flag -> must report domain_mismatch instead of silently skipping
    res_mismatch = ing.ingest_hour(
        session=fake_session,
        s3_client=fake_s3,
        bucket="wiki-obs-test",
        ts=ts,
        target_domains={b"en", b"en.m", b"vi", b"vi.m"},
        overwrite_on_domain_mismatch=False,
    )
    assert res_mismatch["status"] == "domain_mismatch"
    assert res_mismatch["existing_domains"] == "en,en.m"
    assert fake_session.get.call_count == 0

    # With overwrite flag -> re-ingests and updates domains metadata
    res_overwrite = ing.ingest_hour(
        session=fake_session,
        s3_client=fake_s3,
        bucket="wiki-obs-test",
        ts=ts,
        target_domains={b"en", b"en.m", b"vi", b"vi.m"},
        overwrite_on_domain_mismatch=True,
    )
    assert res_overwrite["status"] == "uploaded"
    assert res_overwrite["kept_rows"] == 2
    assert res_overwrite["raw_bytes"] > 0
    assert res_overwrite["compressed_bytes"] == len(fake_s3.objects[key][0])
    expected_sha = hashlib.sha256(fake_s3.objects[key][0]).hexdigest()
    assert res_overwrite["sha256"] == expected_sha
    assert res_overwrite["source_url"] == ing.build_wikimedia_url(ts)
    assert fake_s3.objects[key][1]["domains"] == "en,en.m,vi,vi.m"
    assert fake_s3.objects[key][1]["sha256"] == expected_sha
    assert fake_s3.objects[key][1]["compressed_bytes"] == str(res_overwrite["compressed_bytes"])
    assert fake_s3.objects[key][1]["raw_bytes"] == str(res_overwrite["raw_bytes"])

    # Matching metadata -> cleanly skips without downloading and preserves recorded stats
    fake_session.get.reset_mock()
    res_skip = ing.ingest_hour(
        session=fake_session,
        s3_client=fake_s3,
        bucket="wiki-obs-test",
        ts=ts,
        target_domains={b"en", b"en.m", b"vi", b"vi.m"},
    )
    assert res_skip["status"] == "skipped"
    assert res_skip["sha256"] == expected_sha
    assert res_skip["compressed_bytes"] == res_overwrite["compressed_bytes"]
    assert fake_session.get.call_count == 0
