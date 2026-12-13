from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import io
import json
from unittest.mock import MagicMock, patch

import pytest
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

    def put_object(self, Bucket, Key, Body, ContentType, Metadata=None, IfNoneMatch=None, **kwargs):
        if IfNoneMatch == "*" and Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        data = Body.read() if hasattr(Body, "read") else Body
        self.objects[Key] = (data, Metadata or {})
        return {"VersionId": "v1"}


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

def test_original_is_immutable_and_retry_checks_source():
    client = _FakeS3()
    session = MagicMock()
    ts = datetime(2026, 11, 1, tzinfo=timezone.utc)
    raw = _gzip_bytes("en A 1 0\nfr B 2 0\n")
    changed = _gzip_bytes("en A 3 0\n")
    session.get.side_effect = [_FakeResponse(200, b) for b in (raw, raw, changed)]
    args = (session, client, "test", ts, {b"en"})
    result = ing.ingest_hour(*args)
    original = result["original_key"]
    assert client.objects[original][0] == raw
    assert result["original_sha256"] == hashlib.sha256(raw).hexdigest()
    assert result["original_bytes"] == len(raw)
    selected = result["s3_key"]
    assert gzip.decompress(client.objects[selected][0]) == b"en A 1 0\n"
    assert ing.ingest_hour(*args)["original_sha256"] == result["original_sha256"]
    del client.objects[selected]
    assert ing.ingest_hour(*args)["sha256"] == result["sha256"]
    del client.objects[selected]
    with pytest.raises(ValueError, match="conflict"):
        ing.ingest_hour(*args)
    assert selected not in client.objects
    assert client.objects[original][0] == raw


def test_backfill_originals_updates_legacy_object_and_then_skips():
    client = _FakeS3()
    session = MagicMock()
    ts = datetime(2026, 11, 2, 1, tzinfo=timezone.utc)
    selected_key = ing.build_s3_key(ts, prefix="raw/pageviews")
    original_key = ing.build_s3_key(ts, prefix="raw/originals")
    raw = _gzip_bytes("en Main_Page 100 0\nfr Other 50 0\n")

    # Simulate legacy raw/pageviews object lacking original_sha256 / raw/originals/
    legacy_selected = _gzip_bytes("en Main_Page 100 0\n")
    client.put_object(
        Bucket="test",
        Key=selected_key,
        Body=io.BytesIO(legacy_selected),
        ContentType="application/gzip",
        Metadata={
            "domains": "en,en.m,vi,vi.m",
            "total_rows": "2",
            "kept_rows": "1",
            "raw_bytes": str(len(b"en Main_Page 100 0\n")),
            "compressed_bytes": str(len(legacy_selected)),
            "sha256": hashlib.sha256(legacy_selected).hexdigest(),
        },
    )
    assert original_key not in client.objects

    session.get.return_value = _FakeResponse(200, raw)
    res = ing.ingest_hour(
        session=session,
        s3_client=client,
        bucket="test",
        ts=ts,
        target_domains={b"en", b"en.m", b"vi", b"vi.m"},
        backfill_originals=True,
    )
    assert res["status"] == "uploaded"
    assert client.objects[original_key][0] == raw
    assert res["original_sha256"] == hashlib.sha256(raw).hexdigest()
    assert client.objects[selected_key][1]["original_sha256"] == res["original_sha256"]

    # Second call with backfill_originals=True skips cleanly without HTTP call
    session.get.reset_mock()
    res_skip = ing.ingest_hour(
        session=session,
        s3_client=client,
        bucket="test",
        ts=ts,
        target_domains={b"en", b"en.m", b"vi", b"vi.m"},
        backfill_originals=True,
    )
    assert res_skip["status"] == "skipped"
    assert res_skip["original_sha256"] == res["original_sha256"]
    assert session.get.call_count == 0
