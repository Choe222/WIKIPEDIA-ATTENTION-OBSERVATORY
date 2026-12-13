from __future__ import annotations

import gzip
import importlib
import io
import sys
import types

import pytest


def _import_benchmark():
    if "clickhouse_connect" not in sys.modules:
        fake_ch = types.ModuleType("clickhouse_connect")
        fake_ch.get_client = object
        sys.modules["clickhouse_connect"] = fake_ch
    return importlib.import_module("serving.benchmark_raw_vs_preagg")


class _FakeS3Multi:
    def __init__(self, files: dict[str, str]) -> None:
        self._files = {}
        for k, content in files.items():
            buf = io.BytesIO()
            with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
                gz.write(content.encode("utf-8"))
            self._files[k] = buf.getvalue()

    def get_object(self, Bucket: str, Key: str):
        return {"Body": io.BytesIO(self._files[Key])}


def test_benchmark_raw_queries_enforce_silver_semantics_and_equivalence():
    bm = _import_benchmark()
    raw_hour_0 = "\n".join(
        [
            "en Special:Search 99999 0",
            "en - 88888 0",
            "fr Paris 50000 0",
            "en Robert_Pattinson 1000 0",
            "en.m Robert_Pattinson 500 0",
            "en Alpha_Page 150 0",
            "en Beta_Page 20 0",
            "en Gamma_Page 5 0",
            "vi L%C3%AA_Qu%E1%BB%91c_Phong 300 0",
            "vi.m L%C3%AA_Qu%E1%BB%91c_Phong 200 0",
            "vi Th%E1%BB%83_lo%E1%BA%A1i:Khoa_h%E1%BB%8Dc 400 0",
        ]
    ) + "\n"

    s3 = _FakeS3Multi({"raw/pageviews/h0.gz": raw_hour_0})
    keys = ["raw/pageviews/h0.gz"]

    q1 = bm.raw_q1_top_pages(s3, "bkt", keys, "en", limit=20)
    assert q1 == [
        ("Robert_Pattinson", 1500),
        ("Alpha_Page", 150),
        ("Beta_Page", 20),
        ("Gamma_Page", 5),
    ]
    bm.verify_q1_equivalence(q1, q1)
    with pytest.raises(AssertionError, match="Q1 semantic mismatch"):
        bm.verify_q1_equivalence(q1, [("Special:Search", 99999)])

    q2 = bm.raw_q2_traffic_summary(s3, "bkt", keys)
    assert q2 == {
        "en": {"total_views": 1675, "desktop_views": 1175, "mobile_views": 500, "page_count": 4},
        "vi": {"total_views": 500, "desktop_views": 300, "mobile_views": 200, "page_count": 1},
    }
    ch_q2 = [
        ("en", 1675, 1175, 500, 4),
        ("vi", 500, 300, 200, 1),
    ]
    bm.verify_q2_equivalence(q2, ch_q2)
    with pytest.raises(AssertionError, match="Q2 semantic mismatch"):
        bm.verify_q2_equivalence(q2, [("en", 1674, 1175, 500, 4), ("vi", 500, 300, 200, 1)])

    # Q3 must URL-decode titles so `L%C3%AA...` combines with mobile into 1 page of 500 views
    q3_vi = bm.raw_q3_long_tail(s3, "bkt", keys, "vi")
    assert q3_vi == {"100-999": 1}
    q3_en = bm.raw_q3_long_tail(s3, "bkt", keys, "en")
    assert q3_en == {"1-9": 1, "10-99": 1, "100-999": 1, "1000+": 1}
    bm.verify_q3_equivalence(q3_en, [("1-9", 1), ("10-99", 1), ("100-999", 1), ("1000+", 1)])
    with pytest.raises(AssertionError, match="Q3 semantic mismatch"):
        bm.verify_q3_equivalence(q3_en, [("1-9", 2), ("10-99", 1), ("100-999", 1), ("1000+", 1)])


def test_daily_benchmark_requires_exact_hourly_inputs():
    from datetime import date
    from unittest.mock import Mock

    bm = _import_benchmark()
    s3 = Mock()
    keys = [
        {"Key": f"raw/pageviews/year=2026/month=11/day=01/hour={h:02}/pageviews-20261101-{h:02}0000.gz"}
        for h in range(24)
    ]
    s3.get_paginator.return_value.paginate.return_value = [{"Contents": keys}]
    assert len(bm.list_raw_keys_for_date(s3, "test", date(2026, 11, 1))) == 24
    keys[0] = {"Key": "raw/pageviews/year=2026/month=11/day=01/hour=01/duplicate.gz"}
    with pytest.raises(ValueError, match="24 hourly"):
        bm.list_raw_keys_for_date(s3, "test", date(2026, 11, 1))
