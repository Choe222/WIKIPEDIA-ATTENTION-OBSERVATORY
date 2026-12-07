from __future__ import annotations

from datetime import date, datetime, timezone
import os
import socket

import pytest

clickhouse_connect = pytest.importorskip("clickhouse_connect")
pa = pytest.importorskip("pyarrow")

from serving import load_clickhouse as loader  # noqa: E402


def _clickhouse_reachable() -> bool:
    host = os.getenv("CH_HOST", "127.0.0.1")
    port = int(os.getenv("CH_PORT", "8123"))
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.fixture(scope="module")
def ch_test_db():
    if not _clickhouse_reachable():
        pytest.skip("ClickHouse is not running on CH_HOST:CH_PORT")
    host = os.getenv("CH_HOST", "127.0.0.1")
    port = int(os.getenv("CH_PORT", "8123"))
    user = os.getenv("CH_USER", "wiki_obs")
    password = os.getenv("CH_PASSWORD", "")
    db = "wiki_obs_pytest"

    client = clickhouse_connect.get_client(host=host, port=port, username=user, password=password)
    client.command(f"DROP DATABASE IF EXISTS {db}")
    loader.ensure_clickhouse_schema(client, database=db)
    yield client, db
    client.command(f"DROP DATABASE IF EXISTS {db}")
    client.close()


def test_bursts_preserve_two_hours_with_same_score_after_optimize(ch_test_db):
    client, db = ch_test_db
    day = date(2026, 11, 16)
    now = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)

    burst_batch = pa.table(
        {
            "event_date": pa.array([day, day], type=pa.date32()),
            "event_hour": pa.array(
                [
                    datetime(2026, 11, 16, 10, 0, tzinfo=timezone.utc),
                    datetime(2026, 11, 16, 11, 0, tzinfo=timezone.utc),
                ],
                type=pa.timestamp("s", tz="UTC"),
            ),
            "language": pa.array(["en", "en"]),
            "page_title": pa.array(["Same_Score_Page", "Same_Score_Page"]),
            "hourly_views": pa.array([500, 500], type=pa.uint64()),
            "baseline_mean": pa.array([50.0, 50.0], type=pa.float64()),
            "baseline_std": pa.array([10.0, 10.0], type=pa.float64()),
            "baseline_observed_hours": pa.array([48, 48], type=pa.uint16()),
            "z_score": pa.array([45.0, 45.0], type=pa.float64()),
            "growth_ratio": pa.array([9.82, 9.82], type=pa.float64()),
            "episode_id": pa.array([498562, 498562], type=pa.uint64()),
            "burst_duration_hours": pa.array([1, 2], type=pa.uint16()),
            "burst_active_hours": pa.array([1, 2], type=pa.uint16()),
            "episode_count": pa.array([1, 1], type=pa.uint16()),
            "attention_type": pa.array(["short_lived", "short_lived"]),
            "computed_at": pa.array([now, now], type=pa.timestamp("ms", tz="UTC")),
        }
    )
    rows, views = loader.publish_day_batches_atomically(
        ch_client=client,
        database=db,
        ch_table_short="gold_attention_bursts",
        day=day,
        batches=iter([burst_batch]),
        views_column="hourly_views",
    )
    assert (rows, views) == (2, 1000)
    client.command(f"OPTIMIZE TABLE {db}.gold_attention_bursts FINAL")
    cnt = int(client.query(f"SELECT count() FROM {db}.gold_attention_bursts").first_row[0])
    assert cnt == 2


def test_atomic_replace_partition_crash_safety_and_empty_day_drop_live(ch_test_db):
    client, db = ch_test_db
    day = date(2026, 11, 16)
    now = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)

    daily_v1 = pa.table(
        {
            "event_date": pa.array([day], type=pa.date32()),
            "language": pa.array(["en"]),
            "page_title": pa.array(["Main_Page"]),
            "total_views": pa.array([1000], type=pa.uint64()),
            "desktop_views": pa.array([400], type=pa.uint64()),
            "mobile_views": pa.array([600], type=pa.uint64()),
            "active_hours": pa.array([24], type=pa.uint16()),
            "peak_hourly_views": pa.array([120], type=pa.uint64()),
            "daily_rank": pa.array([1], type=pa.uint32()),
            "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
        }
    )
    loader.publish_day_batches_atomically(
        ch_client=client,
        database=db,
        ch_table_short="gold_pageviews_daily",
        day=day,
        batches=iter([daily_v1]),
        views_column="total_views",
    )
    assert int(client.query(f"SELECT sum(total_views) FROM {db}.daily_traffic_summary").first_row[0]) == 1000

    # Crash mid-load -> v1 daily AND summary MUST remain intact
    def _failing():
        yield daily_v1
        raise RuntimeError("boom mid-stream")

    with pytest.raises(RuntimeError, match="boom"):
        loader.publish_day_batches_atomically(
            ch_client=client,
            database=db,
            ch_table_short="gold_pageviews_daily",
            day=day,
            batches=_failing(),
            views_column="total_views",
        )
    assert int(client.query(f"SELECT sum(total_views) FROM {db}.gold_pageviews_daily").first_row[0]) == 1000
    assert int(client.query(f"SELECT sum(total_views) FROM {db}.daily_traffic_summary").first_row[0]) == 1000

    # Empty day publish -> both daily and summary partitions cleanly dropped (0 rows)
    loader.publish_day_batches_atomically(
        ch_client=client,
        database=db,
        ch_table_short="gold_pageviews_daily",
        day=day,
        batches=iter([]),
        views_column="total_views",
    )
    assert int(client.query(f"SELECT count() FROM {db}.gold_pageviews_daily").first_row[0]) == 0
    assert int(client.query(f"SELECT count() FROM {db}.daily_traffic_summary").first_row[0]) == 0
