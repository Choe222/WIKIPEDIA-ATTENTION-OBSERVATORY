from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import os
import socket
import threading

import pytest

clickhouse_connect = pytest.importorskip("clickhouse_connect")
pa = pytest.importorskip("pyarrow")

from serving import load_clickhouse as loader  # noqa: E402
from serving import migrations  # noqa: E402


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


def test_live_t2_v1_to_v2_migration_and_rollback(ch_test_db):
    client, _ = ch_test_db
    mig_db = "wiki_obs_pytest_mig"
    client.command(f"DROP DATABASE IF EXISTS {mig_db}")
    client.command(f"CREATE DATABASE {mig_db}")
    try:
        client.command(
            f"""
            CREATE TABLE {mig_db}.gold_pageviews_daily (
                event_date Date,
                language LowCardinality(String),
                page_title String,
                total_views UInt64,
                desktop_views UInt64,
                mobile_views UInt64,
                active_hours UInt16,
                peak_hourly_views UInt64,
                daily_rank UInt32,
                computed_at DateTime64(3, 'UTC')
            ) ENGINE = ReplacingMergeTree()
            PARTITION BY toYYYYMM(event_date)
            ORDER BY (language, event_date, daily_rank, page_title)
            """
        )
        client.command(
            f"""
            CREATE TABLE {mig_db}.daily_traffic_summary (
                event_date Date,
                language LowCardinality(String),
                total_views UInt64,
                desktop_views UInt64,
                mobile_views UInt64,
                page_count UInt64
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(event_date)
            ORDER BY (event_date, language)
            """
        )
        client.command(
            f"""
            CREATE MATERIALIZED VIEW {mig_db}.mv_daily_traffic_summary
            TO {mig_db}.daily_traffic_summary AS
            SELECT event_date, language, sum(total_views) AS total_views,
                   sum(desktop_views) AS desktop_views, sum(mobile_views) AS mobile_views,
                   count() AS page_count
            FROM {mig_db}.gold_pageviews_daily
            GROUP BY event_date, language
            """
        )
        client.command(
            f"""
            CREATE TABLE {mig_db}.publication_log (
                run_id String,
                published_at DateTime64(3, 'UTC'),
                start_date Date,
                end_date Date,
                status LowCardinality(String),
                snapshots_json String
            ) ENGINE = MergeTree()
            ORDER BY (published_at, run_id)
            """
        )
        d = date(2026, 11, 16)
        now = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)
        client.insert(
            f"{mig_db}.gold_pageviews_daily",
            [[d, "en", "Main_Page", 750, 300, 450, 12, 100, 1, now]],
            column_names=[
                "event_date",
                "language",
                "page_title",
                "total_views",
                "desktop_views",
                "mobile_views",
                "active_hours",
                "peak_hourly_views",
                "daily_rank",
                "computed_at",
            ],
        )

        res = migrations.ensure_and_migrate_clickhouse_schema(client, database=mig_db)
        assert res["status"] == "migrated"
        assert res["backup_tag"].startswith("v1_")
        assert res["seeded_generation_id"] is not None
        assert int(client.query(f"SELECT sum(total_views) FROM {mig_db}.gold_pageviews_daily").first_row[0]) == 750

        gen = migrations.resolve_active_generation(client, database=mig_db)
        assert gen is not None
        assert gen["generation_id"] == res["seeded_generation_id"]

        rb = migrations.rollback_clickhouse_migration(client, database=mig_db, backup_tag=res["backup_tag"])
        assert rb["status"] == "rolled_back"
        eng = client.query(
            f"SELECT engine, partition_key FROM system.tables WHERE database = '{mig_db}' AND name = 'gold_pageviews_daily'"
        ).first_row
        assert eng[0] == "ReplacingMergeTree"
        assert eng[1] == "toYYYYMM(event_date)"
        assert int(client.query(f"SELECT sum(total_views) FROM {mig_db}.gold_pageviews_daily").first_row[0]) == 750
    finally:
        client.command(f"DROP DATABASE IF EXISTS {mig_db}")


def test_live_t1_generation_swap_concurrent_readers_and_gc(ch_test_db, monkeypatch):
    client, db = ch_test_db
    gen_db = f"{db}_gen"
    client.command(f"DROP DATABASE IF EXISTS {gen_db}")
    loader.ensure_clickhouse_schema(client, database=gen_db)

    d1 = date(2026, 11, 15)
    d2 = date(2026, 11, 16)
    now = datetime(2026, 11, 16, 12, 0, tzinfo=timezone.utc)

    def _make_tables_for(day_views: dict[date, int]):
        out: dict[str, dict[str, pa.Table]] = {
            "pageviews_daily": {},
            "hourly_traffic_summary": {},
            "pageviews_hourly_top": {},
            "attention_bursts": {},
        }
        for d, views in day_views.items():
            d_str = d.isoformat()
            hr = datetime(d.year, d.month, d.day, 10, 0, tzinfo=timezone.utc)
            out["pageviews_daily"][d_str] = pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "language": pa.array(["en"]),
                    "page_title": pa.array([f"Page_{views}"]),
                    "total_views": pa.array([views], type=pa.uint64()),
                    "desktop_views": pa.array([views // 2], type=pa.uint64()),
                    "mobile_views": pa.array([views - views // 2], type=pa.uint64()),
                    "active_hours": pa.array([1], type=pa.uint16()),
                    "peak_hourly_views": pa.array([views], type=pa.uint64()),
                    "daily_rank": pa.array([1], type=pa.uint32()),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            )
            out["hourly_traffic_summary"][d_str] = pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "event_hour": pa.array([hr], type=pa.timestamp("s", tz="UTC")),
                    "language": pa.array(["en"]),
                    "total_views": pa.array([views], type=pa.uint64()),
                    "desktop_views": pa.array([views // 2], type=pa.uint64()),
                    "mobile_views": pa.array([views - views // 2], type=pa.uint64()),
                    "page_count": pa.array([1], type=pa.uint64()),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            )
            out["pageviews_hourly_top"][d_str] = pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "event_hour": pa.array([hr], type=pa.timestamp("s", tz="UTC")),
                    "language": pa.array(["en"]),
                    "page_title": pa.array([f"Page_{views}"]),
                    "hourly_views": pa.array([views], type=pa.uint64()),
                    "desktop_views": pa.array([views // 2], type=pa.uint64()),
                    "mobile_views": pa.array([views - views // 2], type=pa.uint64()),
                    "hourly_rank": pa.array([1], type=pa.uint32()),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            )
            out["attention_bursts"][d_str] = pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "event_hour": pa.array([hr], type=pa.timestamp("s", tz="UTC")),
                    "language": pa.array(["en"]),
                    "page_title": pa.array([f"Page_{views}"]),
                    "hourly_views": pa.array([views], type=pa.uint64()),
                    "baseline_mean": pa.array([10.0], type=pa.float64()),
                    "baseline_std": pa.array([2.0], type=pa.float64()),
                    "baseline_observed_hours": pa.array([24], type=pa.uint16()),
                    "z_score": pa.array([20.0], type=pa.float64()),
                    "growth_ratio": pa.array([10.0], type=pa.float64()),
                    "episode_id": pa.array([1], type=pa.uint64()),
                    "burst_duration_hours": pa.array([1], type=pa.uint16()),
                    "burst_active_hours": pa.array([1], type=pa.uint16()),
                    "episode_count": pa.array([1], type=pa.uint16()),
                    "attention_type": pa.array(["short_lived"]),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            )
        return out

    current_data = _make_tables_for({d1: 100, d2: 200})

    class _Scan:
        def __init__(self, tbl_arrow):
            self._tbl = tbl_arrow

        def to_arrow_batch_reader(self):
            return iter(self._tbl.to_batches()) if self._tbl is not None else iter([])

    class _StaticTbl:
        def __init__(self, name: str):
            self._name = name

        def scan(self, row_filter=None, snapshot_id=None):
            return _Scan(current_data[self._name].get(row_filter.literal.value))

    monkeypatch.setattr(loader, "get_iceberg_s3_properties_with_expiry", lambda region: ({"s3.region": region}, None, None))
    monkeypatch.setattr(loader, "load_iceberg_static_table", lambda s3_client, bucket, region, namespace, table, **kw: _StaticTbl(table))

    try:
        res1 = loader.publish_generation_atomically(
            s3_client=None,
            ch_client=client,
            bucket="bkt",
            region="ap-southeast-2",
            start_date=d1,
            end_date=d2,
            database=gen_db,
        )
        current_data = _make_tables_for({d2: 999})
        stop = threading.Event()
        seen: list[int] = []

        def _reader():
            rc = clickhouse_connect.get_client(
                host=os.getenv("CH_HOST", "127.0.0.1"),
                port=int(os.getenv("CH_PORT", "8123")),
                username=os.getenv("CH_USER", "wiki_obs"),
                password=os.getenv("CH_PASSWORD", ""),
            )
            try:
                while not stop.is_set():
                    g = migrations.resolve_active_generation(rc, database=gen_db)
                    if g:
                        p = g["table_prefix"]
                        s1 = int(rc.query(f"SELECT coalesce(sum(total_views), 0) FROM {gen_db}.{p}gold_pageviews_daily").first_row[0])
                        s2 = int(rc.query(f"SELECT coalesce(sum(total_views), 0) FROM {gen_db}.{p}daily_traffic_summary").first_row[0])
                        assert s1 == s2
                        assert s1 in (300, 1099)
                        seen.append(s1)
            finally:
                rc.close()

        t = threading.Thread(target=_reader)
        t.start()
        try:
            res2 = loader.publish_generation_atomically(
                s3_client=None,
                ch_client=client,
                bucket="bkt",
                region="ap-southeast-2",
                start_date=d2,
                end_date=d2,
                database=gen_db,
            )
        finally:
            stop.set()
            t.join(timeout=5)

        assert res2["generation_id"] != res1["generation_id"]
        assert len(seen) > 0
        dropped = loader.gc_old_generations(
            client,
            database=gen_db,
            retain_generations=1,
            gc_grace_seconds=0,
            now_utc=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        assert res1["table_prefix"] in dropped
    finally:
        client.command(f"DROP DATABASE IF EXISTS {gen_db}")


def test_live_p3_stream_generation_isolation_noop_crash_rollback_and_gc(ch_test_db, monkeypatch):
    client, db = ch_test_db
    s_db = f"{db}_stream_p3"
    client.command(f"DROP DATABASE IF EXISTS {s_db}")
    loader.ensure_clickhouse_schema(client, database=s_db)
    migrations.ensure_stream_serving_schema(client, database=s_db)

    d = date(2026, 11, 16)
    hr = datetime(2026, 11, 16, 16, 0, tzinfo=timezone.utc)
    now = datetime(2026, 11, 16, 16, 5, tzinfo=timezone.utc)

    # 1. Seed a batch generation in the same DB to verify batch/stream isolation
    batch_daily = pa.table(
        {
            "event_date": pa.array([d], type=pa.date32()),
            "language": pa.array(["en"]),
            "page_title": pa.array(["Batch_Page"]),
            "total_views": pa.array([5000], type=pa.uint64()),
            "desktop_views": pa.array([2000], type=pa.uint64()),
            "mobile_views": pa.array([3000], type=pa.uint64()),
            "active_hours": pa.array([1], type=pa.uint16()),
            "peak_hourly_views": pa.array([5000], type=pa.uint64()),
            "daily_rank": pa.array([1], type=pa.uint32()),
            "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
        }
    )
    loader.publish_day_batches_atomically(
        ch_client=client,
        database=s_db,
        ch_table_short="gold_pageviews_daily",
        day=d,
        batches=iter([batch_daily]),
        views_column="total_views",
    )
    loader.record_publication(
        ch_client=client,
        database=s_db,
        run_id="batch-run-1",
        start_date=d,
        end_date=d,
        snapshots={"pageviews_daily": 9001},
        generation_id="bgen-1",
        table_prefix="",
    )

    def _make_stream_tables(views: int):
        if views == 0:
            return {"hourly_traffic_summary": None, "pageviews_hourly_top": None}
        return {
            "hourly_traffic_summary": pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "event_hour": pa.array([hr], type=pa.timestamp("s", tz="UTC")),
                    "language": pa.array(["en"]),
                    "total_views": pa.array([views], type=pa.uint64()),
                    "desktop_views": pa.array([views // 2], type=pa.uint64()),
                    "mobile_views": pa.array([views - views // 2], type=pa.uint64()),
                    "page_count": pa.array([1], type=pa.uint64()),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            ),
            "pageviews_hourly_top": pa.table(
                {
                    "event_date": pa.array([d], type=pa.date32()),
                    "event_hour": pa.array([hr], type=pa.timestamp("s", tz="UTC")),
                    "language": pa.array(["en"]),
                    "page_title": pa.array(["Stream_Alpha"]),
                    "hourly_views": pa.array([views], type=pa.uint64()),
                    "desktop_views": pa.array([views // 2], type=pa.uint64()),
                    "mobile_views": pa.array([views - views // 2], type=pa.uint64()),
                    "hourly_rank": pa.array([1], type=pa.uint32()),
                    "computed_at": pa.array([now], type=pa.timestamp("ms", tz="UTC")),
                }
            ),
        }

    current_stream_data = _make_stream_tables(1000)

    class _Scan:
        def __init__(self, tbl_arrow):
            self._tbl = tbl_arrow

        def to_arrow_batch_reader(self):
            return iter(self._tbl.to_batches()) if self._tbl is not None else iter([])

    class _StaticTbl:
        def __init__(self, name: str):
            self._name = name

        def scan(self, row_filter=None, snapshot_id=None):
            return _Scan(current_stream_data[self._name])

    monkeypatch.setattr(loader, "get_iceberg_s3_properties_with_expiry", lambda region: ({"s3.region": region}, None, None))
    monkeypatch.setattr(loader, "load_iceberg_static_table", lambda s3_client, bucket, region, namespace, table, **kw: _StaticTbl(table))

    def _manifest(run_id: str, s1: int, s2: int, empty: bool = False):
        return {
            "schema_version": 1,
            "source_mode": "stream",
            "status": "COMMITTED",
            "publication_status": "provisional",
            "run_id": run_id,
            "session_id": "s1",
            "published_at": "2026-12-11T04:10:00Z",
            "catalog_type": "hadoop",
            "warehouse_root": "s3://bkt/iceberg-warehouse",
            "tables": {
                "hourly_traffic_summary": {"table": "lakehouse.streaming.hourly_traffic_summary", "snapshot_id": s1},
                "pageviews_hourly_top": {"table": "lakehouse.streaming.pageviews_hourly_top", "snapshot_id": s2},
            },
            "event_time_range": {"start_hour": "" if empty else "2026-11-16T16:00:00Z", "end_hour": "" if empty else "2026-11-16T16:00:00Z"},
            "cutoff_hour": "2026-11-16T16:00:00Z",
            "coverage": {"expected_hours": 1, "complete_hours": 1, "in_progress_hours": 0, "missing_hours": 0, "zero_view_hours": 1 if empty else 0, "coverage_scope": "full"},
            "source_versions": {"2026-11-16T16:00:00Z": {"source_version": "sha256:111111111111", "source_revision": 1}},
        }

    try:
        r1 = loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=client, bucket="bkt", region="ap-southeast-2",
            manifest=_manifest("sr-1", 11, 12), database=s_db,
        )
        assert r1["status"] == "committed"
        assert r1["load_rows"] == 2

        # 2. Unchanged snapshots -> strict noop
        r_noop = loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=client, bucket="bkt", region="ap-southeast-2",
            manifest=_manifest("sr-1-dup", 11, 12), database=s_db,
        )
        assert r_noop["status"] == "noop"
        assert r_noop["generation_id"] == r1["generation_id"]

        # 3. Failed load mid-publish leaves r1 active & cleans up staging tables
        current_stream_data = _make_stream_tables(2500)
        with pytest.raises(RuntimeError, match="fence lost"):
            loader.publish_stream_generation_atomically(
                s3_client=None, ch_client=client, bucket="bkt", region="ap-southeast-2",
                manifest=_manifest("sr-fail", 21, 22), database=s_db,
                fence_check=lambda: (_ for _ in ()).throw(RuntimeError("fence lost")),
            )
        active = migrations.resolve_active_stream_generation(client, database=s_db)
        assert active is not None and active["generation_id"] == r1["generation_id"]
        assert int(client.query(f"SELECT sum(total_views) FROM {s_db}.{active['table_prefix']}stream_hourly_traffic_summary").first_row[0]) == 1000

        # 4. Empty correction generation commits cleanly
        current_stream_data = _make_stream_tables(0)
        r_empty = loader.publish_stream_generation_atomically(
            s3_client=None, ch_client=client, bucket="bkt", region="ap-southeast-2",
            manifest=_manifest("sr-empty", 31, 32, empty=True), database=s_db,
        )
        assert r_empty["status"] == "committed"
        assert r_empty["load_rows"] == 0

        # 5. GC drops expired stream_pub_* generation (r1) without touching batch tables
        dropped = loader.gc_old_stream_generations(
            client, database=s_db, retain_generations=1, gc_grace_seconds=0,
            now_utc=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        assert r1["table_prefix"] in dropped
        assert int(client.query(f"SELECT sum(total_views) FROM {s_db}.gold_pageviews_daily").first_row[0]) == 5000

        # 6. Rollback disables stream mode while preserving batch generation
        rb = migrations.rollback_stream_serving_mode(client, database=s_db)
        assert rb["status"] == "disabled"
        assert migrations.resolve_active_stream_generation(client, database=s_db) is None
        batch_gen = migrations.resolve_active_generation(client, database=s_db)
        assert batch_gen is not None and batch_gen["generation_id"] == "bgen-1"
    finally:
        client.command(f"DROP DATABASE IF EXISTS {s_db}")


def test_live_q04_query_suite_and_e01_same_engine_with_storage_stats(ch_test_db):
    from serving import benchmark_raw_vs_preagg as bench
    from serving import dashboard as dash
    from serving import run_query_suite as suite

    client, _ = ch_test_db
    q_db = "wiki_obs_pytest_q04"
    client.command(f"DROP DATABASE IF EXISTS {q_db}")
    loader.ensure_clickhouse_schema(client, database=q_db)

    try:
        d = date(2026, 11, 16)
        hr = datetime(2026, 11, 16, 16, 0, tzinfo=timezone.utc)
        now = datetime(2026, 11, 16, 17, 0, tzinfo=timezone.utc)
        client.insert(
            f"{q_db}.gold_pageviews_daily",
            [
                [d, "en", "Main_Page", 1000, 600, 400, 1, 1000, 1, now],
                [d, "en", "Tail_Page", 20, 10, 10, 1, 20, 2, now],
                [d, "vi", "Trang_Chính", 300, 100, 200, 1, 300, 1, now],
            ],
            column_names=[
                "event_date", "language", "page_title", "total_views",
                "desktop_views", "mobile_views", "active_hours",
                "peak_hourly_views", "daily_rank", "computed_at",
            ],
        )
        client.insert(
            f"{q_db}.daily_traffic_summary",
            [
                [d, "en", 1020, 610, 410, 2],
                [d, "vi", 300, 100, 200, 1],
            ],
            column_names=["event_date", "language", "total_views", "desktop_views", "mobile_views", "page_count"],
        )
        client.insert(
            f"{q_db}.gold_pageviews_hourly_top",
            [[d, hr, "en", "Main_Page", 1000, 600, 400, 1, now]],
            column_names=["event_date", "event_hour", "language", "page_title", "hourly_views", "desktop_views", "mobile_views", "hourly_rank", "computed_at"],
        )
        client.insert(
            f"{q_db}.gold_attention_bursts",
            [[d, hr, "en", "Main_Page", 1000, 50.0, 10.0, 24, 95.0, 19.6, 100, 1, 1, 1, "short_lived", now]],
            column_names=[
                "event_date", "event_hour", "language", "page_title", "hourly_views",
                "baseline_mean", "baseline_std", "baseline_observed_hours", "z_score", "growth_ratio",
                "episode_id", "burst_duration_hours", "burst_active_hours", "episode_count",
                "attention_type", "computed_at",
            ],
        )

        # 1. All 6 Q04 SQL suite queries succeed against live ClickHouse
        results = suite.run_suite(
            client,
            database=q_db,
            table_prefix="",
            start_date="2026-11-16",
            end_date="2026-11-16",
            language="en",
            top_k=10,
            warm_runs=2,
        )
        assert len(results) == 6
        assert all(r["row_count"] >= 1 for r in results)

        # 2. Same-engine ClickHouse detail vs preagg benchmark matches and reports storage stats
        se = bench.benchmark_clickhouse_detail_vs_preagg(
            client,
            database=q_db,
            table_prefix="",
            target_date=d,
            iterations=2,
            include_storage_stats=True,
            build_refresh_seconds=1.5,
        )
        assert se["rows_match"] is True
        assert se["row_count"] == 2
        assert se["storage_stats"]["detail_rows"] == 3
        assert se["storage_stats"]["preagg_rows"] == 2
        assert se["storage_stats"]["detail_bytes"] > 0

        # 3. Dashboard normalized language index helper & long-tail concentration SQL
        import pandas as pd
        norm_df = dash.compute_normalized_language_index(
            pd.DataFrame([{"event_date": d, "language": "en", "total_views": 1020}, {"event_date": d, "language": "vi", "total_views": 300}])
        )
        assert list(norm_df["normalized_index"]) == [100.0, 100.0]

        dash._query_df = lambda sql, parameters=None: client.query_df(sql.replace(f"{dash.CH_DB}.", f"{q_db}."), parameters=parameters)
        conc_df = dash.load_long_tail_concentration("g1", "", "en", "2026-11-16")
        assert int(conc_df.iloc[0]["total_pages"]) == 2
        assert int(conc_df.iloc[0]["total_views"]) == 1020

        client.command(
            f"INSERT INTO {q_db}.gold_pageviews_daily "
            f"SELECT * REPLACE(event_date + 1 AS event_date, 'Next_Page' AS page_title) "
            f"FROM {q_db}.gold_pageviews_daily WHERE language = 'en' AND daily_rank = 1"
        )
        top_daily = suite.load_query_templates()["q01_top_pages_daily"].format(database=q_db, table_prefix="")
        first_per_day = client.query(top_daily, parameters={
            "start_date": "2026-11-16", "end_date": "2026-11-17", "language": "en", "top_k": 1,
        }).result_rows
        assert [row[2] for row in first_per_day] == ["Main_Page", "Next_Page"]
    finally:
        client.command(f"DROP DATABASE IF EXISTS {q_db}")
