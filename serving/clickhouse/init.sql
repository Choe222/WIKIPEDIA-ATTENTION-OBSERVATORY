CREATE DATABASE IF NOT EXISTS wiki_obs;

-- All serving tables use daily PARTITION BY event_date + MergeTree() so the loader
-- publishes complete validated day snapshots atomically via staging + REPLACE PARTITION
-- (or DROP PARTITION for legitimately empty days) inside immutable generation tables.

CREATE TABLE IF NOT EXISTS wiki_obs.gold_pageviews_daily (
    event_date         Date,
    language           LowCardinality(String),
    page_title         String,
    total_views        UInt64,
    desktop_views      UInt64,
    mobile_views       UInt64,
    active_hours       UInt16,
    peak_hourly_views  UInt64,
    daily_rank         UInt32,
    computed_at        DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (language, event_date, daily_rank, page_title);

-- Grain is hourly: (language, event_date, event_hour, page_title).
-- Explicitly includes event_hour in ORDER BY and excludes mutable z_score from key
-- so two burst hours on the same day can never collide or be deduplicated.
CREATE TABLE IF NOT EXISTS wiki_obs.gold_attention_bursts (
    event_date               Date,
    event_hour               DateTime('UTC'),
    language                 LowCardinality(String),
    page_title               String,
    hourly_views             UInt64,
    baseline_mean            Float64,
    baseline_std             Float64,
    baseline_observed_hours  UInt16 DEFAULT 0,
    z_score                  Float64,
    growth_ratio             Float64,
    episode_id               UInt64,
    burst_duration_hours     UInt16,
    burst_active_hours       UInt16 DEFAULT 0,
    episode_count            UInt16,
    attention_type           LowCardinality(String),
    computed_at              DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (language, attention_type, event_date, event_hour, page_title);

-- Explicitly staged and replaced alongside gold_pageviews_daily in the same
-- publication protocol (no fragile insert-triggered Materialized View).
CREATE TABLE IF NOT EXISTS wiki_obs.daily_traffic_summary (
    event_date     Date,
    language       LowCardinality(String),
    total_views    UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    page_count     UInt64
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, language);

CREATE TABLE IF NOT EXISTS wiki_obs.gold_hourly_traffic_summary (
    event_date     Date,
    event_hour     DateTime('UTC'),
    language       LowCardinality(String),
    total_views    UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    page_count     UInt64,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, language, event_hour);

CREATE TABLE IF NOT EXISTS wiki_obs.gold_pageviews_hourly_top (
    event_date     Date,
    event_hour     DateTime('UTC'),
    language       LowCardinality(String),
    page_title     String,
    hourly_views   UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    hourly_rank    UInt32,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (language, event_date, event_hour, hourly_rank, page_title);

-- Audit, generation pointer, & cache-invalidation log recording committed cross-table runs.
CREATE TABLE IF NOT EXISTS wiki_obs.publication_log (
    run_id              String,
    generation_id       String DEFAULT '',
    table_prefix        String DEFAULT '',
    published_at        DateTime64(3, 'UTC'),
    start_date          Date,
    end_date            Date,
    cutoff_hour         String DEFAULT '',
    publication_status  LowCardinality(String) DEFAULT '',
    coverage_status     LowCardinality(String) DEFAULT '',
    expected_hours      UInt32 DEFAULT 0,
    available_hours     UInt32 DEFAULT 0,
    manifest_uri        String DEFAULT '',
    status              LowCardinality(String),
    snapshots_json      String
)
ENGINE = MergeTree()
ORDER BY (published_at, run_id);

-- Schema version & reversible migration ledger.
CREATE TABLE IF NOT EXISTS wiki_obs.schema_migrations (
    version        UInt32,
    applied_at     DateTime64(3, 'UTC'),
    status         LowCardinality(String),
    description    String,
    backup_tag     String,
    metadata_json  String
)
ENGINE = MergeTree()
ORDER BY (applied_at, version);

-- Additive isolated Streaming Replay serving tables & pointer log (source_mode = 'stream').
CREATE TABLE IF NOT EXISTS wiki_obs.stream_hourly_traffic_summary (
    event_date     Date,
    event_hour     DateTime('UTC'),
    language       LowCardinality(String),
    total_views    UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    page_count     UInt64,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (event_date, language, event_hour);

CREATE TABLE IF NOT EXISTS wiki_obs.stream_pageviews_hourly_top (
    event_date     Date,
    event_hour     DateTime('UTC'),
    language       LowCardinality(String),
    page_title     String,
    hourly_views   UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    hourly_rank    UInt32,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY event_date
ORDER BY (language, event_date, event_hour, hourly_rank, page_title);

CREATE TABLE IF NOT EXISTS wiki_obs.stream_publication_log (
    run_id              String,
    session_id          String DEFAULT '',
    generation_id       String DEFAULT '',
    table_prefix        String DEFAULT '',
    published_at        DateTime64(3, 'UTC'),
    start_hour          String DEFAULT '',
    end_hour            String DEFAULT '',
    cutoff_hour         String DEFAULT '',
    publication_status  LowCardinality(String) DEFAULT 'provisional',
    coverage_scope      LowCardinality(String) DEFAULT 'full',
    expected_hours      UInt32 DEFAULT 0,
    complete_hours      UInt32 DEFAULT 0,
    in_progress_hours   UInt32 DEFAULT 0,
    missing_hours       UInt32 DEFAULT 0,
    zero_view_hours     UInt32 DEFAULT 0,
    manifest_uri        String DEFAULT '',
    status              LowCardinality(String),
    snapshots_json      String
)
ENGINE = MergeTree()
ORDER BY (published_at, run_id);
