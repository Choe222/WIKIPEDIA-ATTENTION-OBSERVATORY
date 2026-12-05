CREATE DATABASE IF NOT EXISTS wiki_obs;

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
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (language, event_date, daily_rank, page_title);

CREATE TABLE IF NOT EXISTS wiki_obs.gold_attention_bursts (
    event_date            Date,
    event_hour            DateTime('UTC'),
    language              LowCardinality(String),
    page_title            String,
    hourly_views          UInt64,
    baseline_mean         Float64,
    baseline_std          Float64,
    z_score               Float64,
    growth_ratio          Float64,
    episode_id            UInt32,
    burst_duration_hours  UInt16,
    episode_count         UInt16,
    attention_type        LowCardinality(String),
    computed_at           DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (language, attention_type, event_date, z_score, page_title);

CREATE TABLE IF NOT EXISTS wiki_obs.daily_traffic_summary (
    event_date     Date,
    language       LowCardinality(String),
    total_views    UInt64,
    desktop_views  UInt64,
    mobile_views   UInt64,
    page_count     UInt64
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, language);

CREATE MATERIALIZED VIEW IF NOT EXISTS wiki_obs.mv_daily_traffic_summary
TO wiki_obs.daily_traffic_summary
AS
SELECT
    event_date,
    language,
    sum(total_views) AS total_views,
    sum(desktop_views) AS desktop_views,
    sum(mobile_views) AS mobile_views,
    count() AS page_count
FROM wiki_obs.gold_pageviews_daily
GROUP BY event_date, language;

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
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(event_date)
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
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (language, event_date, event_hour, hourly_rank, page_title);
