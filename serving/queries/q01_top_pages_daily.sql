-- Q01: Top-K daily pages by total_views with explicit deterministic tie-breaker (daily_rank ASC, page_title ASC).
-- Parameters: %(language)s, %(start_date)s, %(end_date)s, %(top_k)s
SELECT
    event_date,
    language,
    page_title,
    total_views,
    desktop_views,
    mobile_views,
    peak_hourly_views,
    daily_rank
FROM {database}.{table_prefix}gold_pageviews_daily
WHERE language = %(language)s
  AND event_date >= toDate(%(start_date)s)
  AND event_date <= toDate(%(end_date)s)
  AND daily_rank <= %(top_k)s
ORDER BY event_date ASC, daily_rank ASC, page_title ASC
