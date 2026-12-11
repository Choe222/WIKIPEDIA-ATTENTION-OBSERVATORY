-- Q06: Hourly Top-K pages over a date window (UTC hour grain).
-- Parameters: %(language)s, %(start_date)s, %(end_date)s, %(top_k)s
SELECT
    event_hour,
    language,
    page_title,
    hourly_views,
    desktop_views,
    mobile_views,
    hourly_rank
FROM {database}.{table_prefix}gold_pageviews_hourly_top
WHERE language = %(language)s
  AND event_date >= toDate(%(start_date)s)
  AND event_date <= toDate(%(end_date)s)
  AND hourly_rank <= %(top_k)s
ORDER BY event_hour ASC, hourly_rank ASC, page_title ASC
