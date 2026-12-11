-- Q05: Normalized cross-language comparison (Base=100 daily index + mobile share pct).
-- Parameters: %(start_date)s, %(end_date)s
WITH lang_avg AS (
    SELECT
        language,
        avg(total_views) AS mean_daily_views
    FROM {database}.{table_prefix}daily_traffic_summary
    WHERE event_date >= toDate(%(start_date)s)
      AND event_date <= toDate(%(end_date)s)
    GROUP BY language
)
SELECT
    s.event_date AS event_date,
    s.language AS language,
    s.total_views AS total_views,
    round(if(s.total_views > 0, s.mobile_views * 100.0 / s.total_views, 0.0), 2) AS mobile_share_pct,
    round(if(a.mean_daily_views > 0, s.total_views * 100.0 / a.mean_daily_views, 0.0), 2) AS normalized_index
FROM {database}.{table_prefix}daily_traffic_summary AS s
INNER JOIN lang_avg AS a ON s.language = a.language
WHERE s.event_date >= toDate(%(start_date)s)
  AND s.event_date <= toDate(%(end_date)s)
ORDER BY s.event_date ASC, s.language ASC
