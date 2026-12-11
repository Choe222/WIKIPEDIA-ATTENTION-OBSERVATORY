-- Q02: Weekly / day-of-week traffic pattern by language from preaggregated daily_traffic_summary.
-- Parameters: %(start_date)s, %(end_date)s
SELECT
    toDayOfWeek(event_date) AS dow_iso,
    language,
    count() AS days_observed,
    sum(total_views) AS sum_total_views,
    round(avg(total_views), 2) AS avg_daily_views,
    sum(desktop_views) AS desktop_views,
    sum(mobile_views) AS mobile_views
FROM {database}.{table_prefix}daily_traffic_summary
WHERE event_date >= toDate(%(start_date)s)
  AND event_date <= toDate(%(end_date)s)
GROUP BY dow_iso, language
ORDER BY dow_iso ASC, language ASC
