-- Q04: Attention burst summary by classification (short_lived, sustained, recurring).
-- Parameters: %(language)s, %(start_date)s, %(end_date)s
SELECT
    attention_type,
    count() AS page_hour_count,
    uniqExact((page_title, episode_id)) AS episode_count,
    round(max(z_score), 2) AS max_z_score,
    max(burst_duration_hours) AS max_duration_hours
FROM {database}.{table_prefix}gold_attention_bursts
WHERE language = %(language)s
  AND event_date >= toDate(%(start_date)s)
  AND event_date <= toDate(%(end_date)s)
GROUP BY attention_type
ORDER BY page_hour_count DESC, attention_type ASC
