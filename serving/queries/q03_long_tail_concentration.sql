-- Q03: Long-tail distribution and Top-K / Top-1 pct view concentration share.
-- Parameters: %(language)s, %(start_date)s, %(end_date)s
WITH ranked AS (
    SELECT
        page_title,
        sum(total_views) AS page_views,
        row_number() OVER (ORDER BY sum(total_views) DESC, page_title ASC) AS rk
    FROM {database}.{table_prefix}gold_pageviews_daily
    WHERE language = %(language)s
      AND event_date >= toDate(%(start_date)s)
      AND event_date <= toDate(%(end_date)s)
    GROUP BY page_title
),
totals AS (
    SELECT
        count() AS total_pages_cnt,
        sum(page_views) AS grand_total_views
    FROM ranked
)
SELECT
    totals.total_pages_cnt AS total_pages,
    totals.grand_total_views AS total_views,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 10) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_10_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 100) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_100_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= 1000) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1000_share_pct,
    round(if(totals.grand_total_views > 0, sumIf(ranked.page_views, ranked.rk <= greatest(1, toUInt64(ceil(totals.total_pages_cnt * 0.01)))) * 100.0 / totals.grand_total_views, 0.0), 2) AS top_1pct_share_pct
FROM ranked
CROSS JOIN totals
GROUP BY totals.total_pages_cnt, totals.grand_total_views
