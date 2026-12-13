2026-12-13 06:53:48,475 INFO Protecting 24 snapshot(s) across 8 manifest(s), 0 serving pin(s), active_leases=0
2026-12-13 06:53:59,058 INFO MAINTENANCE BEFORE lakehouse.silver.pageviews_hourly: {'file_count': 195, 'total_mb': 14903.04, 'avg_file_mb': 76.43, 'snapshot_count': 5}
2026-12-13 06:54:04,330 INFO MAINTENANCE BEFORE lakehouse.gold.pageviews_daily: {'file_count': 60, 'total_mb': 2649.1, 'avg_file_mb': 44.15, 'snapshot_count': 6}
2026-12-13 06:54:06,112 INFO MAINTENANCE BEFORE lakehouse.gold.hourly_traffic_summary: {'file_count': 60, 'total_mb': 0.18, 'avg_file_mb': 0.0, 'snapshot_count': 6}
2026-12-13 06:54:07,618 INFO MAINTENANCE BEFORE lakehouse.gold.pageviews_hourly_top: {'file_count': 60, 'total_mb': 0.79, 'avg_file_mb': 0.01, 'snapshot_count': 6}
2026-12-13 06:54:09,079 INFO MAINTENANCE BEFORE lakehouse.gold.attention_bursts: {'file_count': 60, 'total_mb': 18.98, 'avg_file_mb': 0.32, 'snapshot_count': 6}
{
  "results": [
    {
      "table": "lakehouse.silver.pageviews_hourly",
      "dry_run": true,
      "has_active_lease": false,
      "before": {
        "file_count": 195,
        "total_mb": 14903.04,
        "avg_file_mb": 76.43,
        "snapshot_count": 5
      },
      "after": {
        "file_count": 195,
        "total_mb": 14903.04,
        "avg_file_mb": 76.43,
        "snapshot_count": 5
      }
    },
    {
      "table": "lakehouse.gold.pageviews_daily",
      "dry_run": true,
      "has_active_lease": false,
      "before": {
        "file_count": 60,
        "total_mb": 2649.1,
        "avg_file_mb": 44.15,
        "snapshot_count": 6
      },
      "after": {
        "file_count": 60,
        "total_mb": 2649.1,
        "avg_file_mb": 44.15,
        "snapshot_count": 6
      }
    },
    {
      "table": "lakehouse.gold.hourly_traffic_summary",
      "dry_run": true,
      "has_active_lease": false,
      "before": {
        "file_count": 60,
        "total_mb": 0.18,
        "avg_file_mb": 0.0,
        "snapshot_count": 6
      },
      "after": {
        "file_count": 60,
        "total_mb": 0.18,
        "avg_file_mb": 0.0,
        "snapshot_count": 6
      }
    },
    {
      "table": "lakehouse.gold.pageviews_hourly_top",
      "dry_run": true,
      "has_active_lease": false,
      "before": {
        "file_count": 60,
        "total_mb": 0.79,
        "avg_file_mb": 0.01,
        "snapshot_count": 6
      },
      "after": {
        "file_count": 60,
        "total_mb": 0.79,
        "avg_file_mb": 0.01,
        "snapshot_count": 6
      }
    },
    {
      "table": "lakehouse.gold.attention_bursts",
      "dry_run": true,
      "has_active_lease": false,
      "before": {
        "file_count": 60,
        "total_mb": 18.98,
        "avg_file_mb": 0.32,
        "snapshot_count": 6
      },
      "after": {
        "file_count": 60,
        "total_mb": 18.98,
        "avg_file_mb": 0.32,
        "snapshot_count": 6
      }
    }
  ],
  "has_active_lease": false
}
