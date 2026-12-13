2026-12-13 08:40:28,770 INFO Pinned ClickHouse generation=gen-20261213T083550Z-8410b0 table_prefix='pub_g_20261213T083550_8410b0_'
2026-12-13 08:40:28,782 INFO Found credentials in environment variables.
2026-12-13 08:40:28,931 INFO Found endpoint for s3 via: environment_service.
2026-12-13 08:40:29,089 INFO Benchmarking date=2026-11-01 with 24 raw hourly file(s), runs=3

> Note: Total speedup reflects combined engine (Python gzip vs ClickHouse C++ columnar), network I/O (S3 vs local), storage format, and preaggregation — with verified semantic equivalence.

| Query | Equivalence | Raw Cold (ms) | Raw Warm (ms) | CH Cold (ms) | CH Warm (ms) | Warm Speedup | Target >=10x |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| Q1_top20_pages | PASS | 163907.7 | 165925.2 | 29.67 | 13.34 | 12438.8x | PASS |
| Q2_daily_traffic_summary | PASS | 176967.5 | 176652.1 | 11.01 | 5.38 | 32805.1x | PASS |
| Q3_long_tail_buckets | PASS | 148503.7 | 154502.8 | 49.16 | 40.65 | 3800.9x | PASS |

### Same-Engine ClickHouse Benchmark (Detail vs Preaggregated)

| Target Date | Detail Med (ms) | Preagg Med (ms) | Speedup | Detail Read Rows/Bytes | Preagg Read Rows/Bytes | Preagg Storage Overhead |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-11-01 | 44.326 | 5.051 | 8.775x | 5882068 / 158815836 B | 2 / 70 B | 22800 B / 4845497031 B (0.0000x) |
