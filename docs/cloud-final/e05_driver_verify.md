
### Streaming Failure Recovery Verification (`k3s-linode-20261213T021810Z-e05-driver`)

| Metric | Value |
| :--- | :--- |
| Target Table | `lakehouse.streaming.e05_driver_pageviews` |
| Total Rows | 10000 |
| Distinct Keys `(event_hour, language, platform, page_title)` | 10000 |
| Duplicate Keys | 0 |
| Total Views | 21694 |
| Distinct UTC Hours | 1 |
| Batch ID Range | 1..1 (1 distinct) |
| Checkpoint Offsets (`k3s-linode-20261213T021810Z-e05-driver`) | [0, 1, 2] |
| Checkpoint Commits (`k3s-linode-20261213T021810Z-e05-driver`) | [0, 1, 2] |
| Events Table | `lakehouse.streaming.e05_driver_events` |
| Events Distinct Keys | 10000 |
| Events Total Views | 21694 |
| Events Mismatched Keys | 0 |
| Measured Recovery Seconds | 137.00s |
2026-12-13 08:21:31,859 INFO Verification PASSED (all ground-truth & checkpoint invariants satisfied)
