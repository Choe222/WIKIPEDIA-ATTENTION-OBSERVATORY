# Project 5 evidence and limitations

The assignment on pp. 1–2, 4, 11–12 and 15 defines the scope. PASS applies to the measured case. PARTIAL indicates a missing demonstration or remaining qualification. The two rubrics below are separate.

## Common requirements and submission items

| Requirement | Verdict | Evidence and boundary |
|---|---|---|
| Three-person team and 12-week course milestones | PARTIAL | The [first two slides](../reports/main.pdf) list Group 1 and proposed roles. The repository documents technical results but does not establish weekly participation. |
| Distributed end-to-end deployment, configuration and architecture rationale | PASS | [Architecture](architecture.md), [deployment](architecture/Deployment_Architecture.pdf), [manifests](../infra/k8s/), [four hosts](cloud-final/spark_event_logs_analysis.md). Local Docker is supplementary. |
| Reproducible ingestion, raw preservation and quality report | PASS | [Dataset](dataset-and-data-quality.md), [888 inputs](cloud-final/ingest_manifest_888h.json). Selected input 50.60 GB expanded. The recommended 1–3 years exceeds the 37 observed days. |
| Distributed storage and processing | PASS | [Silver](cloud-final/silver_data_quality_manifest.json), [Gold](cloud-final/gold_publication_manifest.json). Object storage and partitioned Iceberg, 720 reporting hours. |
| Git repository and reproducible setup | PARTIAL | [Setup](setup-and-operations.md) and [local guide](acceptance/reproduce/README.md) exist. An isolated export of files eligible for Git passed `make test-local` with 118 host tests, 18 Spark/Iceberg tests and 6 live ClickHouse tests. No tests were skipped. The checks used existing local Docker images. A clean clone of the published revision remains to be tested. |
| Dashboard and end-to-end demonstration | PASS | [Original pipeline](acceptance/README.md), [cloud captures](cloud-final/ui/) and [live browser refresh](acceptance/refresh.csv). Verified batch EN/VI, historical example and replay across two saved publications in ClickHouse and Streamlit. The browser check reused stored snapshots. |
| Logs, scalability, failure and interpretation | PASS | [Experiments](experiments-and-benchmarks.md) include volume, workers, layout and fault injection. Broker loss was a measured failure. |
| Technical report | PASS | [Technical report](../reports/technical-report.pdf). |
| 15–20 minute presentation | PARTIAL | [Slides](../reports/main.pdf) planned for 17 minutes. Rehearsal and delivery pending. |

## Project 5 acceptance

| Required result | Verdict | Evidence and scope |
|---|---|---|
| Automated hourly ingestion and selected-project normalization | PASS | [Ingestion](../ingestion/ingest_pageviews.py) and [quality checks](dataset-and-data-quality.md). EN/VI desktop and mobile. |
| Batch plus historical stream replay | PASS | [Full-hour parity](cloud-final/distributed_batch_stream_parity.json). Agreement covers one unsampled hour. |
| Hourly and daily aggregates, indicators and interactive serving | PASS | [Publication](cloud-final/clickhouse_batch_load.txt), [dashboard](../serving/dashboard.py). Burst scoring is batch only. |
| Top pages, daily and weekly patterns, long tail and language comparison | PASS | [EN](cloud-final/query_suite_en.json) and [VI](cloud-final/query_suite_vi.json) Q01–Q03, Q05–Q06. [Chart](charts/attention.pdf) covers one month. |
| Rapid growth, duration, three labels, metric specification and historical burst | PASS | [Metric](attention-metric-specification.md), Q04 and [cases](cloud-final/a06_historical_bursts.json). Labels describe observed traffic. |
| Detailed versus preaggregated queries | PASS | [E01](cloud-final/e01_raw_vs_preagg.json), same-engine and raw comparisons on one day. |
| Two layouts and worker scaling | PASS | [E02](cloud-final/storage_layout.json) and [E03](cloud-final/batch_scaleout_fixed_shuffle.csv). Three runs per setting. |
| Replay benchmark and overload | PASS | [E04](cloud-final/e04_distributed_lag.jsonl), [progress](cloud-final/e04_progress.csv). Backlog grew during production. Sustainable capacity unresolved. |
| Worker termination, windows, duplicate and checkpoint checks | PASS | [E05](cloud-final/e05_worker_verify.md), [progress](cloud-final/e05_progress.csv). One sampled UTC hour (`10,000` keys / `21,694` views, `0` duplicates). The first logged checkpoint covering all 10,001 source records was batch 1 after 129 s (worker) and 135 s (driver), at one-second resolution. Observation ended at 131 s and 137 s respectively. Reconciles producer manifests (`10,001` records), per-batch `endOffset` sums, logged `offsets`/`commits` renames and checkpoint IDs (`--skip-checkpoint-parity` set on CLI). |

Common weights in percent are architecture 15, ingestion 10, storage 15, processing 20, scale 15, faults 10, dashboard 5 and reporting 10. Project 5 weights are architecture 15, ingestion/storage 15, batch/stream 20, attention 15, serving 10, scale/faults 15, dashboard 5 and reporting 5. Stretch goals and ML are optional.
