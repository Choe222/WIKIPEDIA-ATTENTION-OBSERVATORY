# Wikipedia Attention Observatory

Project 5 · Big Data Storage and Processing 2026

How does attention change across English and Vietnamese Wikipedia, and how quickly can a distributed system detect and serve those changes?

The pipeline preserves Wikimedia hourly archives in object storage. Spark builds Iceberg tables from historical data and processes Kafka replay. ClickHouse serves the published aggregates to a Streamlit dashboard.

**Start here** · [Technical report](reports/technical-report.pdf) · [Slides](reports/main.pdf)

## System architecture

[![Hourly Wikimedia archives feed Spark batch processing and Kafka replay. Each path publishes separate Iceberg and ClickHouse tables for Streamlit.](docs/architecture/Logical_Architecture.png)](docs/architecture/Logical_Architecture.pdf)

<details>
<summary>View the four-node Kubernetes deployment</summary>

[![Four k3s hosts each run a Spark worker. The controller also hosts the Spark master and client driver. All four hosts share object storage.](docs/architecture/Deployment_Architecture.png)](docs/architecture/Deployment_Architecture.pdf)

</details>

[Architecture decisions and recovery boundaries](docs/architecture.md)

## Quick start

From a fresh checkout, run the host checks on Linux with Python 3.10+ and Git. These tests use fixtures. They require neither a cloud account nor a dataset download.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r ingestion/requirements.txt pytest
.venv/bin/python -m pytest -q tests --ignore=tests/test_silver_and_gold_spark.py --ignore=tests/test_clickhouse_live_integration.py
```

- **Test the data engines.** With Docker running, use `make test-local` for the Spark, Iceberg and ClickHouse integration suites.
- **Reproduce one day.** Follow the [local replay guide](docs/acceptance/reproduce/README.md) for the 24 hourly files, Kafka, Spark and dashboard. Compare the output with the [recorded local trial](docs/acceptance/README.md). The sampled batch and stream should agree on 102,795 keys and 540,970 views.
- **Inspect the distributed run.** The [four-node setup](docs/setup-and-operations.md) processed 888 input hours and published 720 hours for November 2026. Open the [batch](docs/cloud-final/ui/batch_en.pdf), [replay](docs/cloud-final/ui/stream_en.pdf) and [historical burst](docs/cloud-final/ui/archive_bursts.pdf) captures without deploying a cluster.

## Check the five experiments

| Experiment | Observed result | Evidence |
|---|---|---|
| E01 · Query optimization | Matching results. ClickHouse detail and preaggregation took 44.326 and 5.051 ms respectively. | [Benchmark](docs/cloud-final/e01_raw_vs_preagg.md) |
| E02 · Storage layout | Partitioning by language reduced planned bytes by 98.8% for VI, but latency rose from 5.24 to 5.86 s. | [Layout comparison](docs/cloud-final/storage_layout.json) |
| E03 · Batch scaling | Median runtime fell from 131 to 111 to 105 s with 1, 2 and 4 workers. | [Nine runs](docs/cloud-final/batch_scaleout_fixed_shuffle.csv) |
| E04 · Streaming | At 3,000 events/s the estimated backlog remained at 60,060 after 455 s of draining. | [Rates](docs/cloud-final/e04_stages_meta.jsonl) · [Lag](docs/cloud-final/e04_distributed_lag.jsonl) |
| E05 · Recovery | First checkpoint covering the full sampled input after worker loss (129 s) and driver restart (135 s). Both trials reconciled 10,000 keys without duplicates. The ephemeral broker trial ended with zero rows. | [Progress](docs/cloud-final/e05_progress.csv) · [Verification](docs/experiments-and-benchmarks.md) |

## Project evidence

[Configuration](.env.example)

Published measurements retain the cluster specifications used for each experiment. The archive uses aliases for run and publication IDs. Wall-clock dates are omitted. Replay timing is in seconds from the first observation or stage origin, and fault timing starts at injection. Wikimedia event dates are preserved. The archived summaries are for analysis only. Generate fresh manifests for deployment.

| Question | Documentation | Supporting files |
|---|---|---|
| How are data and computation distributed? | [Architecture](docs/architecture.md) | [Logical flow](docs/architecture/Logical_Architecture.pdf) · [Deployment](docs/architecture/Deployment_Architecture.pdf) |
| Which hours and rows were processed? | [Dataset and quality](docs/dataset-and-data-quality.md) | [Ingestion](docs/cloud-final/ingest_manifest_888h.json) · [Silver](docs/cloud-final/silver_data_quality_manifest.json) · [Gold](docs/cloud-final/gold_publication_manifest.json) |
| What counts as a burst? | [Metric, historical examples and language comparison](docs/attention-metric-specification.md) | [Historical cases](docs/cloud-final/a06_historical_bursts.json) |
| How does the system scale and recover? | [Experiments and interpretation](docs/experiments-and-benchmarks.md) | [Measurements and logs](docs/cloud-final/) · [Charts](docs/charts/) |

## Review and rebuild

Use the [requirements audit](docs/requirements-audit.md) to locate supporting evidence. From the repo root, run `python scripts/plot_attention.py` with Matplotlib installed to rebuild the [edition comparison](docs/charts/attention.pdf).

For a recorded walkthrough open [EN](docs/acceptance/batch.pdf) and [VI](docs/acceptance/batch-vi.pdf), then compare [early](docs/acceptance/stream1.pdf) and [later replay](docs/acceptance/stream2.pdf). Check coverage against the [local publication](docs/acceptance/batch-publication.json). Use the [historical cases](docs/attention-metric-specification.md) for the separate full-month Gold results. These captures do not require a live cluster. The [browser verification](docs/acceptance/refresh.csv) records both states observed after publishing retained snapshots to a fresh ClickHouse instance.
