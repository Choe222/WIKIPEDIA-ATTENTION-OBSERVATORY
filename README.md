# Wikipedia Attention Observatory

Project 5 · Big Data Storage and Processing · Group 1

Which English (`en`, `en.m`) and Vietnamese (`vi`, `vi.m`) Wikipedia pages suddenly attract more readers than usual? Spark builds hourly Silver and daily/burst Gold tables from Wikimedia archives using Iceberg (`HadoopCatalog` on S3-compatible Object Storage or local storage), while Kafka replay tests streaming ingestion and atomic ClickHouse publication into Streamlit. **Burst detection (`M0`) runs in batch.**

[Slides](reports/slide.pdf) · [Technical report](reports/report.pdf) · [Verified trial summary](docs/verification.csv) · [Setup & operations](docs/setup-and-operations.md)

## System architec2ture

[![Hourly Wikimedia archives feed Spark batch processing and Kafka replay. Each path publishes separate Iceberg and ClickHouse tables for Streamlit.](docs/architecture/Logical_Architecture.png)](reports/report.pdf#page=16)

<details>
<summary>View the four-node Kubernetes deployment</summary>

[![Four k3s hosts each run a Spark worker. The controller also hosts the Spark master and client driver. All four hosts share object storage.](docs/architecture/Deployment_Architecture.png)](reports/report.pdf#page=17)

</details>

See [Technical report — Logical & Physical Architecture](reports/report.pdf#page=16) and [Setup & recovery boundaries](docs/setup-and-operations.md#recovery).

Deployment targets:
- **Local Docker / host environment:** Run offline unit tests (`make test-host`), full Docker integration suites (`make test-local`), or reproduce a 24-hour local run via [the local reproduction guide](docs/acceptance/reproduce/README.md).
- **4-node Linode k3s + Object Storage:** See [Setup and operations](docs/setup-and-operations.md) and [cluster manifests](infra/k8s/).

## Run locally

From the repository root on Linux with Python 3.10+ and Make, prepare the host virtual environment and run offline unit/contract tests (no cloud account, dataset download, or Docker required):

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r ingestion/requirements.txt pytest
make test-host
```

To run Docker integration tests (`test_silver_and_gold_spark.py` and `test_clickhouse_live_integration.py`) with a running Docker daemon:

```bash
make test-local-build
make test-local
```

| Goal | Where to start |
|---|---|
| Offline unit & contract tests | Run `make test-host` |
| Docker Spark + ClickHouse integration tests | Start Docker and run `make test-local` |
| Reproduce a 24h run locally | Follow [the local reproduction guide](docs/acceptance/reproduce/README.md) and compare with [sample parity](docs/acceptance/parity.json) |
| Deploy & operate on Linode k3s | Read [Setup and operations](docs/setup-and-operations.md) and configure [`.env.example`](.env.example) as `.env` |
| Inspect verified trial records | See [verified trial CSV](docs/verification.csv) and [reference k3s artifacts](docs/cloud-final/) |

## Key verification findings

The deployed four-node k3s cluster processed 888 hourly archives (`168h` causal history + `720h` November traffic) and was re-verified independently across correctness (`0A`, `P08`, `atomic_only`), scaling, storage layout, streaming rate limits, fault injection, and `EN/VI` sensitivity (details in [the technical report](reports/report.pdf) and [defense slides](reports/slide.pdf)):

| Question | Verified Observation |
|---|---|
| **Q1. Correctness & Parity** | Independent `0A` matched `4/4` UTC hours; `M0` matched `3,461/3,461` Gold rows. Consecutive `2h` `P08` passed data parity and A/B snapshots (`3/3`), failed strict checkpoint parity (`141/20` vs `140/19`) on initial runs, and passed `3/3` in producer-free Spark checkpoint resume; ClickHouse atomic fault retest passed. |
| **Q2. Batch Scale-out** | Doubling workers (`2w → 4w`) sped up Silver `192h` by `1.85×` (`994.6s → 537.5s`) and Gold `5d` by `1.76×` (`1808.2s → 1024.8s`), whereas `8h` (`1.05×`) was bounded by startup/commit overhead on 8 non-splittable `.gz` files. `1w` hit heap OOM on `192h` and Gold `5d`. |
| **Q3. Partitioning & Preaggregation** | Partitioning by `day_lang` sped up selective Vietnamese queries up to `2.63×`, with neutral/slower results on broad English scans. In ClickHouse serving (`198.98M` rows), `en q03 c=4` failed baseline OOM (`Code 241`, `1/8` uncached), while an isolated preaggregated `page_totals` experiment (`17.49M` rows) reached `8/8` (`100%` success, `0` errors). |
| **Q4. Streaming Sustainability** | `E04_CONT` (`9/9` valid runs) held stable backlog (`<=1%` slope) at `550 ev/s` and saturated linearly at `800 ev/s` (`+108.5..+129.0 ev/s` against `~670–690 ev/s` consumer throughput). Reaching `drain=0` after producer stop does not imply live sustainability. |
| **Q5. Fault Recovery (`E05`)** | Control (`3/3`), `driver` restart (`3/3`), and `broker_pvc` (`3/3` on same-node `local-path` PVC, not proving node-loss HA) recovered cleanly; all `3/3` active `worker` kills failed due to `localCheckpoint(eager=True)` block loss (`LocalCheckpointRDD.compute`) without driver auto-restart (future work). |
| **Q6. EN/VI Scale & M0** | November traffic spans `159.83×` views and `11.34×` distinct pages (`EN` vs `VI`), with `92.8%` of `VI` page-hours at `(0,5]`. `M1 (100,50)` raised `VI` synthetic spike recall `(5,20] 8× 6h` from `15.2%` to `62.0%` (`+0.48%` total alerts vs `+98.3%` for `Global-50`). Production `M0` remains unchanged pending labeled false-positive data. |

## Code map

- [ingestion/](ingestion/) — Wikimedia archive downloader and S3-compatible uploader
- [processing/spark/jobs/](processing/spark/jobs/) — Spark Silver, Gold (`M0`), Structured Streaming, Iceberg maintenance, layout/compute benchmarks, and parity/recovery verifiers
- [streaming/replay_producer.py](streaming/replay_producer.py) — Paced Kafka replay producer with hourly completion markers
- [serving/](serving/) — Atomic ClickHouse batch/stream publishers, SQL benchmarks, burst sensitivity analyzer, and Streamlit UI (`serving/dashboard.py`)
- [infra/k8s/](infra/k8s/) — Linode k3s manifests for Spark, Kafka, ClickHouse, and Streamlit
- [scripts/](scripts/) — Linode cluster lifecycle CLI, hourly orchestrator, local/cloud runners, and independent `0A`/`8A`/`M0` verification scripts
- [tests/](tests/) — Offline host contract/unit suite (`make test-host`) and Docker integration suites (`make test-local`)
