# k3s Architecture — Wikipedia Attention Observatory

> **Covers:** `G01–G04`, `AR01–AR03`, `P04`, `F03` | Verified on **4-node Kubernetes (`k3s v1.37.3+k3s1`)** on Akamai Cloud / Linode (`sg-sin-2`, `RUN_ID=k3s-linode-20261213T021810Z`, `24 vCPU / 64 GiB RAM`), S3-portable via [processing/common/s3a.py](../processing/common/s3a.py) (prior AWS `k3s-m7i` `8 vCPU` baseline archived).

---

## 1. End-to-End Architecture & Control/Data/Failure Boundaries

[Logical data flow (PDF)](architecture/Logical_Architecture.pdf)

### Runtime Roles & Failure Boundaries

- **Spark Execution Model:** k3s schedules worker pods (`requiredDuringSchedulingIgnoredDuringExecution` host anti-affinity); the Standalone Spark Master allocates executors inside workers, while the driver runs in Docker client mode on the server host (**not** Spark-on-K8s native mode).
- **Stage Isolation:** Batch and streaming replay run in isolated staged phases under the cluster `24 vCPU / 64 GiB RAM` budget (`4` cores / `11g` per Spark worker pod) and write to separate Iceberg prefixes (`gold/` vs `streaming/`) and ClickHouse tables (`gold_*` vs `stream_*`) to prevent double counting.

1. **Raw Ingestion Failure:** [ingest_pageviews.py](../ingestion/ingest_pageviews.py) writes selected-domain recompressed objects by UTC hour key (`year=/month=/day=/hour=`), preserves immutable `raw/originals/` (`888/888` hours), records SHA-256 + byte size into `ingest_manifest.json`, and distinguishes HTTP `404` missing hours from transient HTTP retries (`MAX_RETRIES`, exponential backoff).
2. **Batch Processing Failure (`Silver` / `Gold`):** [silver_pageviews.py](../processing/spark/jobs/silver_pageviews.py) retries Iceberg concurrency conflicts and uses bounded chunk windows (`8d` Silver, `5d` Gold) committed via Apache Iceberg v2 snapshots (`HadoopCatalog` on S3A over AWS S3 or Linode Object Storage). Failed chunks re-run without corrupting committed partitions.
3. **Distributed Worker / Driver Crash (`Streaming`):** `Kafka` offsets and RocksDB/state store checkpoints persist on durable S3-compatible object storage. When Kubernetes deletes a worker pod (`E05` fault injection, **`131s`**) or restarts the driver (**`137s`**), `spark-submit` resumes from S3 checkpoint and merges idempotently into Iceberg streaming tables (`10,000 == 10,000` keys, `21,694` views, `0` duplicates verified). Conversely, deleting the ephemeral `RF=1 emptyDir` Kafka broker pod restarted the pod in `42s` with `0` committed rows (`verify_rc=1`), proving stateful PVCs + `RF >= 3` are required for broker HA.
4. **Serving Publication & Rollback (`ClickHouse`):** [load_clickhouse.py](../serving/load_clickhouse.py) enforces strict manifest validation (`--require-manifest`), builds an isolated generation prefix (`pub_g_<ts>_<hash>_*` / `stream_pub_sg_*`), swaps partitions atomically via staging tables, validates manifest cutoff & snapshot lineage, and updates `publication_log` + S3 `active_pins.json`. [migrations.py](../serving/migrations.py) supports `--rollback-backup-tag`.
5. **Double-Counting Prevention (`Batch` vs `Stream`):** [init.sql](../serving/clickhouse/init.sql) isolates `gold_*` / `publication_log` (`source_mode='Historical batch'`) from `stream_*` / `stream_publication_log` (`source_mode='Streaming replay'`), keyed by `cutoff_hour` boundaries.

---

## 2. S3 Lakehouse Layout, Data Model & Why (`AR02`, `P04`)

```text
s3://<BUCKET>/
├── raw/originals/    # New ingestion only, conditional put of source gzip
├── raw/pageviews/year=YYYY/month=MM/day=DD/hour=HH/pageviews-YYYYMMDD-HH0000.gz
├── iceberg-warehouse-k3s-v2/
│   ├── silver/pageviews_hourly/      # Partition: days(event_hour), language
│   ├── gold/pageviews_daily/         # Partition: month(event_date), language
│   ├── gold/hourly_traffic_summary/  # Preaggregated (event_hour, language)
│   ├── gold/pageviews_hourly_top/    # Top-50 per hour/language
│   ├── gold/attention_bursts/        # Causal bursts (z_score >= 3.0, ratio >= 2.0)
│   └── manifests/                    # Gold v2 manifest & active serving pins
└── iceberg-warehouse-k3s-v2-stream/  # Isolated replay sink tables & checkpoints
```

- **Why Object Storage + Iceberg (`days, language`):** Decouples durable lakehouse state from ephemeral compute nodes (`0` remaining Linodes after teardown stops hourly compute charges cleanly while retaining the lakehouse), while `language` sub-partitioning reduces planned bytes for selective `vi` queries by **`98.8%`** (`E02`: `14.14 MiB` vs `1,185.04 MiB`).
- **Why Separate `gold_*` and `stream_*` + `daily_traffic_summary`:** Isolates historical batch (`gen-20261213T083550Z-8410b0`) from provisional streaming generations (`sgen-20261213T084024Z-aeb598`) and serves summary dashboards in `5.05–11.17 ms` at `0.0005%` (`5e-06`) storage overhead (`E01`).

| Layer / Table | Storage & Format | Partition Strategy / Ordering | Exact Grain | Verified Scale (`k3s-linode-20261213T021810Z`) |
| :--- | :--- | :--- | :--- | :--- |
| **Bronze (`raw/pageviews/`)** | S3-compatible `.gz` space-delimited dumps | `year=/month=/day=/hour=` | Selected-domain raw line | `888` files, **`13.189 GiB`** compressed (`14,161,193,395 B`); **`888/888` `originals/` (`41.32 GB`)** |
| **Silver (`lakehouse.silver.pageviews_hourly`)** | Iceberg v2 Parquet + ZSTD | `days(event_hour)`, `language` (verified in E02: `98.8%` `vi` scan savings) | `(event_hour, language, platform, page_title)` | `888` UTC hours (`2026-10-25T00..2026-11-30T23`), **`1,682,280,071` rows (`corrupt_rows=0`)** |
| **Gold (`gold.pageviews_daily`)** | Iceberg v2 + ClickHouse `MergeTree` | Iceberg: `month(event_date), language`; CH: `PARTITION BY event_date ORDER BY (language, event_date, daily_rank, page_title)` | `(event_date, language, page_title)` | **`198,983,882`** rows (`30` days, `5.516B` views), `4.845 GB` in ClickHouse |
| **Gold (`gold.daily_traffic_summary`)** | ClickHouse `MergeTree` | `PARTITION BY event_date ORDER BY (event_date, language)` | `(event_date, language)` | **`60`** rows, `22,800 B` (`0.0005%` storage overhead) |
| **Gold (`gold.hourly_traffic_summary`)** | Iceberg v2 + ClickHouse `MergeTree` | `PARTITION BY event_date ORDER BY (event_date, language, event_hour)` | `(event_hour, language)` | **`1,440`** rows (`30d × 24h × 2 langs`, `5.516B` views) |
| **Gold (`gold.pageviews_hourly_top`)** | Iceberg v2 + ClickHouse `MergeTree` | `ORDER BY (language, event_date, event_hour, hourly_rank, page_title)` | Top-50 `(event_hour, language, page_title)` | **`72,000`** rows |
| **Gold (`gold.attention_bursts`)** | Iceberg v2 + ClickHouse `MergeTree` | `ORDER BY (language, attention_type, event_date, event_hour, page_title)` | `(event_hour, language, page_title)` burst rows | **`532,219`** burst-hour rows |
| **Streaming (`stream_*`)** | Iceberg v2 `streaming.*` + ClickHouse `MergeTree` | Event-time windowed (`60 min` / micro-batch `10s`) | `(event_hour, language, platform, page_title)` | **`1,797,378`** unsampled parity keys (`8,330,501` views, `0` diffs); **`10,000`** `E05` keys (`0` dupes) |

### Capacity Estimate (Measured on 37-Day Distributed Lakehouse)
- **Raw ingestion & Object Storage footprint:** `~15.95 MB/hr` selected compressed average (`50.600 GB` selected uncompressed lines across `888` hours); total Linode Object Storage bucket usage across originals + Bronze + Silver/Gold/Streaming Iceberg v2 = **`76.5536 GB` (`4,924` objects, `$5.00/mo` base)**.
- **ClickHouse serving storage (`30` days):** `4,845,497,031 B` (`4.85 GB`) compressed for `198,983,882` daily rows + `22,800 B` for preaggregated summary (`storage_overhead_ratio = 5e-06`).

---

## 3. Architecture Decision Records (ADRs) & Technology Justification (`G04`, `AR02`)

| Component | Chosen Stack | Rationale & Trade-Offs |
| :--- | :--- | :--- |
| **Object Storage** | **S3-Compatible Object Storage (`processing/common/s3a.py`)** | Decouples durable storage from ephemeral compute on either AWS S3 or Linode Object Storage (`sg-sin-1`), supporting parallel multi-node S3A reads without HDFS NameNode overhead. |
| **Lakehouse Format** | **Apache Iceberg `1.7.1` (Parquet + ZSTD)** | Provides ACID snapshot isolation, partition pruning (`day + language` saved `98.8%` bytes on `vi` queries), schema evolution, and `MERGE INTO` idempotent stream/batch upserts. |
| **Compute Topology** | **4-node k3s (`v1.37.3+k3s1`) + Spark Standalone** | Required anti-affinity places worker pods (`4` cores / `11g` each) on distinct hosts. Spark supports both batch and replay contracts with a shared engine. Driver runs on control-plane; executor processes run inside worker pods. |
| **Message Bus** | **Apache Kafka `3.8.0` (KRaft, 12 partitions)** | Decouples paced historical replay ([replay_producer.py](../streaming/replay_producer.py)) from Spark Structured Streaming backpressure, allowing controlled sustained-rate sweeps (`250/800/3000` events/s) and pod-kill tests without ZooKeeper. |
| **OLAP Serving** | **ClickHouse `24.8-alpine` (`MergeTree`)** | Columnar vectorized C++ engine achieves **`13.34 ms`** `Q1` (`12,438.8×` speedup vs raw gzip S3) and **`5.05 ms`** same-engine summary queries (`8.775×`), with atomic partition swaps for isolated generation publishing. |
| **Visualization** | **Streamlit (`serving/dashboard.py`)** | Directly executes parameterized ClickHouse SQL with explicit error classification (`auth_error`, `schema_error`, `connection_error`) and supports `Historical batch`, `Streaming replay`, and `Historical burst examples`. |

---

## 4. Multi-Node Distributed Execution Proof (`AR03`)

Verified from [k8s_nodes_topology.txt](cloud-final/k8s_nodes_topology.txt) and [spark_event_logs_analysis.md](cloud-final/spark_event_logs_analysis.md):

- **Cluster Nodes (4 distinct Akamai/Linode `g6-standard-6` hosts in `sg-sin-2`, `6 vCPU / 16 GiB RAM` each = `24 vCPU / 64 GiB RAM`, Kubernetes `v1.37.3+k3s1`):**
  - `vpc-node-ctrl` (`control-plane,master` + Worker-0)
  - `vpc-node-w1` (Worker-1)
  - `vpc-node-w2` (Worker-2)
  - `vpc-node-w3` (Worker-3)
- **Spark Event Logs Audited:** `41` applications across Silver, Gold, E02, E03, E06, O02/O06, parity, E04, and E05; **all `4` distinct executor hosts** (VPC private IPs sanitized to `vpc-node-*`) executed real distributed tasks (`max_distinct_hosts_per_app = 4`).

## 5. Deployment and failure scope

[Deployment and failure boundaries (PDF)](architecture/Deployment_Architecture.pdf)

The completed Linode run used one k3s server and three agents, with four Spark worker pods across four VPC hosts.
The single Kafka broker used ephemeral storage. The broker failure trial produced zero committed rows, while worker and driver restarts recovered the tested data. See [failure results](experiments-and-benchmarks.md). Serialize writes to each Iceberg partition when using the Hadoop catalog on object storage.

## 6. Data contracts

| Boundary | Contract | Important limit |
|---|---|---|
| Ingest → raw | UTC source hour, selected domains, selected-line checksum | Separate original SHA-256 for new dumps and recompressed selected rows |
| Silver | `(event_hour, language, platform, page_title)`; summed views | Missing source hour is not zero traffic |
| Stream event sink | Versioned source-line identity; replay dedup and upsert | Zero duplicates verified only in 10,000-key E05 trial; Kafka delivery is at-least-once |
| Stream aggregate | Same hourly grain as Silver; recompute/update affected keys | Event and aggregate table commits are not a cross-table ACID transaction |
| Checkpoint → restart | Durable offsets and query progress per session | Requires retained Kafka offsets and compatible state/schema |
| Gold → serving | Generation tables and activation pointer | `gen-20261213T083550Z-8410b0` enforces `--require-manifest` and pins all 4 snapshots |
| Dashboard | Historical, replay & burst archive modes | Separate `gold_*` and `stream_*` tables; no additive union |

**Why these components?** Spark reuses SQL/window/aggregation logic across large
historical data and micro-batches. Kafka provides ordered per-partition replay and
observable offsets for controlled rate/failure experiments. S3-compatible object storage
retains data beyond compute lifetime (`0` remaining Linodes post-teardown); Iceberg adds
snapshot/table metadata and keyed updates over Parquet. ClickHouse serves interactive
aggregates in single-digit ms without starting Spark jobs. Streamlit exposes these
queries with publication freshness and error isolation. k3s supplies pod placement and
lifecycle, while Spark Standalone supplies worker allocation.

For the Q&A, distinguish worker-node count, worker pod count, executor count and
executor cores. In E03 on Linode, shuffle partitions stayed fixed (`p=32`) while scaling
`1 -> 2 -> 4` workers (`4 -> 8 -> 16` vCPU). In E05, worker and driver failures recover
to `10,000 == 10,000` keys via S3 checkpoints, whereas `RF=1 emptyDir` broker deletion
restarts the pod (`42s`) with empty committed data — establishing persistent PVC +
`RF >= 3` as a production HA prerequisite.
