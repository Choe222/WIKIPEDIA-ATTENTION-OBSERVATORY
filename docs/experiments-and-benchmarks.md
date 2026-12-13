# System Experiments & Benchmark Analysis

> **Covers:** `E01–E06`, `O01–O02`, `O06`, `Q01–Q04`, `P08`, `F08`, `F13`, `F14`

---

All cloud experiments and Phase C–F gates below were executed on **Run ID `k3s-linode-final`** ([run evidence](cloud-final/)).

## 1. Benchmark Protocol (`§7.1`)

- **Cluster:** 4 Linode VPC nodes (`g6-standard-6`, `6 vCPU / 16 GiB RAM` each = **`24 vCPU / 64 GiB RAM`** aggregate) running **`k3s v1.37.3+k3s1`** (`sg-sin-2`) + Linode Object Storage (`sg-sin-1`, `https://sg-sin-1.linodeobjects.com`).
- **Software Versions:** Spark `3.5.3`, Iceberg `1.7.1`, Kafka `3.8.0`, ClickHouse `24.8-alpine`.
- **Discipline:** Multi-run median & stdev (`runs=3`, ClickHouse `warm_runs=3` after `cold_ms`, same-engine `iterations=5`), controlled fixed-shuffle scaling (`p=32`), `--require-manifest` pinned ClickHouse serving, and reproducible chart generation via [plot_documentation.py](../scripts/plot_documentation.py).

---

## 2. E01 — Raw vs Preaggregated OLAP Serving (`F13`, `Q02`)

**Script:** [benchmark_raw_vs_preagg.py](../serving/benchmark_raw_vs_preagg.py) on `2026-11-01` (`24` raw S3 `.gz` files vs pinned ClickHouse generation `gen-8410b0`, `pub_g_8410b0_`, `198,983,882` daily rows, [e01_raw_vs_preagg.md](cloud-final/e01_raw_vs_preagg.md)):

| Query | Equivalence | Raw Cold (ms) | Raw Warm (ms) | CH Cold (ms) | CH Warm (ms) | Warm Speedup |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `Q1_top20_pages` | **PASS** | `163,907.7` | `165,925.2` | `29.67` | **`13.34`** | **`12,438.8x`** |
| `Q2_daily_traffic_summary` | **PASS** | `176,967.5` | `176,652.1` | `11.01` | **`5.38`** | **`32,805.1x`** |
| `Q3_long_tail_buckets` | **PASS** | `148,503.7` | `154,502.8` | `49.16` | **`40.65`** | **`3,800.9x`** |

- **Same-Engine ClickHouse Comparison (`gold_pageviews_daily` vs `daily_traffic_summary`, `iterations=5`):**
  - **Semantic match:** `rows_match = true` (`100%` exact parity on `en` & `vi`, including `quote=""`/`escape=""` CSV titles).
  - **Latency:** `44.326 ms` (detail, reading `5,882,068` rows / `158,815,836 B`) vs **`5.051 ms`** (preaggregated, reading `2` rows / `70 B`) -> **`8.775x` same-engine speedup**.
  - **Storage Overhead:** Preaggregated table takes `22,800 B` (`60` rows) vs `4,845,497,031 B` (`198,983,882` rows) = **`0.0005%` overhead** (`storage_overhead_ratio = 5e-06`).

![E01 Raw vs Preaggregated](./charts/e01_raw_vs_preagg.png)

---

## 3. E02 — Iceberg Storage Layout Trade-Off (`day_lang` vs `day_only`)

**Script:** [benchmark_storage_layout.py](../processing/spark/jobs/benchmark_storage_layout.py) on `2026-11-01..2026-11-03` (`runs=3`, [storage_layout.json](cloud-final/storage_layout.json)):

| Layout | Partition Strategy | File Count | Total Size | `vi` Pruned Read | Pruned Savings | `Q1(vi)` Median | `Q2(full)` Median | Write Time |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `day_lang` | `days(event_hour), language` | `13` | `1,181.66 MiB` | **`14.14 MiB`** (`3` files) | **`98.8%`** | `5,862.0 ms` | **`2,602.4 ms`** | **`237 s`** |
| `day_only` | `days(event_hour)` | `11` | `1,185.04 MiB` | `1,185.04 MiB` (`11` files) | `0.0%` | **`5,242.7 ms`** | `3,082.1 ms` | `239 s` |

- **Analysis:** Partitioning by language reduced planned VI reads by 98.8% (14.14 versus 1,185.04 MiB). Median VI latency rose from 5,242.7 to 5,862.0 ms. Full-scan latency fell from 3,082.1 to 2,602.4 ms. File opening, planning and parallelism may affect timings. This three-day trial did not measure transfer charges or establish a preferred layout at annual scale.

![E02 Storage Layout](./charts/e02_storage_layout.png)

---

## 4. E03 — Fixed-Shuffle Multi-Node Scale-Out (`1 -> 2 -> 4` Workers) & E06 Volume Scaling

**Results:** [batch_scaleout_fixed_shuffle.csv](cloud-final/batch_scaleout_fixed_shuffle.csv) (`2026-11-01T00..07`, 8 hours Silver ETL, `13,360,426` written rows, fixed `shuffle_partitions=32`, `4` vCPU/worker, `3` repeats):

| Executors (`Workers`) | Total vCPUs | Shuffle Partitions | Run 1 / 2 / 3 (s) | Median Time `T(N)` | Speedup vs `T(1)=131s` | Parallel Efficiency |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `1` | `4` | `32` | `111 / 146 / 131` | `131 s` | `1.000x` | `1.000` |
| `2` | `8` | `32` | `116 / 111 / 111` | `111 s` | `1.180x` | `0.590` |
| `4` | `16` | `32` | `107 / 102 / 105` | **`105 s`** | **`1.248x`** | **`0.312`** |

- **Interpretation:** With 32 shuffle partitions and fixed input, scaling from 4 to 16 vCPUs yielded 1.248× speedup. Eight gzip inputs limit read parallelism. Startup, shuffle and Iceberg commit work could also contribute. These trials did not isolate their individual costs.
- **E06 Multi-Volume Scaling (`4` Workers, `16` executor vCPUs — [volume_scaling_with_bytes.csv](cloud-final/volume_scaling_with_bytes.csv)):**
  - `6h` (`2026-11-01T00..05`): **`82 s`** | `10,663,986` selected raw -> `10,325,697` written (`86,294,416 B` comp / `309,684,417 B` uncomp).
  - `1d` (`2026-11-01T00..23`): **`144 s`** | `44,943,859` selected raw -> `43,407,317` written (`363,511,206 B` comp / `1,304,410,985 B` uncomp).
  - `3d` (`2026-11-01T00..11-03T23`): **`266 s`** | `138,512,693` selected raw -> `133,827,583` written (`1,120,632,072 B` comp / `4,012,330,299 B` uncomp).
  - Across `6h -> 72h`, **`12.99×`** more selected raw rows (`12.96×` uncompressed bytes) ran in **`3.24×`** elapsed time (`82s -> 266s`), consistent with amortizing fixed overhead. There was one run per volume.

![E03 Batch Scale-Out](./charts/e03_batch_scaleout.png)
![E06 Volume Scaling](./charts/e06_volume_scaling.png)

---

## 5. O01 / O02 / O06 — Compute & Shuffle Optimization

**Results:** [compute_optimization.json](cloud-final/compute_optimization.json) (`2026-11-01..2026-11-03`, `runs=3`, all `6` configurations verified **`checksums_match = True`**, `300` rows):

| Config | AQE | Shuffle Partitions | Median (ms) | Stdev (ms) | SHA-256 Match |
| :--- | :---: | ---: | ---: | ---: | :---: |
| `aqe_off_p16` | False | `16` | `81,958.72` | `2,815.58` | True |
| `aqe_off_p64` | False | `64` | `86,345.71` | `4,829.54` | True |
| `aqe_off_p200` | False | `200` | `81,817.71` | `2,470.84` | True |
| **`aqe_on_p16`** | **True** | **`16`** | **`78,261.85`** | **`1,301.98`** | **True** |
| `aqe_on_p64` | True | `64` | `84,366.56` | `1,709.84` | True |
| `aqe_on_p200` | True | `200` | `87,389.08` | `3,413.14` | True |

- **Findings:** **`aqe_on_p16`** achieved the lowest median latency (**`78,261.85 ms`**) and lowest standard deviation (**`1,301.98 ms`** vs `4,829.54 ms` worst-case un-tuned). Reduced scheduling overhead is one possible explanation. At 200 partitions AQE increased median time.
- **O01 / O02 Maintenance & Event Logs:** `41` Spark applications were audited across all `4` hosts ([spark_event_logs_analysis.md](cloud-final/spark_event_logs_analysis.md)); [iceberg_maintenance.md](cloud-final/iceberg_maintenance.md) verified dry-run file compaction and `24`-snapshot retention plans across all 5 Iceberg tables.

![O02 O06 Compute Optimization](./charts/o02_o06_compute_optimization.png)

---

## 6. E04 — Streaming replay and backlog (`F14`)

**Files:** [e04_stages_meta.jsonl](cloud-final/e04_stages_meta.jsonl), [e04_distributed_lag.jsonl](cloud-final/e04_distributed_lag.jsonl), [e04_low_250.json](cloud-final/e04_low_250.json), [e04_mid_800.json](cloud-final/e04_mid_800.json), [e04_over_3000.json](cloud-final/e04_over_3000.json).

The [21 Spark warnings](cloud-final/e04_trigger.txt) confirm a **15 s trigger** in the measured E04 run. The runner uses 10 s for the separate parity test. The [batch extract](cloud-final/e04_progress.csv) records input rows, trigger duration, summed source end offsets and whether Spark logged a checkpoint commit rename for each batch. Both extracts come from the distributed stream_e04_sustained.log with run identifiers removed.

The observer took 161 samples. Its committed field counts cumulative Spark input rows. Subtracting that proxy from summed Kafka high watermarks estimates backlog. At the last sample before each watermark plateau the estimates were 18,824, 75,794 and 284,058. The first samples at plateau showed 10,024, 47,339 and 300,011. Sampling is asynchronous. Source hours were respectively 00, 01 and 02 UTC on 1 November.

At the final cutoff, 505,003 minus 444,943 equals 60,060. Batch 20 confirms that end-offset sum and a logged commit rename. Batch 21 subsequently reached 474,936. No independent checkpoint restore was performed. The residual at cutoff cannot be counted as lost data.

| Stage | Target Rate | Replay Window | Delivered Events | Samples | Peak Backlog | Final Estimated Backlog |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `low_250` | `250 ev/s` | `144 s` replay / `111 s` drain | `35,000` (`+1` marker) | `36` | `20,833` | **`0` (Drained)** |
| `mid_800` | `800 ev/s` | `141 s` replay / `162 s` drain | `110,000` (`+1` marker) | `43` | `75,794` | **`0` (Drained)** |
| `over_3000` | `3,000 ev/s` | `123 s` replay / `455 s` drain | `360,000` (`+1` marker) | `82` | `300,011` | **`60,060` (Saturated)** |

The two lower rates cleared their queues after arrivals stopped. At 3,000 events/s, 60,060 records remained after 455 seconds. The stages used different input hours and event counts. These finite trials establish overload under the last condition and leave the maximum sustainable rate open.

![E04 Streaming Rate](./charts/e04_streaming_rate.png)

---

## 7. E05 — Isolated Kubernetes Pod-Kill & Checkpoint Recovery + Unsampled `P08` Parity

- **Unsampled Distributed `P08` Parity (`2026-11-01T00`, [distributed_batch_stream_parity.json](cloud-final/distributed_batch_stream_parity.json)):**
  - Full-outer join between batch Spark Silver and distributed streaming Iceberg (`lakehouse.streaming.parity_v2_pageviews`) matched **`1,797,378 / 1,797,378` keys**, **`8,330,501 == 8,330,501` views**, `0` missing/extra/mismatches/duplicates (**`exact_parity = true`**).
- **Recovery criterion.** Measure from the injection timestamp to the first logged Spark checkpoint commit whose source end offsets cover the entire replay, including its completion marker. The subsequent table comparison verifies the final result. The logs have one-second resolution and do not measure UI availability. The verifier field labelled “Measured Recovery Seconds” records the polling window.
- **Isolated `E05` Fault Trials (`10,000` distinct keys / `21,694` views each — [e05_progress.csv](cloud-final/e05_progress.csv)):**
  - **1. Worker Pod Kill (`worker`, [e05_worker_verify.md](cloud-final/e05_worker_verify.md)):** After executor loss at `0 s` and replacement registration at `+4 s`, Spark committed checkpoint `commits/0` at **`+58 s`** (`704` source offsets advanced versus `950` reported input rows) and reached its **first complete recovery commit (`commits/1`)** at **`+129 s`** (`±1 s`; `pageviews` metadata `v2` committed at `+104 s`, final `journal` commit at `+127 s`, polling ended at `131.00 s`). Reconciles `10,001` Kafka records (`10,000` data + `1` completion marker, `10,000/10,000` keys, `21,694 == 21,694` views, `0` dupes, `maxOffsetsBehindLatest = 0`, checkpoints `[0, 1]`).
  - **2. Driver Restart (`driver`, [e05_driver_verify.md](cloud-final/e05_driver_verify.md)):** Restarted driver loaded pre-fault `OffsetSeqLog [0]` (`offsets/0` written at `-7 s`), committed `commits/0` at **`+57 s`**, and reached its **first complete recovery commit (`commits/1`)** at **`+135 s`** (`±1 s`; `pageviews` metadata `v2` committed at `+109 s`, `journal` `v3` at `+133 s`, polling ended at `137.00 s`; an idle stop trigger wrote `commits/2` with `0` new rows at `+140 s`, explaining checkpoint IDs `[0, 1, 2]` alongside data `batchId` `1..1`). Reconciles `10,001` Kafka records (`10,000` data + `1` completion marker, `10,000/10,000` keys, `21,694 == 21,694` views, `0` dupes).
  - **3. Kafka Broker Kill (`broker`, `RF=1 emptyDir`, [e05_broker_verify.md](cloud-final/e05_broker_verify.md)):** `commits/0` completed at `+7 s` with `0` records (`offsets/0` at `-5 s`) and observation ended after **`42.00 s`**, but because the single broker used ephemeral `emptyDir` (`RF=1`), un-replicated topic partitions were lost and the Spark sink committed **`0` rows (`verify_rc = 1`)**. The only target hour was missing. A replicated durable broker configuration was not tested. For repeatable operation, [infra/k8s/kafka.yaml](../infra/k8s/kafka.yaml) now mounts a `local-path` PVC (`kafka-data`) for pod replacement, while keeping the `emptyDir` trial as historical baseline and noting single-node PVC still leaves node/disk loss outside recovery scope.

The worker and driver checks each cover one sampled UTC hour (`10,000` keys). Independent log evidence in [e05_progress.csv](cloud-final/e05_progress.csv) matches the producer replay manifests (`10,000` records + `1` completion marker = `10,001`, `21,694` views), per-batch 12-partition Spark `endOffset` sums (`704 -> 10,001` and `0 -> 10,001`) with logged `offsets/N` + `commits/N` renames, and post-run S3 checkpoint listings and Iceberg reconciliation (`[0, 1] == [0, 1]` and `[0, 1, 2] == [0, 1, 2]`), although the runner passed `--skip-checkpoint-parity` and raw S3 checkpoint file contents were not archived separately before cluster teardown.

The [worker](cloud-final/e05_worker_recovery.json), [driver](cloud-final/e05_driver_recovery.json) and [broker](cloud-final/e05_broker_recovery.json) records set fault time to zero. Restart markers are 6, 15 and 12 seconds respectively; they mark Kubernetes pod/driver restart orchestration rather than application readiness, whereas [e05_progress.csv](cloud-final/e05_progress.csv) gives the first complete checkpoint commits at `+129 s` and `+135 s` (`±1 s` on the controller clock). The current script waits 45 seconds for the broker case, longer than the archived 42-second trial, and cannot reconstruct that negative trial (`0` rows).

![E05 Fault Recovery](./charts/e05_recovery.png)

---

## 8. Q04 — Full 30-Day ClickHouse SQL Query Suite (`en` & `vi`)

**Suite:** [serving/queries/*.sql](../serving/queries/) executed over `2026-11-01..2026-11-30` on `gen-8410b0` ([query_suite_en.json](cloud-final/query_suite_en.json), [query_suite_vi.json](cloud-final/query_suite_vi.json)):

| Query | Description | `en` Cold / Warm Med (ms) | `vi` Cold / Warm Med (ms) | `en` Read Rows / Bytes |
| :--- | :--- | ---: | ---: | ---: |
| `q01_top_pages_daily` | Top-20 daily pages (`gold_pageviews_daily`) | `75.25` / **`29.13`** | `43.23` / **`23.58`** | `483,328` / `3.34 MB` |
| `q02_weekly_traffic_pattern` | Day-of-week totals (`daily_traffic_summary`) | `11.30` / **`11.17`** | `11.00` / **`9.93`** | `60` / `1.62 KB` |
| `q03_long_tail_concentration` | 30d Top-K / Top-1% share (`gold_pageviews_daily`) | `30,287.38` / `29,045.27` | `1,143.62` / **`1,039.72`** | `385.57M` / `15.43 GB` |
| `q04_attention_bursts_by_type` | Burst summary by class (`gold_attention_bursts`) | `168.30` / **`47.63`** | `16.31` / **`16.16`** | `532,219` / `25.80 MB` |
| `q05_language_normalized_comparison` | Base=100 normalized comparison | `19.44` / **`15.60`** | `18.49` / **`17.54`** | `120` / `1.80 KB` |
| `q06_hourly_top_pages` | Hourly Top-20 series (`gold_pageviews_hourly_top`) | `51.15` / **`30.19`** | `33.06` / **`39.64`** | `72,000` / `4.50 MB` |

Five of the six SQL workloads (`q01`, `q02`, `q04`, `q05`, `q06`) execute in **`9.93–47.63 ms`** (`< 50 ms` warm median) on both English and Vietnamese editions, while `q03` scans `385.57M` daily rows in `~29 s` (`en`) and `1.04 s` (`vi`) to compute full 30-day top-page concentration shares without sampling.

---

## 9. Rebuild charts

Run `.venv/bin/python scripts/plot_documentation.py --results-dir docs/cloud-final` from the repository root with Matplotlib installed. The report and slides share [one chart directory](charts/). The [manifest](charts/documentation_manifest.json) records input hashes.
