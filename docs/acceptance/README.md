# Local verification

This run complements the earlier four-host k3s measurements. It exercised the working tree on one host using Docker. The [reproduction steps](reproduce/README.md) specify the filesystem adapters. The [image IDs](images.txt) identify the execution environments. No local measurement estimates EC2 performance.

## Browser refresh verification

A fresh ClickHouse instance served the existing local Iceberg snapshots to Streamlit. In Chrome, the batch view showed the published generation, 24/24 final hours, 186,932,954 EN views and 1,061,478 VI views. Changing the language switched the long-tail panel. The historical tab displayed Lê Quốc Phong with 6,094 views at 05 UTC on 12 November from the separate pilot archive.

After publishing the second saved stream manifest, **Refresh Data** kept the same browser tab in Streaming replay. The [values read from the UI](refresh.csv) matched the traffic snapshots. Coverage advanced from 2/2 to 3/3 subset hours. The total rose from 31,541 to 540,970 views. This validates live publication and refresh using saved inputs. Kafka and Spark were exercised in the original run below.

## Replay, publication and independent parity

Kafka 3.8.0 → Spark 3.5.3 Structured Streaming → Iceberg 1.7.1 → stream publisher → ClickHouse 24.8 → Streamlit ran on one machine. Spark read two Kafka partitions, used four shuffle partitions and wrote to a local checkpoint and HadoopCatalog. PyIceberg read the pinned snapshots. The coordinator published on demand after completed hours. Its continuous polling and cross-host deployment were outside this trial.

The inputs were deterministic stride samples from the selected-domain gzip files on 1 November UTC. The first line has index zero. The producer SHA-256 identifiers were checked against the [stream manifest](stream-manifest.json). An independent Spark batch read the same compressed samples, grouped duplicate source records and performed a full outer join to the pinned stream table on hour, language, platform and page title.

| Source UTC | Every nth line | Keys | Batch views | Stream views | Evidence |
|---|---:|---:|---:|---:|---|
| 00:00 | 1,000 | 1,800 | 8,704 | 8,704 | [Warm-up](stage0.json) |
| 01:00 | 450 | 3,958 | 22,837 | 22,837 | [Low rate](stage1.json) |
| 02:00 | 18 | 97,037 | 509,429 | 509,429 | [High rate](stage2.json) |
| Total | | 102,795 | 540,970 | 540,970 | [Join result](parity.json) |

Across 106,155 sampled lines, Spark reported zero structurally corrupt rows. The join found zero missing, extra, duplicate or view-mismatched keys in each completed sample. The warm-up manifest says FULL because the producer exhausted a pre-sampled file. Every hour here is a subset of the upstream dump. The differing sample fractions prevent interpreting the plotted growth as an actual change in Wikipedia readership.

## E04 · When does replay fall behind?

With a 15-second trigger and a maximum of 5,000 offsets per trigger, even instantaneous processing would average about 333 records/s under regular scheduling. At 20 events/s the observed backlog stayed bounded. At 600 events/s the producer exceeded that configured allowance. The experiment identifies a stable and overloaded point for this configuration. It cannot identify the exact transition or the uncapped engine capacity.

![Offsets waiting for durable processing](lag.png)

Blue shows the sum across partitions of Kafka high watermark minus Spark's next offset for the latest durable batch. Orange marks the first sample after each commit during input. The dashed line marks producer completion. Vertical scales differ. Spark progress alone can have stale latest offsets, so an independent observer sampled the broker every three seconds. The commit and broker reads were sequential. Catch-up times include sampling delay.

| Actual input | Input duration | Observed commits | Lag slope at commits | Peak sampled backlog | Time to observed zero after producer finished |
|---|---:|---:|---:|---:|---:|
| 20.0/s | 197.90 s | 13 | −0.55/s | 446 | 17.64 s |
| 599.997/s | 161.73 s | 10 | +270.48/s | 47,774 | 144.09 s |

Each rate has one run on a different input sample. The slope is a least-squares fit on the observed commit points. A slightly negative low-rate slope reflects within-trigger timing. These are observed lag trends, not statistical confidence intervals. See [partition samples](lag.jsonl), [Spark progress](progress.log), [computed values](rate.json) and [plot code](reproduce/measure.py).

## Browser demonstration

1. Open [the two-hour replay](stream1.pdf) and check 31,478 English plus 63 Vietnamese views. The total is 31,541. The [displayed values](stream1.txt) identify the generation, cutoff and selected hour.
2. Compare [the next publication](stream2.pdf). The hour advances to 02:00 UTC and the [displayed totals](stream2.txt) reach 538,480 plus 2,490. Their sum matches the independent batch. The increase of 509,429 matches the third sample exactly.
3. Select [Historical burst examples](archive.pdf). The [Vietnamese case](archive.txt) comes from a separate archived k3s generation. At 05:00 UTC on 12 November, Lê Quốc Phong received 6,094 views against a prior mean of 24.49. The smoothed ratio was 239.14×. Two hours was the elapsed episode duration at detection. No online burst detector or explanation for the spike is inferred.
4. An isolated instance pointed at an unavailable ClickHouse endpoint showed a [connection error](rejected.png) with a [readable message](rejected.txt). The failed initial test exposed a traceback during client construction. The corrected UI distinguishes a failed read from an empty publication.

The [distributed E04 trace](../cloud-final/e04_progress.csv) contains 21 nonempty batches. Its timings and the E05 recovery trials are separate from this local run. No broker failure was injected here.

## Corrected `2026-11-01` batch rebuild, pinned E01 parity and serving check

1. **Archive-backed ingestion and Silver/Gold build (`2026-11-01` UTC, 24 hours):** Downloaded and SHA-256-verified all 24 upstream Wikimedia gzip files ([source hashes](source.sha256); `1,055,307,977 B` compressed). [Ingest metadata](ingest-summary.json) records `119,373,882` upstream lines and `44,943,859` kept `en/vi` lines (`363,511,206 B` recompressed; `1,304,410,985 B` uncompressed selected text; `~31.5 min` wall-clock including serial download). Local Spark Silver read `44,943,859` rows across six four-hour appends (`silver0.json`–`silver20.json`) with **`0` corrupt rows**. Gold ([manifest](gold.json), `run_id=gold-local`, `346 s`) certified `24/24` hours (`publication_status=final`, `coverage_status=complete`) with positive snapshots across all four Gold tables (`5,882,068` daily rows; `187,994,432` views; `0` bursts because a single 24-hour slice lacks `24` prior hours).
2. **Manifest-pinned ClickHouse publication & E01 exact equivalence ([publication](batch-publication.json), [E01 output](e01.json)):** Published `gen-0ddf7c` (`pub_g_0ddf7c_`) in `6.52 s` wall-clock with all four Iceberg snapshot IDs matching `gold.json`. In this single local trial (distinct from the pre-fix 30-day k3s failures):
   - **Cross-engine `Q1` PASS:** `133.39 s` raw vs `15.12 ms` cold / `15.29 ms` warm median (`~8,725×` warm; exact top-20 EN rankings).
   - **Cross-engine `Q2` PASS:** `135.89 s` raw vs `5.62 ms` cold / `3.36 ms` warm median (`en: 186,932,954` views / `5,748,300` pages; `vi: 1,061,478` views / `133,768` pages).
   - **Cross-engine `Q3` PASS:** `128.25 s` raw vs `59.39 ms` cold / `66.17 ms` warm median (`1-9: 4,241,243`; `10-99: 1,244,966`; `100-999: 237,837`; `1000+: 24,254`).
   - **Same-engine `iterations=5` PASS:** `86.228 ms` detail (`5,882,068` rows / `146,648,669 B`) vs `4.277 ms` preaggregated (`2` rows / `760 B`), **`20.16×`** speedup, `rows_match=true`, `storage_overhead_ratio=5e-06`.
3. **English & Vietnamese analytical results & reconciled Historical UI ([EN suite](queries-en.json), [VI suite](queries-vi.json), [EN capture](batch.pdf) / [values](batch.txt), [VI capture](batch-vi.pdf) / [values](batch-vi.txt)):**
   - **EN:** `Main_Page` leads (`3,765,122` views), followed by `Haley_Stevens` (`318,383`); `top_1pct_share_pct = 51.9%` (`q03` `4,917.1 ms` warm median vs `4.27 ms` on precomputed `q01`).
   - **VI:** `Trang_Chính` leads (`19,884`), followed by `Tình_dục_với_động_vật` (`15,784`); the quote-and-backslash title `"Tháng_11_\"Chay_Tịnh\""` (`1,291` views, rank `18`) is preserved cleanly across Silver, ClickHouse and the UI; `top_1pct_share_pct = 30.74%`. `days_observed=1` cannot establish weekday patterns or `24h` prior baselines.
   - Fresh serving image `wiki-accept-serving:1212` (`sha256:7819b88e...`) verified `/app/queries/q01..q06*.sql`, `/app/historical_bursts.json`, and module imports cleanly; UI containers ran pinned image digests listed in [images.txt](images.txt).
4. **888-hour archive scaling estimates & test gate ([test summary](test-summary.txt)):** Linearly scaling the measured `24h` local sample (`37×`, excluding non-linear EC2 network and multi-day `168h` baseline shuffle) projects `~39.05 GB` upstream `originals/`, `~13.45 GB` compressed (`~48.26 GB` uncompressed) selected `raw/`, `~52.50 GB` combined S3 archive (`vs ~14.16 GB` without `originals/`), `~21.46 GB` Iceberg warehouse upper bound, `~19.5 h` serial single-host ingestion, and `~3.56 h` Gold compute (baseline multi-day Gold remains unmeasured locally). Final local test suite passed all three gates with zero skips (`92` host + `17` Spark/Iceberg + `6` live ClickHouse = **`115` passed, `0` skipped**).
