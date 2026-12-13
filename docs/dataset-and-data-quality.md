# Dataset & Data Quality Report

> **Covers:** `D01–D09`, `G05`, `P04`, `F04`

---

## 1. Dataset Source, Scope & Volume Justification (`D01`, `D02`, `G05`)

- **Official Source:** Wikimedia hourly pageview dumps (`https://dumps.wikimedia.org/other/pageviews/`).
- **Verified Experiment Window:** `2026-10-25T00:00:00Z` through `2026-11-30T23:00:00Z` (**37 consecutive UTC days = `888` UTC hours**).
  - **7-day warmup buffer (`2026-10-25..2026-10-31`):** Populates causal `48h` rolling baselines and `168h` recurrence horizons before scoring day `2026-11-01`.
  - **30-day Gold & serving evaluation window (`2026-11-01..2026-11-30`, `720` UTC hours):** Full calendar month for batch Gold analytics, ClickHouse serving, SQL benchmarking, and streaming replay.
- **Languages Selected:** English Wikipedia (`en`, `en.m`) and Vietnamese Wikipedia (`vi`, `vi.m`).
- **Observed Volume (`D06`, `k3s-linode-20261213T021810Z` — [ingest_manifest_888h.json](cloud-final/ingest_manifest_888h.json), [silver_data_quality_manifest.json](cloud-final/silver_data_quality_manifest.json), [gold_publication_manifest.json](cloud-final/gold_publication_manifest.json)):**
  - Expected UTC hours: **`888`** | Preserved upstream `raw/originals/`: **`888/888`** (`41,323,389,715` B compressed) | Missing hours: **`0`** (`0.00%`).
  - Selected compressed raw size in S3: **`13.189 GiB`** (`14,161,193,395` B; `50,600,119,795` B uncompressed; `4,689,205,588` raw lines inspected / `1,747,147,891` retained = `37.26%`).
  - Rebuilt Silver (`quote=""`, `escape=""`, `888/888` hours): **`1,682,280,071` rows**, **`corrupt_rows = 0` (`corrupt_ratio = 0.0`)**.
  - Rebuilt & Certified Gold (`720/720` hours, `schema_version = 2`, `publication_status = final`, `coverage_status = complete`): **`198,983,882` daily `(date, language, page_title)` records** (`+53,257` daily rows recovered over pre-fix `198,930,625`), **`5,515,530,962` exact total views** matching `hourly_traffic_summary` (`1,440` rows), **`72,000` hourly top-50 rows**, **`532,219` attention burst-hour rows**, and 4 positive Iceberg snapshots (`iceberg-warehouse-k3s-v2/`).
- **Scope justification (`G05`, `D02`):** 37 days is shorter than the recommended 1–3 years; `14.161 GB` compressed selected data (`41.32 GB` upstream original archives) and `~199.0M` daily rows establish a multi-host workload, without waiving the course recommendation. Unlike the legacy baseline, all 888 hours were freshly hashed/backfilled into immutable `raw/originals/` and re-parsed through Spark with `corrupt_rows = 0`.

---

## 2. Raw Data Shape, Schema & Normalization Pipeline (`D04`, `D07`)

Sample space-delimited records inside `pageviews-YYYYMMDD-HH0000.gz`:
```text
<domain_code> <page_title> <count_views> <total_response_size>
en.m          Main_Page    184520        0
vi            Trang_Chính  4812          0
en            %22Hello%22  14            0
```

```mermaid
flowchart LR
    D[(Wikimedia Dumps)] --> I[Ingestion]
    I --> R[(Amazon S3 Raw)]
    R --> N[Normalization]
    N --> S[(Iceberg Silver)]
```

Shared across Batch Silver, Streaming Producer/Consumer, and Raw Benchmarks in [processing/common/normalization.py](../processing/common/normalization.py):

1. **Allowed Project Codes:** Strictly `en`, `en.m`, `vi`, `vi.m` -> mapped explicitly to `language ∈ {"en", "vi"}` and `platform ∈ {"desktop", "mobile"}`.
2. **Traffic Integrity:** Discard malformed/non-integer/non-positive rows (`count_views <= 0`) and blank or `-` titles.
3. **Timestamp Extraction (`D07`):** Event hour is extracted deterministically in UTC from the source filename (`pageviews-(\d{8}-\d{2})0000\.gz`), never trusting local wall clock.
4. **URL Percent-Decoding:** Valid `%XX` sequences are decoded while preserving literal `+` characters (`replace('+', '%2B')`) and leaving malformed `%` escapes intact (`INVALID_PERCENT_ESCAPE_REGEX`).
5. **Excluded Non-Content Namespaces:** Filters 23 technical/discussion prefixes (`Special:`, `File:`, `User:`, `User_talk:`, `Talk:`, `Wikipedia:`, `Wikipedia_talk:`, `Help:`, `Portal:`, `Template:`, `Category:`, `Module:`, `MediaWiki:`, `Draft:`, `Đặc_biệt:`, `Tập_tin:`, `Thành_viên:`, `Thảo_luận:`, `Thảo_luận_Thành_viên:`, `Thể_loại:`, `Bản_mẫu:`, `Trợ_giúp:`, `Cổng_thông_tin:`).
6. **Grain Deduplication:** Normalizes `(event_hour, language, platform, page_title)` via `SUM(view_count)` before writing Silver Iceberg.

---

## 3. Data Provenance, Manifest & Audit (`D03`, `D05`, `D08`, `D09`)

- **Selected raw zone (`D08`):** [ingest_pageviews.py](../ingestion/ingest_pageviews.py) downloads via streaming HTTP with retries, reads gzip to completion, filters selected domains, recompresses unchanged selected lines and writes S3-compatible keys (`raw/pageviews/year=YYYY/month=MM/day=DD/hour=HH/pageviews-YYYYMMDD-HH0000.gz`), and records URL, UTC hour, compressed bytes, and SHA-256 checksums inside [ingest_manifest_888h.json](cloud-final/ingest_manifest_888h.json). Existing objects skip re-upload unless domains differ and `--overwrite-on-domain-mismatch` is explicit.
- **Missing Observation vs Zero Views (`D09`):** Missing source hours are flagged explicitly in `missing_hours` and `gold_publication_manifest.json` (`coverage_status = "complete"`, `unpublished_hours = []`, `zero_view_hours = []`) rather than silently coerced into zeros. Missing hours in causal baselines are skipped via observed counts (`baseline_observed_hours >= 24`).
- **Time-zone & Cutoff Convention (`D09`, `P09`):** All tables, manifests, SQL parameters, and dashboard filters enforce strict **UTC** timestamps and UTC hour/day boundaries (`cutoff_hour`).

---

## 4. Quality Audit Finding & Fix: Spark CSV Quote Handling (`E01` / `D06`)

During early `E01` equivalence validation on `2026-11-01` (pre-fix `k3s-m7i` baseline), Python raw line scanning (`split(" ")`) differed from ClickHouse Silver-derived totals by **`0.00299%` (`en`: `5,596 / 186,932,954` views)** and **`0.00744%` (`vi`: `79 / 1,061,478` views)**:

| Language (`2026-11-01`) | Raw Total Views | Raw Titles w/ `"` (Rows / Views) | Raw Titles w/ `\` Only (Rows / Views) | Observed CH Deficit (Views) | Deficit % |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `en` | `186,932,954` | `36,510` / `82,632` | `282` / `626` | `5,596` | `0.00299%` |
| `vi` | `1,061,478` | `531` / `2,901` | `2` / `3` | `79` | `0.00744%` |

- **Root Cause:** `silver_pageviews.py` called `spark.read.option("sep", " ").csv(...)` without disabling Spark CSV's default `quote='"'` and `escape='\'`, causing lines with unmatched raw `"`/`\` inside titles to be dropped into `_corrupt_record`, whereas Python `normalize_raw_pageview_line()` splits strictly on `" "`.
- **Verification & Distributed Cloud Rebuild (`k3s-linode-20261213T021810Z`):** Added `.option("quote", "").option("escape", "")` to [silver_pageviews.py](../processing/spark/jobs/silver_pageviews.py#L207-L215) to align CSV tokenization with the Python parser. On `RUN_ID=k3s-linode-20261213T021810Z`, this rebuilt all `888/888` Silver hours into `iceberg-warehouse-k3s-v2` with **`corrupt_rows = 0`**, certified all `720/720` Gold hours (`198,983,882` daily rows, `5,515,530,962` views), verified **`exact_boundary_match = true`** across `34,083` burst rows ([chunk_boundary_verification.json](cloud-final/chunk_boundary_verification.json)), and passed full-month ClickHouse `--require-manifest` loading (`gen-20261213T083550Z-8410b0`) plus cloud `E01` **PASS** across `Q1`, `Q2`, and `Q3` ([e01_raw_vs_preagg.md](cloud-final/e01_raw_vs_preagg.md)).

## 5. Raw preservation scope and publication provenance

New and backfilled ingestion (`ingest_pageviews.py --backfill-originals`) spools the original upstream gzip, checks decompression, computes SHA-256 over the compressed source, and creates `raw/originals/` with `If-None-Match: *`. In `k3s-linode-20261213T021810Z`, all **`888/888` hours (`41,323,389,715 B`)** were verified in `raw/originals/` (`all_originals_present: true` in [ingest_manifest_888h.json](cloud-final/ingest_manifest_888h.json)).

In Iceberg `v2`, `gold_attention_metrics.py --certify-only` verified `720/720h` Silver coverage and certified ONE consolidated full-month `schema_version = 2` manifest ([gold_publication_manifest.json](cloud-final/gold_publication_manifest.json): `final`, `complete`, 4 positive snapshot IDs, zero missing/unpublished/zero-view hours), which was strictly validated and served by ClickHouse (`gen-20261213T083550Z-8410b0`, [clickhouse_batch_load.json](cloud-final/clickhouse_batch_load.json)).
