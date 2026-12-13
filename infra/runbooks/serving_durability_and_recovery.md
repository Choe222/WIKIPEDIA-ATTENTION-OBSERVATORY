# ClickHouse Serving Durability, Backup & Disaster Recovery Runbook

## 1. Durability Boundaries & Infrastructure Separation

### 1.1 Ephemeral Compute (`infra/compute/main.tf`)
The Terraform compute stack (`infra/compute/main.tf`) is intentionally **ephemeral** for batch benchmarking and cost safety:
- **Spot termination:** `instance_market_options` uses `market_type = "spot"` with `instance_interruption_behavior = "terminate"`.
- **OS shutdown watchdog:** `user_data` arms `shutdown -h +${var.auto_shutdown_minutes}`.
- **CloudWatch idle termination:** `aws_cloudwatch_metric_alarm.idle_terminate` terminates the instance when CPU remains `< 2%` for 6 consecutive 15-minute periods.
- **Ephemeral root disk:** `root_block_device` sets `delete_on_termination = true`.

**Hard Rule:** Production ClickHouse serving state (`clickhouse_data` volume) **MUST NOT** live on an ephemeral Spot compute root volume.

### 1.2 Persistent Single-Node Serving Boundary
ClickHouse serves as a derived, generation-isolated analytical cache backed by durable S3 Iceberg tables:
- **Authoritative durable store:** S3 Raw dumps (`s3://{bucket}/raw/pageviews/...`) + S3 Iceberg Silver/Gold tables (`s3://{bucket}/{warehouse_prefix}/...`) + immutable Gold manifests (`manifests/gold/{run_id}.json`).
- **Persistent serving volume:** Dedicated AWS EBS `gp3` volume (with `delete_on_termination = false`, encrypted at rest, attached to a non-Spot/On-Demand serving host or re-attached across replacement hosts) mounted to ClickHouse `/var/lib/clickhouse` (`clickhouse_data`).
- **Generation isolation:** `load_clickhouse.py` publishes immutable `pub_{gen_token}_*` tables and commits `publication_log` last, while `active_pins.json` and `stream_active_pins.json` protect retained Iceberg snapshots from `iceberg_maintenance.py` expiration. If stream pin writes fail, pause Iceberg snapshot expiration until `--reconcile-pins --stream-pins` succeeds.
- **Publisher lease assumptions (`lock_ttl_seconds = 600`):** `acquire_publisher_lock` uses a fixed 600s S3 lease with no background heartbeat renewal. If a writer stalls past 600s, a successor can reclaim the lock atomically via conditional `IfMatch`, conditional release prevents the stalled writer from deleting the successor's lock, and cutoff-first active-generation ranking prevents an older-cutoff slow writer from superseding a newer cutoff in readers, GC, or pins. However, ClickHouse `INSERT` does not enforce server-side fencing tokens, so multi-week backfills expected to exceed 600s must serialize via external scheduling or raise `lock_ttl_seconds`.

---

## 2. Recovery Time Objective (RTO) & Recovery Point Objective (RPO) Targets

| Failure Scenario | Recovery Path | RPO Target | RTO Target |
| :--- | :--- | :--- | :--- |
| **EC2 host termination (EBS gp3 intact)** | Provision replacement EC2 host, attach existing EBS `gp3` volume, start ClickHouse + Streamlit | **0 minutes** (last committed generation on EBS) | **<= 10 minutes** |
| **EBS gp3 volume corruption / AZ loss** | Restore new EBS `gp3` volume from latest hourly/daily EBS snapshot + run catch-up `load_clickhouse.py` | **<= 1 hour** (last committed hourly Gold manifest in S3) | **<= 20 minutes** |
| **Total ClickHouse volume loss (rebuild from S3)** | Initialize fresh ClickHouse (`init.sql` + `init_ro_user.sql.template` + `migrations.py`), reload retained date range from S3 Iceberg Gold | **<= 1 hour** (last committed Gold manifest in S3) | **<= 30 minutes** (7–30 day serving window) |
| **Accidental schema upgrade regression** | Run `rollback_clickhouse_migration` using recorded `backup_tag` in `wiki_obs.schema_migrations` | **0 minutes** (pre-migration `_bak_*` tables preserved) | **<= 5 minutes** |

---

## 3. Backup Procedures

### 3.1 Automated EBS `gp3` Snapshots (AWS Data Lifecycle Manager)
Configure an AWS DLM policy targeting the ClickHouse data volume tag (`Role=clickhouse-serving-data`, `Project=wiki-obs`):
- **Snapshot cadence:** Hourly (or every 4 hours) incremental EBS snapshots; retain 7 days of snapshots (`168h` matching Iceberg pin horizon).
- **Pre-snapshot consistency:** Because ClickHouse writes immutable generation tables (`pub_{gen_token}_*`) and appends to `publication_log` only after all 5 tables are verified, an EBS snapshot taken at any instant either contains the prior `COMMITTED` generation completely or the newly committed generation completely.

### 3.2 S3 Lakehouse & Pin Protection
Ensure `processing/spark/jobs/iceberg_maintenance.py` runs only with pin protection enabled:
- Retains snapshots referenced by `manifests/gold/latest.json`, committed manifests within the pin horizon (`168h` / latest 10 manifests), and `manifests/serving/active_pins.json`.
- Never expires snapshots younger than `MIN_ORPHAN_GRACE_HOURS = 72h`, ensuring S3 Iceberg Gold remains a self-contained rebuild source for ClickHouse.

### 3.3 Orchestrator Journal & Manifest Backup
- `scripts/hourly_orchestrator.py` mirrors the recovery journal to `s3://{bucket}/{warehouse_prefix}/manifests/orchestrator/journal.json` on each state transition.
- Gold manifests (`manifests/gold/{run_id}.json`) are immutable per `run_id`.

---

## 4. Restore Procedures

### Procedure A: Host Replacement with Intact Persistent EBS `gp3`
1. Provision replacement serving EC2 instance in the same AZ as the persistent `clickhouse_data` EBS `gp3` volume.
2. Attach the EBS volume (e.g., `/dev/sdf`), verify filesystem (`lsblk -f`), and mount to `/var/lib/clickhouse` (or Docker volume mount target).
3. Start ClickHouse & verify health:
   ```bash
   make serving-up
   docker exec wiki-obs-clickhouse clickhouse-client --query "SELECT version, status, backup_tag FROM wiki_obs.schema_migrations ORDER BY applied_at DESC LIMIT 5"
   python serving/load_clickhouse.py --bucket "${BUCKET}" --ch-host 127.0.0.1 --database wiki_obs --verify-active-generation
   docker exec wiki-obs-clickhouse clickhouse-client --query "SELECT run_id, generation_id, table_prefix, cutoff_hour, published_at, status FROM wiki_obs.publication_log WHERE generation_id = '${ACTIVE_GEN_ID}' ORDER BY published_at DESC LIMIT 5"
   ```
4. Apply read-only user / verify auth & TLS (`serving/clickhouse/init_ro_user.sql.template`).
5. Trigger `make hourly-emr` (or `hourly_orchestrator.py --probe-s3-gaps`) to catch up any hours missed during host downtime.

### Procedure B: EBS Snapshot Restore (Corrupted Volume / AZ Failure)
1. Create a new encrypted `gp3` EBS volume from the latest verified AWS EBS snapshot in the target AZ:
   ```bash
   aws ec2 create-volume --region "${AWS_REGION}" --availability-zone "${TARGET_AZ}" \
     --volume-type gp3 --snapshot-id "${SNAPSHOT_ID}" \
     --tag-specifications 'ResourceType=volume,Tags=[{Key=Project,Value=wiki-obs},{Key=Role,Value=clickhouse-serving-data}]'
   ```
2. Mount the restored volume on the serving host and run `make serving-up`.
3. Run `load_clickhouse.py --verify-active-generation` (and inspect `cutoff_hour` / `end_date` for the returned `ACTIVE_GEN_ID` in `wiki_obs.publication_log`) to determine the active restored watermark rather than sorting solely by `published_at DESC`.
4. Reload any newer committed Gold manifest(s) from S3:
   ```bash
   make serving-load BUCKET="${BUCKET}" CATALOG_TYPE=glue WAREHOUSE_PREFIX=iceberg-warehouse-glue \
     START_DATE="${CATCHUP_START_DATE}" END_DATE="${TODAY_DATE}" \
     EXTRA_ARGS="--manifest-uri s3://${BUCKET}/iceberg-warehouse-glue/manifests/gold/${LATEST_RUN_ID}.json --require-manifest"
   ```

### Procedure C: Clean Rebuild from S3 Iceberg Gold (Zero Local State)
1. Provision a clean persistent EBS `gp3` volume and start ClickHouse (`make serving-up`, which executes `serving/clickhouse/init.sql`).
2. Provision the read-only dashboard user from `serving/clickhouse/init_ro_user.sql.template`:
   ```bash
   sed "s/__REPLACE_WITH_STRONG_PASSWORD__/${CH_RO_PASSWORD}/g" \
     serving/clickhouse/init_ro_user.sql.template | docker exec -i wiki-obs-clickhouse clickhouse-client --multiquery
   ```
3. Run schema verification/migration (`make ch-migrate`) and confirm `--verify-active-generation` fails on the empty database before loading:
   ```bash
   python serving/load_clickhouse.py --bucket "${BUCKET}" --ch-host 127.0.0.1 --database wiki_obs --verify-active-generation  # expected exit 1 before load
   ```
4. Locate the latest committed Gold manifest in S3:
   ```bash
   aws s3 cp "s3://${BUCKET}/${WAREHOUSE_PREFIX}/manifests/gold/latest.json" /tmp/latest_gold.json
   ```
5. Reload the serving window strictly from the immutable per-run manifest:
   ```bash
   make serving-load BUCKET="${BUCKET}" CATALOG_TYPE="${CATALOG_TYPE}" WAREHOUSE_PREFIX="${WAREHOUSE_PREFIX}" \
     START_DATE="${SERVING_START_DATE}" END_DATE="${SERVING_END_DATE}" \
     EXTRA_ARGS="--manifest-uri s3://${BUCKET}/${WAREHOUSE_PREFIX}/manifests/gold/${RUN_ID}.json --require-manifest"
   ```
6. Re-verify readiness and reconcile S3 active pins if any post-commit warning occurred:
   ```bash
   python serving/load_clickhouse.py --bucket "${BUCKET}" --ch-host 127.0.0.1 --database wiki_obs --verify-active-generation  # expected exit 0
   python serving/load_clickhouse.py --bucket "${BUCKET}" --warehouse-prefix "${WAREHOUSE_PREFIX}" --ch-host 127.0.0.1 --database wiki_obs --reconcile-pins
   ```

### Procedure D: Schema Migration Rollback
If a schema migration fails verification or introduces an application regression:
1. Identify the `backup_tag` recorded in `wiki_obs.schema_migrations` (`status = 'APPLIED'`).
2. Invoke `rollback_clickhouse_migration(ch_client, database='wiki_obs', backup_tag='<tag>')` (via `serving/migrations.py`), which restores `_bak_<tag>_*` tables atomically via `RENAME TABLE` and records `status = 'ROLLED_BACK'` in `schema_migrations`.

### Procedure E: Kafka Broker Pod Replacement vs Lost Kafka Input
- **Pod replacement with `kafka-data` PVC intact (`infra/k8s/kafka.yaml`):**
  1. `infra/k8s/kafka.yaml` mounts the `kafka-data` PVC (`local-path`) at `/var/lib/kafka/data` (`KAFKA_LOG_DIRS=/var/lib/kafka/data/kraft-combined-logs`, `strategy.type: Recreate`).
  2. When the Kafka pod restarts on the same node, verify the broker returns ready and partition watermarks match pre-restart offsets before resuming Spark Structured Streaming from its existing S3 checkpoint:
     ```bash
     kubectl -n wiki-obs rollout status deployment/kafka --timeout=180s
     kubectl -n wiki-obs exec deployment/kafka -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server 127.0.0.1:9092 --topic "${TOPIC}" --time -1
     ```
- **Lost Kafka input (unrecoverable PVC / node loss or ephemeral baseline `e05_broker_verify.md`):**
  1. **Preserve previous evidence before recovery:** Snapshot existing `wiki_obs.stream_publication_log` rows, copy `manifests/serving/stream_active_pins.json` and prior `manifests/stream/<old_session>/` manifests, and archive failed broker/Spark logs into an isolated `${INCIDENT_DIR}` directory. Never overwrite prior streaming Iceberg tables, checkpoints, or baseline evidence (`docs/cloud-final/e05_broker_verify.md`).
  2. **Provision clean broker and isolated replay targets:** Do **not** reuse a Spark checkpoint whose saved offsets exceed a freshly initialized broker at offset `0`. Start a clean broker (`kafka-data` empty), create a fresh topic, and launch `processing/spark/jobs/stream_pageviews.py` with a **new `--checkpoint-name`**, **new `--session-id`**, and **isolated recovery Iceberg tables** (`--table`, `--events-table`, `--completions-table`, `--source-status-table`, `--reconcile-journal-table`, `--hourly-summary-table`, `--hourly-top-table`).
  3. **Replay with independent ground-truth manifest (bounded vs unbounded):** Run `streaming/replay_producer.py --manifest-out "${INCIDENT_DIR}/replay_manifest.json"` (adding `--report-ground-truth` when running bounded `--max-events > 0` tests):
     - **Bounded (`--max-events > 0 --report-ground-truth`):** read `expected_keys`, `expected_total_views`, `expected_record_count`, and `expected_distinct_hours` directly from the `REPLAY GROUND_TRUTH` log output and cross-check totals against `${INCIDENT_DIR}/replay_manifest.json`.
     - **Unbounded (`--max-events 0`):** `${INCIDENT_DIR}/replay_manifest.json` records per-hour `expected_record_count`, `expected_total_views`, `canonical_checksum`, and `delivered`, whereas `expected_keys` is logged only in bounded `--report-ground-truth` mode. Therefore derive independent distinct business keys `(event_hour, language, platform, page_title)` directly from the replayed raw S3 `.gz` source files (using the same valid-row parser/filter, grouped outside the recovery Iceberg tables) to supply `--expected-keys`, sum `expected_total_views` across `hours[*]` for `--expected-total-views`, and count non-empty replayed UTC hours for `--expected-distinct-hours`.
  4. **Mandatory pre-publication verification gate (source counts, duplicate keys, checkpoint parity, serving tables):** Before switching ClickHouse readers, run `processing/spark/jobs/verify_streaming_recovery.py` against the isolated recovery tables and `--checkpoint-name` with `--events-table`, `--completions-table`, `--expected-keys`, `--expected-total-views`, and `--expected-distinct-hours` (without `--skip-checkpoint-parity`) to verify source counts, `duplicate_keys == 0`, events reconciliation (`mismatched_keys == 0`), and `offsets == commits` checkpoint parity. Then verify both isolated serving tables separately before publishing:
     - `hourly_traffic_summary`: confirm zero duplicate `(event_hour, language)` keys and exact `sum(total_views) == expected_total_views` (plus per-`(event_hour, language)` parity against the independent source / verified `pageviews_hourly` totals).
     - `pageviews_hourly_top` (Top N): confirm zero duplicate `(event_hour, language, page_title)` keys, at most `--top-n` rows per `(event_hour, language)`, `sum(hourly_views) <= summary.total_views` per bucket, and exact row-by-row match against independently ranked Top N rows (`ORDER BY hourly_views DESC, page_title ASC` per `(event_hour, language)` limited to `--top-n`) computed from the independent source / verified `pageviews_hourly` aggregation (never equate Top N summed views to overall `expected_total_views`).
  5. **Stop on mismatch:** Check the exit status of `verify_streaming_recovery.py`; if `rc != 0` (any source count, view total, duplicate-key, or checkpoint mismatch), **STOP immediately**, preserve the failed report under `${INCIDENT_DIR}`, and do **NOT** invoke `serving/stream_publisher.py` (keep ClickHouse readers on the last valid generation, or explicitly disable provisional stream serving with `rollback_stream_serving_mode` while leaving batch serving intact).
  6. **Publish only after verification passes:** Only when the pre-publication verification gate exits `0`, publish the verified `--session-id` with `serving/stream_publisher.py` (session-scoped validation lets the new `--session-id` start cleanly even if its initial cutoff precedes or matches a prior session's active cutoff) and confirm `stream_active_pins.json` is synced via `serving/load_clickhouse.py --reconcile-pins --stream-pins` before resuming Iceberg snapshot expiration.

---

## 5. Restore Drill Verification Checklist

Execute quarterly (and after any schema or IAM change) against an isolated staging volume:

- [ ] **1. Snapshot / Rebuild Provisioning:** Confirm new EBS/PVC volume or fresh ClickHouse instance starts cleanly with `clickhouse-server` healthy (`/ping` returns `Ok`).
- [ ] **2. Schema Version Check:** Verify `wiki_obs.schema_migrations` shows `version = 2`, `status = 'APPLIED'`.
- [ ] **3. Generation Integrity:** Run `load_clickhouse.py --verify-active-generation` (exit `0` after restore; exit `1` before restore) and capture the active `generation_id` and physical `prefix` it prints (resolved cutoff-first within the active rollback epoch; do **not** run `ORDER BY published_at DESC LIMIT 1`, which picks a delayed older-cutoff row instead of the active generation). Optionally inspect `wiki_obs.publication_log WHERE generation_id = '${ACTIVE_GEN_ID}'`.
- [ ] **4. Cross-Table Parity Check:** Query the physical prefixed tables using `${PREFIX}` returned by `--verify-active-generation` and compare **view totals and row counts separately** for the restored date range:
  - *View totals:* verify `sum(total_views)` matches across `${PREFIX}daily_traffic_summary`, `${PREFIX}gold_pageviews_daily`, and `${PREFIX}gold_hourly_traffic_summary`, and equals the Gold manifest's `tables.pageviews_daily.total_views` / `tables.hourly_traffic_summary.total_views`.
  - *Row counts:* verify `count()` separately per table against the Gold manifest's `tables.<name>.row_count` (`${PREFIX}gold_pageviews_daily`, `${PREFIX}gold_hourly_traffic_summary`, `${PREFIX}gold_pageviews_hourly_top`, and `${PREFIX}gold_attention_bursts`).
- [ ] **5. Least-Privilege Auth & TLS Check:** Connect as `CH_USER=wiki_obs_ro` with `CH_PASSWORD` and `CH_SECURE=true` (TLS port `8443` or TLS proxy); verify `SELECT` succeeds and `INSERT`/`DROP` is rejected.
- [ ] **6. Dashboard Freshness Check:** Open Streamlit dashboard and verify Data Cutoff (UTC), `published_at`, coverage (`available_hours/expected_hours`), and `FINAL` / `PROVISIONAL` badge render without errors.
- [ ] **7. Record Drill Metrics:** Log actual measured RTO and RPO against the Section 2 targets and clean up any temporary staging volumes.
