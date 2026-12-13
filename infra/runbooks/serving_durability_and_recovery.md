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
- **Generation isolation:** `load_clickhouse.py` publishes immutable `pub_{gen_token}_*` tables and commits `publication_log` last, while `active_pins.json` protects all retained Iceberg Gold snapshots from `iceberg_maintenance.py` expiration.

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
   docker exec wiki-obs-clickhouse clickhouse-client --query "SELECT run_id, generation_id, table_prefix, published_at, status FROM wiki_obs.publication_log WHERE status='COMMITTED' ORDER BY published_at DESC LIMIT 5"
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
3. Inspect the latest committed generation in `wiki_obs.publication_log` to determine the last restored `published_at` / `end_date`.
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
3. Run schema verification/migration (`make ch-migrate`).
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

### Procedure D: Schema Migration Rollback
If a schema migration fails verification or introduces an application regression:
1. Identify the `backup_tag` recorded in `wiki_obs.schema_migrations` (`status = 'APPLIED'`).
2. Invoke `rollback_clickhouse_migration(ch_client, database='wiki_obs', backup_tag='<tag>')` (via `serving/migrations.py`), which restores `_bak_<tag>_*` tables atomically via `RENAME TABLE` and records `status = 'ROLLED_BACK'` in `schema_migrations`.

---

## 5. Restore Drill Verification Checklist

Execute quarterly (and after any schema or IAM change) against an isolated staging volume:

- [ ] **1. Snapshot / Rebuild Provisioning:** Confirm new EBS volume or fresh ClickHouse instance starts cleanly with `clickhouse-server` healthy (`/ping` returns `Ok`).
- [ ] **2. Schema Version Check:** Verify `wiki_obs.schema_migrations` shows `version = 2`, `status = 'APPLIED'`.
- [ ] **3. Generation Integrity:** Query `wiki_obs.publication_log WHERE status = 'COMMITTED' ORDER BY published_at DESC LIMIT 1` and verify all 5 generation tables (`pub_{g}_gold_pageviews_daily`, `pub_{g}_daily_traffic_summary`, `pub_{g}_gold_hourly_traffic_summary`, `pub_{g}_gold_pageviews_hourly_top`, `pub_{g}_gold_attention_bursts`) exist.
- [ ] **4. Cross-Table Parity Check:** Verify `sum(total_views)` matches across `daily_traffic_summary`, `gold_pageviews_daily`, and `gold_hourly_traffic_summary` for the restored date range, and matches the Gold manifest `row_count`/`total_views`.
- [ ] **5. Least-Privilege Auth & TLS Check:** Connect as `CH_USER=wiki_obs_ro` with `CH_PASSWORD` and `CH_SECURE=true` (TLS port `8443` or TLS proxy); verify `SELECT` succeeds and `INSERT`/`DROP` is rejected.
- [ ] **6. Dashboard Freshness Check:** Open Streamlit dashboard and verify Data Cutoff (UTC), `published_at`, coverage (`available_hours/expected_hours`), and `FINAL` / `PROVISIONAL` badge render without errors.
- [ ] **7. Record Drill Metrics:** Log actual measured RTO and RPO against the Section 2 targets and clean up any temporary staging volumes.
