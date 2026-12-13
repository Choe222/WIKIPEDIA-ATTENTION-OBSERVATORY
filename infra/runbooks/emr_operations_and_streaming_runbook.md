# EMR Serverless, Streaming Lifecycle, Preflight & Recovery Runbook

> **Scope note:** Code, Terraform definitions, offline preflight, and local integration tests are implemented and verified locally. Any live AWS command below requires explicit user budget approval and a completed preflight (`C0`).

## 1. Prerequisites & Setup

### 1.1 Local Verification Environment
- Host Python environment: `.venv/bin/python`
- Local container images:
  - `make ingest-build spark-build replay-build serving-build`
  - `make test-local-build` (builds `wiki-obs-spark-test:0.1` and `wiki-obs-serving-test:0.1`)
- Run full isolated local gate (zero AWS credentials mounted):
  - `bash scripts/run_local_tests.sh --report-json results/local-acceptance.json`

### 1.2 Terraform Stack (`infra/emr/`)
- Batch and streaming EMR Serverless applications are separated (`infra/emr/main.tf` and `infra/emr/streaming.tf`).
- Neither application pre-provisions `initial_capacity` workers; both enforce explicit `maximum_capacity` ceilings (`batch_max_vcpu = 20`, `batch_max_memory = "80 GB"`, `stream_max_vcpu = 20`, `stream_max_memory = "80 GB"` defaults in `infra/emr/main.tf`).
- Release & architecture: `emr-7.8.0` (`PINNED_EMR_RELEASE`), `ARM64` (configurable via `var.emr_architecture`).
- Private Kafka security groups & optional S3 Gateway VPC endpoint are defined in `infra/emr/streaming.tf`; IAM trust/policy templates and VPC dependency matrix are documented in `infra/iam/least_privilege_policies.md`.
- Validate Terraform without creating resources:
  ```bash
  docker run --rm -v "$(pwd)/infra/emr:/work" -w /work hashicorp/terraform:1.17.3 fmt -check -diff
  docker run --rm -v "$(pwd)/infra/emr:/work" -w /work hashicorp/terraform:1.17.3 validate
  ```

### 1.3 Immutable EMR Artifact Bundling (`scripts/emr_artifacts.py`)
- Packages `silver_pageviews.py`, `gold_attention_metrics.py`, `stream_pageviews.py`, `verify_streaming_recovery.py`, and `iceberg_maintenance.py` with `processing/common` under a SHA-256 content digest key before remote EMR Serverless submission.
- Streaming jobs pin `PINNED_STREAMING_JARS` (`spark-sql-kafka-0-10_2.12:3.5.3`, `kafka-clients:3.5.2`, `spark-token-provider-kafka-0-10_2.12:3.5.3`, `commons-pool2:2.11.1`) via `build_streaming_spark_submit_params`.

---

## 2. Offline & Cloud Preflight (`C0`)

Run offline validation before any AWS API calls:
```bash
make cloud-preflight
```
`scripts/cloud_preflight.py` verifies Terraform formatting/validation, pinned EMR release and JAR coordinates, `docker-compose.cloud.yml`, private Kafka security group rules, and secret-free configuration.

Once the user explicitly approves a cloud budget `B`:
```bash
make experiment-plan BUDGET_USD=<approved_B> BUCKET=<s3_bucket> START_DATE=<YYYY-MM-DD> END_DATE=<YYYY-MM-DD>
```
- `scripts/experiment_plan.py` reserves 20% contingency (`0.80 * B` cap across planned stages), outputs conservative upper-bound estimates for `C1`–`C5` (including streaming session duration, worker shape, and ClickHouse/EC2 overhead), and sets `approved_to_run: false` if planned spend exceeds the usable cap.
- Do **not** proceed to live AWS `run_live_aws_checks` or job submission unless `approved_to_run` is `true` and user approval is recorded.

---

## 3. ClickHouse Schema Migration & Rollback (`serving/migrations.py`)

### 3.1 Batch Serving Schema Migration & Rollback
- Forward schema check & additive migration:
  ```bash
  .venv/bin/python serving/migrations.py migrate --database wiki_obs
  ```
- Prior table state is recorded with `backup_tag` in `wiki_obs.schema_migrations`.
- Rollback using the recorded `backup_tag`:
  ```bash
  .venv/bin/python serving/migrations.py rollback --database wiki_obs --backup-tag <backup_tag>
  ```
- Future schema versions and incompatible column types are rejected before any mutation occurs.

### 3.2 Stream Serving Enablement & Rollback
- Stream serving uses separate ClickHouse tables (`stream_hourly_traffic_summary`, `stream_pageviews_hourly_top`, `stream_publication_log`) initialized idempotently via `ensure_stream_serving_schema`.
- Isolated generations write into `stream_pub_{gen_token}_*` tables and commit `stream_publication_log` (`status = 'COMMITTED'`) last; batch `pub_*` generations and historical tables are never mutated or dropped.
- Disable stream serving mode cleanly without touching historical batch data:
  - Call `rollback_stream_serving_mode(ch_client, database="wiki_obs", reason="<incident_reason>")` in `serving/migrations.py`, which appends a `status = 'DISABLED'` marker to `stream_publication_log`. `resolve_active_stream_generation` immediately returns `None` and the Streamlit dashboard stays clean in `Historical batch` mode.

---

## 4. Streaming EMR Lifecycle (`start` / `status` / `stop`)

Controlled exclusively through `scripts/stream_emr_controller.py` (never submit un-tracked ad-hoc streaming jobs):

- **Start a bounded streaming session:**
  ```bash
  make stream-emr-start \
    SESSION_ID=<session_id> \
    BUCKET=<s3_bucket> \
    APP_ID=<emr_stream_app_id> \
    ROLE_ARN=<emr_stream_exec_role_arn> \
    BUDGET_USD=<approved_B> \
    DEADLINE_MINUTES=15
  ```
  Execution sequence enforced by `start_streaming_session`:
  1. Acquires single-coordinator S3 lease (`S3LeaseManager`) and starts `LeaseHeartbeat`.
  2. Runs `reconcile_sessions` / `reconcile_active_jobs` in `scripts/cost_ledger.py` before any new submission.
  3. Reserves upper-bound streaming cap in `results/budget_ledger.json` **before** calling AWS.
  4. Persists session metadata locally and registers the independent EventBridge Scheduler deadline watchdog (`infra/emr/watchdog.tf` -> `infra/emr/lambda/cancel_emr_job.py`) **before** `start_job_run`.
  5. Submits EMR Serverless streaming run with idempotent `clientToken` and `session_id` / `project` / `run_id` / `owner` / `expires_at` tags; persists `job_run_id` immediately upon response.

- **Inspect session & reconcile active runs:**
  ```bash
  make stream-emr-status SESSION_ID=<session_id> BUCKET=<s3_bucket>
  ```

- **Graceful stop & billing teardown:**
  ```bash
  make stream-emr-stop SESSION_ID=<session_id> BUCKET=<s3_bucket>
  ```
  - Cancels active `job_run_id` (or discovers via `session_id`/`client_token` tags if `job_run_id` was not persisted before crash), polls until terminal state (`CANCELLED` / `SUCCESS` / `FAILED`), stops the idle EMR application if requested, deletes the EventBridge watchdog schedule, updates ledger spend (keeping `unknown_spend` reservations intact if billing/describe calls fail), and preserves original exit failure codes on error.

---

## 5. Independent Deadline Watchdog & Orphan Handling

- EMR Serverless streaming jobs have no built-in EMR execution timeout (`AWS EMR Serverless docs`).
- `infra/emr/lambda/cancel_emr_job.py` (`cancel_matching_runs`) is bound to `infra/emr/watchdog.tf`:
  - Triggered independently by EventBridge Scheduler at `deadline_at`.
  - **Never** calls `start_job_run`.
  - Cancels either the explicit `job_run_id` if present or scans active states (`SUBMITTED`, `PENDING`, `SCHEDULED`, `RUNNING`) matching `job_name`, tag `session_id`, or tag `client_token`.
- Coordinator restart recovery (`scripts/cost_ledger.py` `reconcile_active_jobs`):
  - Discovers active runs matching `find_matching_job_runs`, refuses re-submission past `deadline_at` or on user abort, cancels expired runs, and reconciles ledger state before any new work begins.

---

## 6. Fault Recovery & Reconciliation Verification

### 6.1 Completion-Gated Streaming Reconciliation (`stream_pageviews.py` & `verify_streaming_recovery.py`)
1. Replay producer (`streaming/replay_producer.py`) emits `record_type = "data"` records tagged with `(source_revision, source_version, coverage_scope)` and tracks XOR-folded canonical SHA-256 checksums via `SourceChecksumAccumulator`, then flushes Kafka and emits `record_type = "completion"` (even for zero-row empty hours).
2. `stream_pageviews.py` checkpoints Spark `dropDuplicatesWithinWatermark` micro-batches eagerly (`localCheckpoint(eager=True)`), writes durable events to `lakehouse.streaming.pageview_events`, records `source_completions`, updates `reconcile_journal`, reconciles winning `(source_revision DESC, source_version DESC)` into Silver `lakehouse.silver.pageviews_hourly`, computes stream serving aggregates (`stream_hourly_traffic_summary`, `stream_pageviews_hourly_top`), and writes immutable stream manifests (`SCHEMA_VERSION = 1`).
3. Verify zero missing/duplicate canonical checksums after kill/restart recovery:
   ```bash
   spark-submit processing/spark/jobs/verify_streaming_recovery.py \
     --events-table lakehouse.streaming.pageview_events \
     --silver-table lakehouse.silver.pageviews_hourly \
     --completions-table lakehouse.streaming.source_completions \
     --checkpoint-dir <checkpoint_uri> \
     --start-hour <ISO_UTC> --end-hour <ISO_UTC> \
     --expected-domains en,en.m,vi,vi.m
   ```

### 6.2 Batch Orchestrator Safety (`scripts/hourly_orchestrator.py`)
- Verifies `heartbeat.check()` immediately prior to ClickHouse publication (`serving_load`).
- If S3 lease renewal fails (`LeaseLostError`), aborts before publication with `failed_stage = "lease_lost"`, preventing split-brain ClickHouse pointer commits.

---

## 7. End-of-Session Cleanup & Cost Audit Checklist

Before closing any cloud test session or starting a follow-on experiment:
- [ ] Confirm both Batch and Streaming EMR Serverless applications report 0 `SUBMITTED`/`PENDING`/`SCHEDULED`/`RUNNING` jobs.
- [ ] Confirm EMR Serverless applications are `STOPPED` (`stop_application`).
- [ ] Confirm any ephemeral EC2 Kafka/benchmark runners, unattached EBS volumes, and NAT/Elastic IPs scoped to the session are terminated/deleted (`wiki_obs` / `project` / `run_id` / `owner` / `expires_at` tag audit).
- [ ] Confirm temporary EventBridge Scheduler schedules created by `stream_emr_controller.py` are deleted.
- [ ] Record final job IDs, timestamps, input inventory, Iceberg snapshots, SHA/artifact digests, and estimated vs billed usage in `results/<run_id>/cleanup_report.md` and keep `results/budget_ledger.json` reconciled.
