# Setup and demonstration

## Local configuration

Copy [the template](../.env.example) to `.env` if you need local overrides. Make reads this file automatically. For standalone scripts export the relevant variables in your shell. Keep the actual values, credentials and billing records on your machine.

- Set `SPARK_MASTER`, `SPARK_DRIVER_MEM` and `SPARK_STREAM_MEM` for the available CPU and RAM. The local defaults use two threads and 2 GiB per driver. The cluster specifications below describe the experiment.
- The Linode `cost` command accepts `--bucket` and `--budget-usd` or the exported `BUCKET` and `BUDGET_USD` variables. It compares an estimate against the chosen budget. Supply the cluster hourly rate and elapsed hours if no state file is available. This check does not enforce a provider billing limit or stop active instances.

## 1. Local tests and replay

Use Linux, Bash, Git, Python 3.10+, Docker, curl and gzip. From the repository root, prepare the host environment and test containers.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r ingestion/requirements.txt pytest
make test-local-build replay-build
make test-local
```

Follow the [one-day reproduction guide](acceptance/reproduce/README.md) for the download, batch, Kafka replay, ClickHouse publication and UI. This example uses local files and Docker. Compare it with [sample parity](acceptance/parity.json). The isolated UI listens at http://127.0.0.1:18501.

1. Choose **Historical batch**. Pick an available UTC day and language. Inspect daily traffic, top pages, long-tail concentration and edition comparison. A one-day rebuild lacks the 24 prior observations for burst detection.
2. Choose **Streaming replay**. Refresh after a publication. Read the subset label and distinguish the historical cutoff from the wall-clock publication time. For the recorded run, the two-hour total is 31,541 and the three-hour total is 540,970. Check both language totals against the manifest-pinned batch comparison.
3. Choose **Historical burst examples**. Select Vietnamese and the 12 November 05:00 UTC observation. Change to English to inspect a recurring case. The examples are saved k3s output and cannot change replay totals.
4. Explain why an unavailable endpoint is different from zero traffic.

## 2. Distributed deployment

The [reference run](cloud-final/k8s_nodes_topology.txt) used four Linode hosts in `sg-sin-2` and object storage in `sg-sin-1`. The following commands use paid resources. Check provider pricing, quotas and the cost of cleanup before provisioning. Use an isolated project account or verify that the tag `wiki-obs-k3s` is exclusive to this cluster.

### Provision hosts

On the administration machine set `LINODE_TOKEN_FILE` to a private file containing only the API token and `WIKI_OBS_SSH_CIDR` to the administrator’s allowed source CIDR. The [lifecycle CLI](../scripts/linode_k3s_cluster.py) uses the private key path and reads its corresponding .pub file.

```bash
.venv/bin/python scripts/linode_k3s_cluster.py up --region sg-sin-2 --type g6-standard-6 --workers 3
.venv/bin/python scripts/linode_k3s_cluster.py status
```

Keep the state file on the administration machine. The CLI creates hosts and waits for SSH. Complete these prerequisites before running the experiment.

1. Install Docker on every node. Configure a k3s server on the control host and join three agents over the private network. Use private node addresses for Kubernetes and Spark.
2. From the control host, label the server `wiki-obs/role=server` and each agent `wiki-obs/role=worker` with `kubectl label node`. Check `kubectl get nodes -o wide -L wiki-obs/role`. All four should be Ready.
3. Put the repository on the control host with Bash, Python, curl, jq, kubectl and Docker available. Configure SSH from this host to the agents using `SSH_USER` and `SSH_CLUSTER_KEY`. Set `CONTROL_PRIVATE_IP` to the server’s private address.
4. Set `BUCKET` to the project bucket, `AWS_REGION=sg-sin-1` and `S3_ENDPOINT=https://sg-sin-1.linodeobjects.com`. Export these variables and `S3_ENV_FILE` on the control host. Place the protected Docker environment file at the same absolute path on all nodes. Include scoped S3 credentials, region and endpoint in the file. Keep the infrastructure token on the administration machine.

### Run and collect evidence

On the control host, use a fresh output directory and isolated storage prefixes for a new experiment. The [runner](../scripts/run_cloud_final_acceptance.sh) applies the [Kubernetes manifests](../infra/k8s/) and performs fault injection on the test cluster.

```bash
export RUN_ID="k3s-linode-$(date -u +%Y%m%dT%H%M%SZ)"
export WAREHOUSE_PREFIX="warehouse-${RUN_ID}"
export STREAM_WAREHOUSE_PREFIX="warehouse-stream-${RUN_ID}"
PHASE=all bash scripts/run_cloud_final_acceptance.sh
```

The phases build images, ingest and aggregate data, benchmark batch workloads, test replay and recovery, then publish to ClickHouse. Inspect the dashboard through an SSH tunnel to port 8501. Save the run configuration, manifests, query outputs, logs and screenshots from `results/$RUN_ID/` outside the cluster. Verify the copies before cleanup. See [benchmark results](../reports/report.pdf) for the expected measurements.

### Release resources

After success or failure, verify the instance IDs in the state file and all instances tagged `wiki-obs-k3s`. The deletion command targets both sets. If any belong to another project, remove only this run’s resources through the provider console. Otherwise, run the following on the administration machine.

```bash
.venv/bin/python scripts/linode_k3s_cluster.py down
.venv/bin/python scripts/linode_k3s_cluster.py status
```

Check remaining resources and storage charges independently. The bucket and retained checkpoints have their own lifecycle. See [serving and stream recovery](#recovery) for empty ClickHouse rebuild (`--verify-active-generation`, `--reconcile-pins`) and Kafka PVC pod-replacement or pre-publication verified fresh-session recovery (Procedure E).

## 3. Reference versions

| Component | Pinned Version | Artifact |
| :--- | :--- | :--- |
| Apache Spark | `3.5.3` (`apache/spark:3.5.3-python3`) | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Apache Iceberg Runtime | `1.7.1` (`iceberg-spark-runtime-3.5_2.12`) | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Hadoop AWS / AWS SDK | `3.3.4` / `1.12.262` | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Spark Kafka Connector | `3.5.3` / `kafka-clients-3.4.1` | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Apache Kafka | `apache/kafka:3.8.0` (KRaft) | [infra/k8s/kafka.yaml](../infra/k8s/kafka.yaml) |
| ClickHouse | `clickhouse/clickhouse-server:24.8-alpine` | [infra/k8s/clickhouse.yaml](../infra/k8s/clickhouse.yaml) |
| Kubernetes Distribution | `k3s v1.37.3+k3s1` (Linode) | [scripts/linode_k3s_cluster.py](../scripts/linode_k3s_cluster.py) |
| Python Serving / Replay | `python:3.12-slim` | [serving/Dockerfile](../serving/Dockerfile), [streaming/Dockerfile](../streaming/Dockerfile) |

## Recovery

Preserve the active generation, session and checkpoint before replacing any component. For an empty ClickHouse instance, load the pinned Gold manifest using `make serving-load` with `EXTRA_ARGS="--manifest-uri $MANIFEST_URI --require-manifest"`. Check the generation with `--verify-active-generation` and reconcile retained snapshots with `--reconcile-pins --stream-pins` before maintenance. Compare the recovered results with the manifest before releasing readers.

### Durability Boundaries & Publisher Lease (`600s`)
- **Authoritative durable store:** Raw Wikimedia archives (`s3://{bucket}/raw/pageviews/...`), Iceberg Silver/Gold tables (`s3://{bucket}/{warehouse_prefix}/...`), and immutable Gold/stream manifests (`manifests/gold/{run_id}.json`, `manifests/stream/...`).
- **Derived persistent serving volume:** ClickHouse mounts the persistent `clickhouse-data` PVC (`infra/k8s/clickhouse.yaml`, `strategy.type: Recreate`) and serves immutable `pub_{gen_token}_*` tables committed atomically via `publication_log`. `active_pins.json` and `stream_active_pins.json` protect retained Iceberg snapshots from `iceberg_maintenance.py` expiration; if pin writes fail, pause Iceberg snapshot expiration until `--reconcile-pins --stream-pins` succeeds.
- **Publisher lease assumptions (`lock_ttl_seconds = 600`):** `acquire_publisher_lock` uses a fixed `600s` S3 lease with no background heartbeat renewal. If a writer stalls past `600s`, a successor can reclaim the lock atomically via conditional `IfMatch`, conditional release prevents the stalled writer from deleting the successor's lock, and cutoff-first active-generation ranking prevents an older-cutoff slow writer from superseding a newer cutoff in readers, GC, or pins. However, ClickHouse `INSERT` does not enforce server-side fencing tokens, so multi-week backfills expected to exceed `600s` must serialize externally or raise `lock_ttl_seconds`.

### Recovery Targets (RTO / RPO) & Measured Boundaries

| Failure Scenario | Recovery Path | RPO Target | RTO / Measured Boundary |
| :--- | :--- | :--- | :--- |
| **ClickHouse pod/host restart (`clickhouse-data` PVC intact)** | Restart pod/node with persistent PVC attached; verify `--verify-active-generation` and Streamlit health | **0 minutes** (last committed generation on PVC) | **<= 10 minutes** target |
| **Total ClickHouse volume loss (rebuild from S3)** | Re-initialize ClickHouse (`init.sql`, `init_ro_user.sql.template`, `migrations.py`), reload pinned Gold manifest from Object Storage | **<= 1 hour** (last committed Gold manifest in S3) | **<= 30 minutes** target (7–30 day serving window) |
| **Accidental schema upgrade regression** | Run Procedure D (`rollback_clickhouse_migration`) using `backup_tag` in `wiki_obs.schema_migrations` | **0 minutes** (`_bak_*` tables preserved) | **<= 5 minutes** target |
| **Streaming fault recovery (measured in `E05`)** | See Procedure E below for Kafka PVC vs lost input, Spark S3 checkpoint resume, and pre-publication gate | **0 duplicated keys** on committed runs (`verify_streaming_recovery.py`) | Measured `3/3` PASS for `broker_pvc` (same-node `local-path` PVC only, does **not** prove node-loss HA) and `driver`; **active `worker` failure `0/3` completed** (`LocalCheckpointRDD.compute` block loss on killed executor + no driver auto-restart) |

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
- **Lost Kafka input (unrecoverable PVC / node loss):**
  1. **Preserve previous evidence before recovery:** Snapshot existing `wiki_obs.stream_publication_log` rows, copy `manifests/serving/stream_active_pins.json` and prior `manifests/stream/<old_session>/` manifests, and archive failed broker/Spark logs into an isolated `${INCIDENT_DIR}` directory. Never overwrite prior streaming Iceberg tables, checkpoints, or baseline evidence.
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

Execute quarterly (and after any schema or access-control change) against an isolated staging volume:

- [ ] **1. Snapshot / Rebuild Provisioning:** Confirm new PVC volume or fresh ClickHouse instance starts cleanly with `clickhouse-server` healthy (`/ping` returns `Ok`).
- [ ] **2. Schema Version Check:** Verify `wiki_obs.schema_migrations` shows `version = 2`, `status = 'APPLIED'`.
- [ ] **3. Generation Integrity:** Run `load_clickhouse.py --verify-active-generation` (exit `0` after restore; exit `1` before restore) and capture the active `generation_id` and physical `prefix` it prints (resolved cutoff-first within the active rollback epoch; do **not** run `ORDER BY published_at DESC LIMIT 1`, which picks a delayed older-cutoff row instead of the active generation). Optionally inspect `wiki_obs.publication_log WHERE generation_id = '${ACTIVE_GEN_ID}'`.
- [ ] **4. Cross-Table Parity Check:** Query the physical prefixed tables using `${PREFIX}` returned by `--verify-active-generation` and compare **view totals and row counts separately** for the restored date range:
  - *View totals:* verify `sum(total_views)` matches across `${PREFIX}daily_traffic_summary`, `${PREFIX}gold_pageviews_daily`, and `${PREFIX}gold_hourly_traffic_summary`, and equals the Gold manifest's `tables.pageviews_daily.total_views` / `tables.hourly_traffic_summary.total_views`.
  - *Row counts:* verify `count()` separately per table against the Gold manifest's `tables.<name>.row_count` (`${PREFIX}gold_pageviews_daily`, `${PREFIX}gold_hourly_traffic_summary`, `${PREFIX}gold_pageviews_hourly_top`, and `${PREFIX}gold_attention_bursts`).
- [ ] **5. Least-Privilege Auth & TLS Check:** Connect as `CH_USER=wiki_obs_ro` with `CH_PASSWORD` and `CH_SECURE=true` (TLS port `8443` or TLS proxy); verify `SELECT` succeeds and `INSERT`/`DROP` is rejected.
- [ ] **6. Dashboard Freshness Check:** Open Streamlit dashboard and verify Data Cutoff (UTC), `published_at`, coverage (`available_hours/expected_hours`), and `FINAL` / `PROVISIONAL` badge render without errors.
- [ ] **7. Record Drill Metrics:** Log actual measured RTO and RPO against the Recovery Targets above and clean up any temporary staging volumes.
