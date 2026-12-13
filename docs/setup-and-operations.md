# Setup and demonstration

## Local configuration

Copy [the template](../.env.example) to `.env` if you need local overrides. Make reads this file automatically. For standalone scripts export the relevant variables in your shell. Keep the actual values, credentials and billing records on your machine.

- Set `SPARK_MASTER`, `SPARK_DRIVER_MEM` and `SPARK_STREAM_MEM` for the available CPU and RAM. The local defaults use two threads and 2 GiB per driver. The cluster specifications below describe the experiment.
- Set `BUDGET_USD` to a positive amount for the AWS one-shot runner. Its compute allocation defaults to 80% of that budget. Set `MAX_COMPUTE_USD` to override it.
- For optional AWS monthly alerts set `enable_budget_alert`, `budget_limit_usd` and `budget_alert_email` in your local Terraform variables.
- The Linode `cost` command accepts `--bucket` and `--budget-usd` or the exported `BUCKET` and `BUDGET_USD` variables. It compares an estimate against the chosen budget. Supply the cluster hourly rate and elapsed hours if no state file is available. This check does not enforce a provider billing limit or stop active instances.

## 1. Local tests and replay

Use Linux, Bash, Git, Python 3.10+, Docker, curl and gzip. From the repository root, prepare the host environment and test containers.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r ingestion/requirements.txt pytest matplotlib
make test-local-build replay-build
make test-local
```

Follow the [one-day reproduction guide](acceptance/reproduce/README.md) for the download, batch, Kafka replay, ClickHouse publication and UI. This example uses local files and Docker. Compare it with the [saved local observations](acceptance/README.md). The isolated UI listens at http://127.0.0.1:18501.

1. Choose **Historical batch**. Pick an available UTC day and language. Inspect daily traffic, top pages, long-tail concentration and edition comparison. A one-day rebuild lacks the 24 prior observations for burst detection.
2. Choose **Streaming replay**. Refresh after a publication. Read the subset label and distinguish the historical cutoff from the wall-clock publication time. For the recorded run, the two-hour total is 31,541 and the three-hour total is 540,970. Check both language totals against the manifest-pinned batch comparison.
3. Choose **Historical burst examples**. Select Vietnamese and the 12 November 05:00 UTC observation. Change to English to inspect a recurring case. The examples are saved k3s output and cannot change replay totals.
4. Show the [backend failure capture](acceptance/rejected.png) and explain why an unavailable endpoint is different from zero traffic.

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

The phases build images, ingest and aggregate data, benchmark batch workloads, test replay and recovery, then publish to ClickHouse. Inspect the dashboard through an SSH tunnel to port 8501. Save the run configuration, manifests, query outputs, logs and screenshots from `results/$RUN_ID/` outside the cluster. Verify the copies before cleanup. See [benchmark results](experiments-and-benchmarks.md) for the expected measurements.

### Release resources

After success or failure, verify the instance IDs in the state file and all instances tagged `wiki-obs-k3s`. The deletion command targets both sets. If any belong to another project, remove only this run’s resources through the provider console. Otherwise, run the following on the administration machine.

```bash
.venv/bin/python scripts/linode_k3s_cluster.py down
.venv/bin/python scripts/linode_k3s_cluster.py status
```

Check remaining resources and storage charges independently. The bucket and retained checkpoints have their own lifecycle. See [serving and stream recovery](../infra/runbooks/serving_durability_and_recovery.md) for empty ClickHouse rebuild (`--verify-active-generation`, `--reconcile-pins`) and Kafka PVC pod-replacement or pre-publication verified fresh-session recovery (Procedure E).

## 3. Reference versions

| Component | Pinned Version | Artifact |
| :--- | :--- | :--- |
| Apache Spark | `3.5.3` (`apache/spark:3.5.3-python3`) | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Apache Iceberg Runtime | `1.7.1` (`iceberg-spark-runtime-3.5_2.12`) | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Hadoop AWS / AWS SDK | `3.3.4` / `1.12.262` | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Spark Kafka Connector | `3.5.3` / `kafka-clients-3.4.1` | [processing/spark/Dockerfile](../processing/spark/Dockerfile) |
| Apache Kafka | `apache/kafka:3.8.0` (KRaft) | [infra/k8s/kafka.yaml](../infra/k8s/kafka.yaml) |
| ClickHouse | `clickhouse/clickhouse-server:24.8-alpine` | [infra/k8s/clickhouse.yaml](../infra/k8s/clickhouse.yaml) |
| Kubernetes Distribution | `k3s v1.37.3+k3s1` (Linode) / `v1.31.4` | [scripts/linode_k3s_cluster.py](../scripts/linode_k3s_cluster.py) |
| Python Serving / Replay | `python:3.12-slim` | [serving/Dockerfile](../serving/Dockerfile), [streaming/Dockerfile](../streaming/Dockerfile) |
