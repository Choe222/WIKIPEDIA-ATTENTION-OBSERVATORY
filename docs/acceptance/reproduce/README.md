# Reproducing the local acceptance run

Run from the repository root with Docker, the project Python environment and a new working directory. This recipe uses no cloud credentials. The measured images are listed in [images.txt](../images.txt) in the order Spark test, serving test, replay, Kafka and ClickHouse. Sources are mounted read-only from this checkout. The only host port is the dashboard on loopback. Use a fresh Docker network and unused container names. Stop if creation fails.

The adapters in this folder replace HTTP playback and S3 object access with local files. Spark writes a real HadoopCatalog warehouse, and PyIceberg scans the snapshots selected by the production publication functions. This does not test S3 policy enforcement, cloud credentials or distributed deployment.

## Inputs

Build missing images with `make test-local-build replay-build`. Keep the working directory two levels below the repository root. Download once, serially. Use Bash with error checking and verify the source hashes before processing.

```bash
set -euo pipefail
mkdir -p "$PWD/results"
work=$(mktemp -d "$PWD/results/local-XXXXXXXX")
cp docs/acceptance/reproduce/* "$work/"
cd "$work"
mkdir originals
for hour in {00..23}; do
    name=pageviews-20261101-${hour}0000.gz
    curl --retry 2 --max-time 300 -fsS "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/$name" -o "originals/$name"
    gzip -t "originals/$name"
    sleep 1
done
sha256sum -c ../../docs/acceptance/source.sha256
PYTHONPATH=../.. ../../.venv/bin/python prepare.py >prepare.log
docker network create wiki-accept-1212
docker run -d --rm --name wiki-accept-ch --network wiki-accept-1212 --network-alias clickhouse \
    -e CLICKHOUSE_DB=wiki_obs -e CLICKHOUSE_USER=wiki_obs -e CLICKHOUSE_PASSWORD= \
    -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.8-alpine
spark_trial() {
    bash pilot.sh -e "PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory $1 --conf spark.ui.enabled=false --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=3 pyspark-shell" \
        wiki-obs-spark-test:0.1 python3 "${@:2}"
}
serve_trial() {
    bash pilot.sh --entrypoint python wiki-obs-serving-test:0.1 "$@"
}
```

## Streaming trial

The real elapsed input stages take several minutes. Run the following in the same shell. The observer reads broker high watermarks and only counts Spark offsets whose batch has a durable commit file. The first hour warms the engine. The measured run used an unlimited cap for the warm-up sample. The supplied recipe uses a cap above every sample size to label all three subsets explicitly.

```bash
docker run -d --rm --network wiki-accept-1212 --network-alias kafka --name wiki-accept-kafka \
    -e KAFKA_HEAP_OPTS="-Xms128m -Xmx320m" -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_NUM_PARTITIONS=2 apache/kafka:3.8.0
replay_trial() {
    bash pilot.sh --entrypoint python wiki-obs-replay:0.1 broker.py "$@"
}
replay_trial 0
replay_trial observe >lag.jsonl &
observer=$!
bash pilot.sh --name wiki-accept-stream \
    -e 'PYSPARK_SUBMIT_ARGS=--master local[2] --driver-memory 1152m --conf spark.ui.enabled=false --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=3 pyspark-shell' \
    wiki-obs-spark-test:0.1 python3 stream.py >stream.log 2>&1 &
for completed in 1 2 3; do
    if (( completed > 1 )); then replay_trial "$((completed-1))"; fi
    timeout 900 bash -c 'until grep -qs "\"complete_hours\": $1" stream/latest.json && tail -1 lag.jsonl | grep -q "\"lag\": 0}"; do sleep 3; done' _ "$completed"
    serve_trial publish.py stream
done
touch stop-observer
wait "$observer"
docker stop wiki-accept-stream wiki-accept-kafka
spark_trial 1152m parity.py
```

Run `python3 measure.py` in the working directory using Python 3.10+ with Matplotlib to regenerate the chart. The two stages use different real subsets and one trial each. A tailing observer may see the final zero up to one polling interval after the commit.

## Batch trial and UI

```bash
spark_trial 1450m batch.py silver
spark_trial 1450m batch.py gold
serve_trial publish.py batch
serve_trial e01.py raw
serve_trial e01.py compare
bash pilot.sh --name wiki-accept-ui -p 127.0.0.1:18501:8501 \
    -e STREAMLIT_BROWSER_GATHER_USAGE_STATS=false --entrypoint streamlit \
    wiki-obs-serving-test:0.1 run /src/serving/dashboard.py --server.headless true
```

Visit http://127.0.0.1:18501 and follow the [demo guide](../../setup-and-operations.md). For successive replay screenshots, start the UI in a second terminal before the first publication and refresh after each publisher call. The optional capture helper uses Playwright Core and Chrome at `/opt/google/chrome/chrome`. Run `node capture.cjs stream1`, `node capture.cjs stream2`, `node capture.cjs archive` or `node capture.cjs batch` from the working directory.

Stop the UI with Ctrl+C. Stop only the trial containers you started. On an interrupted run also stop the observer with `touch stop-observer` and stop the stream and broker if active. Run `docker stop wiki-accept-ch` then `docker network rm wiki-accept-1212`. The run directory retains the input files, snapshots, measurements and checksums. Do not reuse it for a different source version.
