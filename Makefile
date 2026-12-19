-include .env

SERVING_IMG  := wiki-obs-serving:0.1
SERVING_NET  := wiki-obs-serving

REPLAY_IMG   := wiki-obs-replay:0.1
STREAM_NET   := wiki-obs-stream

SPARK_IMG          := wiki-obs-spark:0.1
SPARK_MASTER       ?= local[2]
SPARK_DRIVER_MEM   ?= 2g
SPARK_STREAM_MEM   ?= 2g
SHUFFLE_PARTITIONS ?= 64
WORKERS            ?= 4

INGEST_IMG       := wiki-obs-ingest:0.1
BUCKET           ?=
AWS_REGION       ?= sg-sin-1
DOMAINS          ?= en,en.m,vi,vi.m
CATALOG_TYPE     ?= hadoop
WAREHOUSE_PREFIX ?= iceberg-warehouse

CONTAINER_RT ?= docker
PYTHON_BIN   ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
USER_FLAGS            := -u $(shell id -u):$(shell id -g) -e HOME=/tmp
STORAGE_ENV = $(if $(S3_ENV_FILE),--env-file "$(S3_ENV_FILE)",-e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY)$(if $(S3_ENDPOINT), -e S3_ENDPOINT="$(S3_ENDPOINT)" -e AWS_ENDPOINT_URL_S3="$(S3_ENDPOINT)")

# Bare make should be useful even without credentials or Docker.
.DEFAULT_GOAL := help

.PHONY: help test-host ingest-build ingest-run spark-build spark-silver spark-gold spark-maintenance stream-up stream-down stream-reset replay-build replay-run spark-stream serving-build serving-up serving-down serving-reset serving-load serving-bench serving-ui spark-bench-layout spark-verify-stream hourly-local ch-migrate test test-local-build test-local serving-queries serving-sensitivity
help:
	@printf '%s\n' 'make test-host    Run offline tests (see README for dependencies)' \
	  'make test-local   Run Docker integration tests' \
	  'Local demo        docs/acceptance/reproduce/README.md' \
	  'Cloud setup       docs/setup-and-operations.md'

test-host:
	$(PYTHON_BIN) -m pytest -q tests --ignore=tests/test_silver_and_gold_spark.py \
	  --ignore=tests/test_clickhouse_live_integration.py

ingest-build:
	$(CONTAINER_RT) build -f ./ingestion/Dockerfile -t $(INGEST_IMG) .

ingest-run:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm $(USER_FLAGS) $(STORAGE_ENV) \
		$(INGEST_IMG) \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--domains $(DOMAINS) \
		--workers $(WORKERS) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-build:
	$(CONTAINER_RT) build \
		--build-arg UID=$(shell id -u) \
		--build-arg GID=$(shell id -g) \
		-f ./processing/spark/Dockerfile \
		-t $(SPARK_IMG) .

spark-silver:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		--conf spark.sql.shuffle.partitions=$(SHUFFLE_PARTITIONS) \
		/opt/spark/work-dir/jobs/silver_pageviews.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-gold:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required (e.g. START_DATE=2026-11-01)" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required (e.g. END_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		--conf spark.sql.shuffle.partitions=$(SHUFFLE_PARTITIONS) \
		/opt/spark/work-dir/jobs/gold_attention_metrics.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		--start-date $(START_DATE) \
		--end-date $(END_DATE) \
		$(EXTRA_ARGS)

spark-maintenance:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		/opt/spark/work-dir/jobs/iceberg_maintenance.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		$(EXTRA_ARGS)

stream-up:
	$(CONTAINER_RT) compose -f streaming/docker-compose.yml up -d

stream-down:
	$(CONTAINER_RT) compose -f streaming/docker-compose.yml down

stream-reset:
	@test "$(CONFIRM_RESET)" = "YES" || (echo "REFUSED: pass CONFIRM_RESET=YES to destroy Kafka persistent volumes." >&2; exit 1)
	$(CONTAINER_RT) compose -f streaming/docker-compose.yml down -v

replay-build:
	$(CONTAINER_RT) build -f ./streaming/Dockerfile -t $(REPLAY_IMG) .

replay-run:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm --network $(STREAM_NET) $(USER_FLAGS) $(STORAGE_ENV) \
		$(REPLAY_IMG) \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-stream:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	$(CONTAINER_RT) run --rm --name wiki-obs-spark-stream --network $(STREAM_NET) -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_STREAM_MEM) \
		--conf spark.sql.shuffle.partitions=$(SHUFFLE_PARTITIONS) \
		/opt/spark/work-dir/jobs/stream_pageviews.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		--shuffle-partitions $(SHUFFLE_PARTITIONS) \
		$(EXTRA_ARGS)

serving-build:
	$(CONTAINER_RT) build -f ./serving/Dockerfile -t $(SERVING_IMG) .

serving-up:
	$(CONTAINER_RT) compose -f serving/docker-compose.yml up -d

serving-down:
	$(CONTAINER_RT) compose -f serving/docker-compose.yml down

serving-reset:
	@test "$(CONFIRM_RESET)" = "YES" || (echo "REFUSED: pass CONFIRM_RESET=YES to destroy ClickHouse persistent volumes." >&2; exit 1)
	$(CONTAINER_RT) compose -f serving/docker-compose.yml down -v

serving-load:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required (e.g. START_DATE=2026-11-01)" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required (e.g. END_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) $(STORAGE_ENV) \
		$(SERVING_IMG) \
		python load_clickhouse.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		--start-date $(START_DATE) \
		--end-date $(END_DATE) \
		$(EXTRA_ARGS)

serving-bench:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(TARGET_DATE)" || (echo "ERROR: TARGET_DATE is required (e.g. TARGET_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) $(STORAGE_ENV) \
		$(SERVING_IMG) \
		python benchmark_raw_vs_preagg.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--target-date $(TARGET_DATE) \
		$(EXTRA_ARGS)

serving-ui:
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) \
		-p 127.0.0.1:8501:8501 \
		-e CH_HOST=clickhouse \
		$(SERVING_IMG) \
		streamlit run dashboard.py --server.address=0.0.0.0 --server.port=8501

spark-bench-layout:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required (e.g. START_DATE=2026-11-01)" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required (e.g. END_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		--conf spark.sql.shuffle.partitions=$(SHUFFLE_PARTITIONS) \
		/opt/spark/work-dir/jobs/benchmark_storage_layout.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start-date $(START_DATE) \
		--end-date $(END_DATE) \
		$(EXTRA_ARGS)

spark-verify-stream:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(CHECKPOINT_NAME)" || (echo "ERROR: CHECKPOINT_NAME is required (e.g. CHECKPOINT_NAME=smoke-v2)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(STORAGE_ENV) \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "$(SPARK_MASTER)" \
		--driver-memory $(SPARK_STREAM_MEM) \
		/opt/spark/work-dir/jobs/verify_streaming_recovery.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--catalog-type $(CATALOG_TYPE) \
		--warehouse-prefix $(WAREHOUSE_PREFIX) \
		--checkpoint-name $(CHECKPOINT_NAME) \
		$(EXTRA_ARGS)

hourly-local:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	EXECUTION_BACKEND=local_spark \
	CATALOG_TYPE="$(CATALOG_TYPE)" \
	WAREHOUSE_PREFIX="$(WAREHOUSE_PREFIX)" \
	BUCKET="$(BUCKET)" \
	AWS_REGION="$(AWS_REGION)" \
	$(if $(S3_ENDPOINT),S3_ENDPOINT="$(S3_ENDPOINT)") \
	$(if $(S3_ENV_FILE),S3_ENV_FILE="$(S3_ENV_FILE)") \
	bash scripts/run_hourly_pipeline.sh $(EXTRA_ARGS)

ch-migrate:
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) \
		-e CH_HOST="$(or $(CH_HOST),clickhouse)" \
		-e CH_PORT="$(or $(CH_PORT),8123)" \
		-e CH_DB="$(or $(CH_DB),wiki_obs)" \
		-e CH_USER="$(or $(CH_USER),wiki_obs)" \
		-e CH_PASSWORD="$(CH_PASSWORD)" \
		$(SERVING_IMG) \
		python migrations.py --database "$(or $(CH_DB),wiki_obs)" $(EXTRA_ARGS)

test:
	$(PYTHON_BIN) -m pytest -v tests/

test-local-build:
	bash scripts/run_local_tests.sh --rebuild --build-only

test-local:
	bash scripts/run_local_tests.sh

serving-queries:
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required" >&2; exit 1)
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) \
		-e CH_HOST="$(or $(CH_HOST),clickhouse)" \
		-e CH_PORT="$(or $(CH_PORT),8123)" \
		-e CH_DB="$(or $(CH_DB),wiki_obs)" \
		-e CH_USER="$(or $(CH_USER),wiki_obs)" \
		-e CH_PASSWORD="$(CH_PASSWORD)" \
		$(SERVING_IMG) \
		python run_query_suite.py \
		--start-date "$(START_DATE)" \
		--end-date "$(END_DATE)" \
		$(EXTRA_ARGS)

serving-sensitivity:
	$(PYTHON_BIN) serving/analyze_burst_sensitivity.py --fixture-demo $(EXTRA_ARGS)
