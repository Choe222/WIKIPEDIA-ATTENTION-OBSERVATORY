-include .env

SERVING_IMG  := wiki-obs-serving:0.1
SERVING_NET  := wiki-obs-serving

REPLAY_IMG   := wiki-obs-replay:0.1
STREAM_NET   := wiki-obs-stream

SPARK_IMG          := wiki-obs-spark:0.1
SPARK_MASTER       ?= local[16]
SPARK_DRIVER_MEM   ?= 44g
SPARK_STREAM_MEM   ?= 32g
SHUFFLE_PARTITIONS ?= 64
WORKERS            ?= 4

INGEST_IMG       := wiki-obs-ingest:0.1
BUCKET           ?=
AWS_REGION       ?= ap-southeast-2
DOMAINS          ?= en,en.m,vi,vi.m
CATALOG_TYPE     ?= hadoop
WAREHOUSE_PREFIX ?= iceberg-warehouse

CONTAINER_RT ?= docker
PYTHON_BIN   ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
AWS_CLI_VER  := 2.43.2
TF_VER       := 1.17.3

AWS_IMG      := docker.io/amazon/aws-cli:$(AWS_CLI_VER)
TF_IMG       := docker.io/hashicorp/terraform:$(TF_VER)

AWS_DIR      := $(HOME)/.aws
AWS_PROFILE  ?= wiki-obs
STACK        ?= bootstrap
USER_FLAGS            := -u $(shell id -u):$(shell id -g) -e HOME=/tmp
AWS_MOUNT_FLAGS       := $(if $(wildcard $(AWS_DIR)),-v $(AWS_DIR):/tmp/.aws:ro -e AWS_PROFILE=$(AWS_PROFILE) -e AWS_SDK_LOAD_CONFIG=1,)
SPARK_AWS_MOUNT_FLAGS := $(if $(wildcard $(AWS_DIR)),-v $(AWS_DIR):/home/appuser/.aws:ro -e AWS_PROFILE=$(AWS_PROFILE) -e AWS_SDK_LOAD_CONFIG=1,)
BACKEND_CFG           := $(if $(wildcard infra/$(STACK)/backend.hcl),-backend-config=backend.hcl,)

TF_RUN = $(CONTAINER_RT) run --rm -it $(USER_FLAGS) \
	-v $(AWS_DIR):/tmp/.aws:ro \
	-v $(CURDIR)/infra/$(STACK):/workspace \
	-w /workspace \
	-e AWS_PROFILE=$(AWS_PROFILE) \
	-e AWS_SDK_LOAD_CONFIG=1 \
	$(TF_IMG)

.PHONY: aws-configure aws-whoami aws-s3-ls aws-audit \
        tf-init tf-fmt tf-validate tf-plan tf-apply tf-destroy ingest-build ingest-run \
        spark-build spark-silver spark-gold spark-maintenance spark-bench-layout spark-verify-stream \
        stream-up stream-down stream-reset replay-build replay-run spark-stream \
        serving-build serving-up serving-down serving-reset serving-load serving-bench serving-ui \
        hourly-emr hourly-local ch-migrate pull-results test test-local test-local-build \
        cloud-preflight stream-emr-start stream-emr-status stream-emr-stop experiment-plan

aws-configure:
	mkdir -p $(AWS_DIR) && chmod 700 $(AWS_DIR)
	$(CONTAINER_RT) run --rm -it $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws \
		$(AWS_IMG) configure --profile $(AWS_PROFILE)
	chmod 600 $(AWS_DIR)/credentials $(AWS_DIR)/config

aws-whoami:
	$(CONTAINER_RT) run --rm $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		$(AWS_IMG) sts get-caller-identity --profile $(AWS_PROFILE)

aws-s3-ls:
	$(CONTAINER_RT) run --rm $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		$(AWS_IMG) s3 ls --profile $(AWS_PROFILE)

aws-audit:
	$(CONTAINER_RT) run --rm $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		$(AWS_IMG) ec2 describe-instances --region ap-southeast-2 --profile $(AWS_PROFILE) \
		--filters Name=instance-state-name,Values=pending,running,stopping,stopped \
		--query 'Reservations[].Instances[].[InstanceId,InstanceType,State.Name,Tags[?Key==`Project`].Value|[0]]' --output table
	$(CONTAINER_RT) run --rm $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		$(AWS_IMG) ec2 describe-volumes --region ap-southeast-2 --profile $(AWS_PROFILE) \
		--query 'Volumes[].[VolumeId,Size,State,VolumeType]' --output table

tf-init:
	$(TF_RUN) init $(BACKEND_CFG)

tf-fmt:
	$(TF_RUN) fmt -recursive

tf-validate:
	$(TF_RUN) validate

tf-plan:
	$(TF_RUN) plan

tf-apply:
	$(TF_RUN) apply

tf-destroy:
	$(TF_RUN) destroy

ingest-build:
	$(CONTAINER_RT) build -t $(INGEST_IMG) ./ingestion

ingest-run:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm $(USER_FLAGS) $(AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm --network $(STREAM_NET) $(USER_FLAGS) $(AWS_MOUNT_FLAGS) \
		$(REPLAY_IMG) \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-stream:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	$(CONTAINER_RT) run --rm --name wiki-obs-spark-stream --network $(STREAM_NET) -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) $(AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm --network $(SERVING_NET) $(USER_FLAGS) $(AWS_MOUNT_FLAGS) \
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

pull-results:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@mkdir -p results
	$(CONTAINER_RT) run --rm $(USER_FLAGS) $(AWS_MOUNT_FLAGS) \
		-v "$(CURDIR)/results:/results" \
		$(AWS_IMG) \
		s3 sync "s3://$(BUCKET)/experiments/" /results \
		--region $(AWS_REGION)

spark-bench-layout:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required (e.g. START_DATE=2026-11-01)" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required (e.g. END_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) $(SPARK_AWS_MOUNT_FLAGS) \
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

EMR_WAREHOUSE_PREFIX ?= iceberg-warehouse-glue

hourly-emr:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	@test -n "$(APP_ID)" || (echo "ERROR: APP_ID is required for hourly-emr (refusing to fall back to local Spark)" >&2; exit 1)
	@test -n "$(EXECUTION_ROLE_ARN)" || (echo "ERROR: EXECUTION_ROLE_ARN is required for hourly-emr" >&2; exit 1)
	EXECUTION_BACKEND=emr_serverless \
	CATALOG_TYPE=glue \
	WAREHOUSE_PREFIX="$(EMR_WAREHOUSE_PREFIX)" \
	BUCKET="$(BUCKET)" \
	AWS_REGION="$(AWS_REGION)" \
	APP_ID="$(APP_ID)" \
	EXECUTION_ROLE_ARN="$(EXECUTION_ROLE_ARN)" \
	bash scripts/run_hourly_pipeline.sh $(EXTRA_ARGS)

hourly-local:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required (set in local .env or pass BUCKET=...)" >&2; exit 1)
	EXECUTION_BACKEND=local_spark \
	CATALOG_TYPE="$(CATALOG_TYPE)" \
	WAREHOUSE_PREFIX="$(WAREHOUSE_PREFIX)" \
	BUCKET="$(BUCKET)" \
	AWS_REGION="$(AWS_REGION)" \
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
	pytest -v tests/

test-local-build:
	bash scripts/run_local_tests.sh --rebuild --build-only

test-local:
	bash scripts/run_local_tests.sh

cloud-preflight:
	$(PYTHON_BIN) scripts/cloud_preflight.py $(EXTRA_ARGS)

stream-emr-start:
	@test -n "$(SESSION_ID)" || (echo "ERROR: SESSION_ID is required" >&2; exit 1)
	@test -n "$(CHECKPOINT_NAME)" || (echo "ERROR: CHECKPOINT_NAME is required" >&2; exit 1)
	@test -n "$(TOPIC)" || (echo "ERROR: TOPIC is required" >&2; exit 1)
	@test -n "$(BOOTSTRAP_SERVERS)" || (echo "ERROR: BOOTSTRAP_SERVERS is required" >&2; exit 1)
	@test -n "$(DEADLINE_MINUTES)" || (echo "ERROR: DEADLINE_MINUTES is required" >&2; exit 1)
	@test -n "$(MAX_COMPUTE_USD)" || (echo "ERROR: MAX_COMPUTE_USD is required" >&2; exit 1)
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required" >&2; exit 1)
	@test -n "$(APP_ID)" || (echo "ERROR: APP_ID is required" >&2; exit 1)
	@test -n "$(EXECUTION_ROLE_ARN)" || (echo "ERROR: EXECUTION_ROLE_ARN is required" >&2; exit 1)
	$(PYTHON_BIN) scripts/stream_emr_controller.py start \
		--session-id "$(SESSION_ID)" \
		--checkpoint-name "$(CHECKPOINT_NAME)" \
		--topic "$(TOPIC)" \
		--bootstrap-servers "$(BOOTSTRAP_SERVERS)" \
		--deadline-minutes "$(DEADLINE_MINUTES)" \
		--max-compute-usd "$(MAX_COMPUTE_USD)" \
		--bucket "$(BUCKET)" \
		--region "$(AWS_REGION)" \
		--profile "$(AWS_PROFILE)" \
		--app-id "$(APP_ID)" \
		--execution-role-arn "$(EXECUTION_ROLE_ARN)" \
		--warehouse-prefix "$(EMR_WAREHOUSE_PREFIX)" \
		$(EXTRA_ARGS)

stream-emr-status:
	@test -n "$(SESSION_ID)" || (echo "ERROR: SESSION_ID is required" >&2; exit 1)
	$(PYTHON_BIN) scripts/stream_emr_controller.py status \
		--session-id "$(SESSION_ID)" \
		--region "$(AWS_REGION)" \
		--profile "$(AWS_PROFILE)" \
		$(EXTRA_ARGS)

stream-emr-stop:
	@test -n "$(SESSION_ID)" || (echo "ERROR: SESSION_ID is required" >&2; exit 1)
	$(PYTHON_BIN) scripts/stream_emr_controller.py stop \
		--session-id "$(SESSION_ID)" \
		--region "$(AWS_REGION)" \
		--profile "$(AWS_PROFILE)" \
		$(EXTRA_ARGS)

experiment-plan:
	@test -n "$(BUDGET_USD)" || (echo "ERROR: BUDGET_USD is required (never auto-assumed)" >&2; exit 1)
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is required" >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required" >&2; exit 1)
	$(PYTHON_BIN) scripts/experiment_plan.py \
		--budget-usd "$(BUDGET_USD)" \
		--bucket "$(BUCKET)" \
		--start-date "$(START_DATE)" \
		--end-date "$(END_DATE)" \
		$(EXTRA_ARGS)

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

plot-charts:
	@test -n "$(RESULTS_DIR)" || (echo "ERROR: RESULTS_DIR is required" >&2; exit 1)
	$(PYTHON_BIN) scripts/plot_experiment_charts.py \
		--results-dir "$(RESULTS_DIR)" \
		--out-dir "$(or $(OUT_DIR),$(RESULTS_DIR)/charts)" \
		$(EXTRA_ARGS)

stream-emr-bench:
	$(PYTHON_BIN) scripts/run_emr_stream_experiments.py $(EXTRA_ARGS)
