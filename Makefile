-include .env

REPLAY_IMG   := wiki-obs-replay:0.1
STREAM_NET   := wiki-obs-stream

SPARK_IMG        := wiki-obs-spark:0.1
SPARK_DRIVER_MEM ?= 2g

INGEST_IMG   := wiki-obs-ingest:0.1
BUCKET       ?=
AWS_REGION   ?= ap-southeast-2
DOMAINS      ?= en,en.m,vi,vi.m

CONTAINER_RT ?= docker
AWS_CLI_VER  := 2.43.2
TF_VER       := 1.17.3

AWS_IMG      := docker.io/amazon/aws-cli:$(AWS_CLI_VER)
TF_IMG       := docker.io/hashicorp/terraform:$(TF_VER)

AWS_DIR      := $(HOME)/.aws
AWS_PROFILE  ?= wiki-obs
STACK        ?= bootstrap
USER_FLAGS   := -u $(shell id -u):$(shell id -g) -e HOME=/tmp
BACKEND_CFG  := $(if $(wildcard infra/$(STACK)/backend.hcl),-backend-config=backend.hcl,)

TF_RUN = $(CONTAINER_RT) run --rm -it $(USER_FLAGS) \
	-v $(AWS_DIR):/tmp/.aws:ro \
	-v $(CURDIR)/infra/$(STACK):/workspace \
	-w /workspace \
	-e AWS_PROFILE=$(AWS_PROFILE) \
	-e AWS_SDK_LOAD_CONFIG=1 \
	$(TF_IMG)

.PHONY: aws-configure aws-whoami aws-s3-ls aws-audit \
        tf-init tf-fmt tf-validate tf-plan tf-apply tf-destroy ingest-build ingest-run \
        spark-build spark-silver spark-gold stream-up stream-down replay-build replay-run spark-stream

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
	$(CONTAINER_RT) run --rm $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		-e AWS_PROFILE=$(AWS_PROFILE) \
		-e AWS_SDK_LOAD_CONFIG=1 \
		$(INGEST_IMG) \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--domains $(DOMAINS) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-build:
	$(CONTAINER_RT) build \
		--build-arg UID=$(shell id -u) \
		--build-arg GID=$(shell id -g) \
		-t $(SPARK_IMG) ./processing/spark

spark-silver:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) \
		-v $(AWS_DIR):/home/appuser/.aws:ro \
		-e AWS_PROFILE=$(AWS_PROFILE) \
		-e AWS_SDK_LOAD_CONFIG=1 \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "local[2]" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		/opt/spark/work-dir/jobs/silver_pageviews.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-gold:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START_DATE)" || (echo "ERROR: START_DATE is required (e.g. START_DATE=2026-11-01)" >&2; exit 1)
	@test -n "$(END_DATE)" || (echo "ERROR: END_DATE is required (e.g. END_DATE=2026-11-01)" >&2; exit 1)
	$(CONTAINER_RT) run --rm -u $(shell id -u):$(shell id -g) \
		-v $(AWS_DIR):/home/appuser/.aws:ro \
		-e AWS_PROFILE=$(AWS_PROFILE) \
		-e AWS_SDK_LOAD_CONFIG=1 \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "local[2]" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		/opt/spark/work-dir/jobs/gold_attention_metrics.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start-date $(START_DATE) \
		--end-date $(END_DATE) \
		$(EXTRA_ARGS)

stream-up:
	$(CONTAINER_RT) compose -f streaming/docker-compose.yml up -d

stream-down:
	$(CONTAINER_RT) compose -f streaming/docker-compose.yml down -v

replay-build:
	$(CONTAINER_RT) build -t $(REPLAY_IMG) ./streaming

replay-run:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	@test -n "$(START)" || (echo "ERROR: START is required (e.g. START=2026-11-01T00)" >&2; exit 1)
	@test -n "$(END)" || (echo "ERROR: END is required (e.g. END=2026-11-01T00)" >&2; exit 1)
	$(CONTAINER_RT) run --rm --network $(STREAM_NET) $(USER_FLAGS) \
		-v $(AWS_DIR):/tmp/.aws:ro \
		-e AWS_PROFILE=$(AWS_PROFILE) \
		-e AWS_SDK_LOAD_CONFIG=1 \
		$(REPLAY_IMG) \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		--start $(START) \
		--end $(END) \
		$(EXTRA_ARGS)

spark-stream:
	@test -n "$(BUCKET)" || (echo "ERROR: BUCKET is not set. Define BUCKET in .env or pass BUCKET=..." >&2; exit 1)
	$(CONTAINER_RT) run --rm --name wiki-obs-spark-stream --network $(STREAM_NET) -u $(shell id -u):$(shell id -g) \
		-v $(AWS_DIR):/home/appuser/.aws:ro \
		-e AWS_PROFILE=$(AWS_PROFILE) \
		-e AWS_SDK_LOAD_CONFIG=1 \
		$(SPARK_IMG) \
		/opt/spark/bin/spark-submit \
		--master "local[2]" \
		--driver-memory $(SPARK_DRIVER_MEM) \
		/opt/spark/work-dir/jobs/stream_pageviews.py \
		--bucket $(BUCKET) \
		--region $(AWS_REGION) \
		$(EXTRA_ARGS)
