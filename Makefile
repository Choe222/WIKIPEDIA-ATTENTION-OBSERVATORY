CONTAINER_RT ?= docker
AWS_CLI_VER  := 2.43.2
TF_VER       := 1.17.3

AWS_IMG      := docker.io/amazon/aws-cli:$(AWS_CLI_VER)
TF_IMG       := docker.io/hashicorp/terraform:$(TF_VER)

AWS_DIR      := $(HOME)/.aws
AWS_PROFILE  ?= wiki-obs
STACK        ?= bootstrap
USER_FLAGS   := -u $(shell id -u):$(shell id -g) -e HOME=/tmp

TF_RUN = $(CONTAINER_RT) run --rm -it $(USER_FLAGS) \
	-v $(AWS_DIR):/tmp/.aws:ro \
	-v $(CURDIR)/infra/$(STACK):/workspace \
	-w /workspace \
	-e AWS_PROFILE=$(AWS_PROFILE) \
	-e AWS_SDK_LOAD_CONFIG=1 \
	$(TF_IMG)

.PHONY: aws-configure aws-whoami aws-s3-ls \
        tf-init tf-fmt tf-validate tf-plan tf-apply tf-destroy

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

tf-init:
	$(TF_RUN) init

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
