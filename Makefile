SHELL := /bin/zsh
PYTHON := $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)

.DEFAULT_GOAL := help

# Pattern / Simulation labs (--profile tools runner)
TOOLS_LABS := \
	lab-02:labs/lab-02-scaling-writes-hotkeys \
	lab-03:labs/lab-03-dealing-with-contention \
	lab-04:labs/lab-04-handling-large-blobs \
	lab-05:labs/lab-05-counting-at-scale \
	lab-06:labs/lab-06-async-fanout-realtime \
	lab-07:labs/lab-07-special-indexes-geo \
	lab-12:labs/lab-12-lakehouse-cdc-compaction \
	lab-13:labs/lab-13-stream-joins-skew \
	lab-14:labs/lab-14-feature-store-sparse-ids \
	lab-15:labs/lab-15-ranking-calibration \
	lab-16:labs/lab-16-online-ml-rollouts \
	lab-17:labs/lab-17-llm-inference-serving \
	lab-18:labs/lab-18-distributed-training-fsdp \
	lab-19:labs/lab-19-acl-rag-safety-agents

# Strict-TDD Microservices & Capstones (--profile test pytest)
TDD_STACKS := \
	lab-08:labs/lab-08-microservices-gateway \
	lab-09:labs/lab-09-durable-workflows-saga \
	lab-10:labs/lab-10-resilience-tracing \
	lab-11:labs/lab-11-coordination-snowflake \
	capstone-01:capstones/capstone-01-url-shortener \
	capstone-02:capstones/capstone-02-media-platform \
	capstone-03:capstones/capstone-03-payment-fraud \
	capstone-04:capstones/capstone-04-recsys-ads \
	capstone-05:capstones/capstone-05-enterprise-ai

.PHONY: help setup lab-00 lab-01 up-lab-01 down-lab-01 verify-all down-all

help:
	@echo "Practical System Design — Lab & Capstone Runner"
	@echo ""
	@echo "Usage:"
	@echo "  make lab-00                   Run Lab 0 capacity CLI locally"
	@echo "  make lab-01                   Spin up Lab 1 Nginx+Postgres+Redis, run demo, tear down"
	@echo "  make lab-02 .. lab-07         Run Phase 1 pattern lab in Docker & tear down"
	@echo "  make lab-08 .. lab-11         Spin up Phase 2 microservice stack, run pytest TDD, tear down"
	@echo "  make lab-12 .. lab-19         Run Data Eng / ML / Frontier AI lab in Docker & tear down"
	@echo "  make capstone-01 .. 05        Spin up Capstone stack, run pytest TDD, tear down"
	@echo "  make up-<name>                Leave a lab/capstone stack running in background (e.g. make up-capstone-01)"
	@echo "  make down-<name>              Tear down a running stack + volumes (e.g. make down-capstone-01)"
	@echo "  make chaos-capstone-01 .. 05  Run SIGKILL chaos outage + recovery suite on Capstones"
	@echo "  make verify-all               Run Labs 0-19 and Capstones 1-5 sequentially"
	@echo "  make down-all                 Tear down every compose stack + volumes"

setup:
	python3 -m venv .venv
	.venv/bin/pip install --upgrade pip
	.venv/bin/pip install -e .

lab-00:
	$(PYTHON) labs/lab-00-capacity-toolkit/run_demo.py

lab-01:
	docker compose -f labs/lab-01-scaling-reads/docker-compose.yml up -d --build
	@trap 'docker compose -f labs/lab-01-scaling-reads/docker-compose.yml down -v' EXIT; \
	sleep 3; \
	$(PYTHON) labs/lab-01-scaling-reads/run_demo.py

up-lab-01:
	docker compose -f labs/lab-01-scaling-reads/docker-compose.yml up -d --build

down-lab-01:
	docker compose -f labs/lab-01-scaling-reads/docker-compose.yml down -v

define TOOLS_TEMPLATE
.PHONY: $(1) up-$(1) down-$(1)
$(1):
	@trap 'docker compose -f $(2)/docker-compose.yml --profile tools down -v' EXIT; \
	docker compose -f $(2)/docker-compose.yml --profile tools run --rm --build runner python run_demo.py

up-$(1):
	docker compose -f $(2)/docker-compose.yml up -d --build

down-$(1):
	docker compose -f $(2)/docker-compose.yml --profile tools down -v
endef

$(foreach item,$(TOOLS_LABS),$(eval $(call TOOLS_TEMPLATE,$(word 1,$(subst :, ,$(item))),$(word 2,$(subst :, ,$(item))))))

define TDD_TEMPLATE
.PHONY: $(1) up-$(1) down-$(1)
$(1):
	docker compose -f $(2)/docker-compose.yml up -d --build
	@trap 'docker compose -f $(2)/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f $(2)/docker-compose.yml --profile test run --rm --build tester pytest -v

up-$(1):
	docker compose -f $(2)/docker-compose.yml up -d --build

down-$(1):
	docker compose -f $(2)/docker-compose.yml --profile test down -v
endef

$(foreach item,$(TDD_STACKS),$(eval $(call TDD_TEMPLATE,$(word 1,$(subst :, ,$(item))),$(word 2,$(subst :, ,$(item))))))

.PHONY: chaos-capstone-01 chaos-capstone-02 chaos-capstone-03 chaos-capstone-04 chaos-capstone-05

chaos-capstone-01:
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml up -d --build
	@trap 'docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test build tester; \
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml kill -s SIGKILL analytics-worker; \
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase outage; \
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml start analytics-worker; \
	docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase recovery

chaos-capstone-02:
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml up -d --build
	@trap 'docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test build tester; \
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml kill -s SIGKILL transcode-worker; \
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase outage; \
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml start transcode-worker; \
	docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase recovery

chaos-capstone-03:
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml up -d --build
	@trap 'docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test build tester; \
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml kill -s SIGKILL outbox-relay; \
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase outage; \
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml start outbox-relay; \
	docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase recovery

chaos-capstone-04:
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml up -d --build
	@trap 'docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test build tester; \
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml kill -s SIGKILL redis; \
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase outage; \
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml start redis; \
	docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase recovery

chaos-capstone-05:
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml up -d --build
	@trap 'docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test down -v' EXIT; \
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test build tester; \
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml kill -s SIGKILL redis; \
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase outage; \
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml start redis; \
	docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py --phase recovery

verify-all: lab-00 lab-01 lab-02 lab-03 lab-04 lab-05 lab-06 lab-07 lab-08 lab-09 lab-10 lab-11 lab-12 lab-13 lab-14 lab-15 lab-16 lab-17 lab-18 lab-19 capstone-01 capstone-02 capstone-03 capstone-04 capstone-05

down-all:
	@for f in labs/*/docker-compose.yml capstones/*/docker-compose.yml; do \
		echo "Tearing down $$f..."; \
		docker compose -f "$$f" --profile tools --profile test down -v >/dev/null 2>&1 || true; \
	done
