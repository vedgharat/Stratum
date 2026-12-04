SHELL := /bin/sh
COMPOSE := docker compose --env-file .env
PYTHON ?= python3
SPARK_WORKERS ?= 1
RAW_DIR ?= data/raw
TRIP_LIMIT ?= 50000
BATCH_ARGS ?=
SYNTHETIC_ROWS ?= 1000
SYNTHETIC_ARGS := --trips-file synthetic_yellow_tripdata_2025-01.parquet --weather-file synthetic_nyc_weather_2025_01.json --source-system synthetic_taxi
SPARK_SUBMIT := $(COMPOSE) --profile core exec -T spark-master /opt/spark/bin/spark-submit

.PHONY: help env build-spark up-core up-streaming up-orchestration up-app up-monitoring up-governance up-bi up-full down logs ps smoke-core batch fetch-data demo-batch demo-iceberg demo-stream test-unit test-integration test-e2e test-fault test-recovery test-full lint clean

help:
	@echo "Stratum Distributed Lakehouse Platform"
	@echo ""
	@echo "Setup & Profiles:"
	@echo "  make env              Copy .env.example to .env if missing"
	@echo "  make build-spark      Build custom Spark + Iceberg + Nessie + S3A image"
	@echo "  make up-core          Start core profile (Postgres, MinIO, Nessie, Spark, Trino)"
	@echo "  make up-streaming     Start core + Kafka KRaft + streaming"
	@echo "  make up-orchestration Start core + Airflow"
	@echo "  make up-app           Start core + FastAPI + React UI"
	@echo "  make up-monitoring    Start core + Prometheus + Grafana"
	@echo "  make up-governance    Start core + OpenMetadata + OpenSearch (needs >=10GB Docker RAM)"
	@echo "  make up-bi            Start core + Apache Superset"
	@echo "  make up-full          Start all platform services (needs >=12GB Docker RAM)"
	@echo "  make down             Stop all containers"
	@echo "  make ps               Show running container status"
	@echo ""
	@echo "Verification & Pipelines:"
	@echo "  make smoke-core       Run Phase 1 Spark <-> Iceberg <-> Nessie <-> MinIO <-> Trino test"
	@echo "  make fetch-data       Download TLC trips, taxi zones and weather"
	@echo "  make batch            Build the Bronze, Silver and Gold taxi tables"
	@echo "  make demo-batch       Generate offline fixtures and run the full taxi batch"
	@echo "  make demo-iceberg     Verify time travel, compaction and Nessie promotion"
	@echo "  make demo-stream      Produce synthetic Kafka events for the running stream"
	@echo "  make test-unit        Run unit test suite"
	@echo "  make test-integration Run integration tests"
	@echo "  make test-e2e         Run end-to-end acceptance tests"
	@echo "  make test-recovery    Test active-write recovery and a fresh-volume restore"
	@echo "  make test-full        Verify integrations on a fresh full Compose project"

env:
	$(PYTHON) scripts/setup_env.py

build-spark: env
	$(COMPOSE) build spark-master spark-worker

up-core: env
	$(COMPOSE) --profile core up -d --wait --scale spark-worker=$(SPARK_WORKERS)

up-streaming: env
	$(COMPOSE) --profile core --profile streaming up -d --wait

up-orchestration: env
	$(COMPOSE) --profile core --profile orchestration up -d --wait

up-app: env
	$(COMPOSE) --profile core --profile application up --build -d --wait

up-monitoring: env
	$(COMPOSE) --profile core --profile monitoring up -d --wait

up-governance: env
	$(COMPOSE) --profile core --profile governance up -d --wait

up-bi: env
	$(COMPOSE) --profile core --profile bi up --build -d --wait
	$(COMPOSE) --profile core --profile bi exec -T superset bash /opt/stratum-bi/seed_dashboard.sh

up-full: env
	$(COMPOSE) --profile full up --build -d --wait
	$(COMPOSE) --profile full exec -T superset bash /opt/stratum-bi/seed_dashboard.sh

down:
	$(COMPOSE) --profile full down

ps:
	$(COMPOSE) --profile full ps

logs:
	$(COMPOSE) --profile full logs -f --tail=100

smoke-core: env
	./scripts/smoke_core.sh

fetch-data:
	$(PYTHON) -m scripts.fetch_sample_data --raw-dir "$(RAW_DIR)"

batch: env
	$(SPARK_SUBMIT) /opt/stratum/processing/batch_pipeline.py --raw-dir "$(RAW_DIR)" --limit-rows "$(TRIP_LIMIT)" $(BATCH_ARGS)

demo-batch: env
	$(PYTHON) -m scripts.fetch_sample_data --synthetic --rows "$(SYNTHETIC_ROWS)"
	$(SPARK_SUBMIT) /opt/stratum/processing/batch_pipeline.py --raw-dir data/raw/synthetic --limit-rows 0 $(SYNTHETIC_ARGS)

demo-iceberg: env
	$(SPARK_SUBMIT) /opt/stratum/scripts/demo_advanced_iceberg.py

demo-stream: env
	$(COMPOSE) --profile core --profile streaming exec -T streaming python -m ingestion.streaming.producer

test-unit:
	$(PYTHON) -m pytest tests/unit -v

test-integration:
	$(PYTHON) -m pytest tests/integration -v

test-e2e:
	$(PYTHON) -m pytest tests/end_to_end -v

test-fault:
	$(PYTHON) -m pytest tests/fault_injection -v

test-recovery:
	STRATUM_RUN_RECOVERY_TESTS=1 $(PYTHON) -m pytest tests/fault_injection/test_recovery.py -v -rP

test-full:
	$(PYTHON) -m scripts.verify_full_stack

lint:
	$(PYTHON) -m ruff check --isolated --select E4,E7,E9,F backend benchmarks governance ingestion orchestration processing quality scripts tests

clean:
	$(COMPOSE) --profile full down -v --remove-orphans
