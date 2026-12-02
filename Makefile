SHELL := /bin/zsh
COMPOSE := docker compose --env-file .env

.PHONY: help env build-spark up-core up-streaming up-orchestration up-app up-monitoring up-governance up-bi up-full down logs ps smoke-core test-unit test-integration test-e2e lint clean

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
	@echo "  make test-unit        Run unit test suite"
	@echo "  make test-integration Run integration tests"
	@echo "  make test-e2e         Run end-to-end acceptance tests"

env:
	@test -f .env || cp .env.example .env

build-spark: env
	$(COMPOSE) build spark-master spark-worker

up-core: env
	$(COMPOSE) --profile core up -d

up-streaming: env
	$(COMPOSE) --profile core --profile streaming up -d

up-orchestration: env
	$(COMPOSE) --profile core --profile orchestration up -d

up-app: env
	$(COMPOSE) --profile core --profile application up -d

up-monitoring: env
	$(COMPOSE) --profile core --profile monitoring up -d

up-governance: env
	$(COMPOSE) --profile core --profile governance up -d

up-bi: env
	$(COMPOSE) --profile core --profile bi up -d

up-full: env
	$(COMPOSE) --profile full up -d

down:
	$(COMPOSE) --profile full down

ps:
	$(COMPOSE) --profile full ps

logs:
	$(COMPOSE) --profile full logs -f --tail=100

smoke-core:
	./scripts/smoke_core.sh

test-unit:
	pytest tests/unit -v

test-integration:
	pytest tests/integration -v

test-e2e:
	pytest tests/end_to_end -v

clean:
	$(COMPOSE) --profile full down -v --remove-orphans
