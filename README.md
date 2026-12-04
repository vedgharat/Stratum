# Stratum

Stratum is a local-first lakehouse for batch and streaming data. Spark writes Apache Iceberg tables to MinIO. Nessie versions the catalog in PostgreSQL, and Trino queries the same data files. The demonstration uses yellow taxi trip records with geographic and weather enrichment.

![Stratum overview using live lakehouse data](docs/screenshots/overview.png)

The Stratum console adapts the CRM UI Kit for SaaS Dashboards by SaaS Dashboard. [Figma template](https://www.figma.com/community/file/1463555657173424575/crm-ui-kit-for-saas-dashboards) · [CC BY 4.0 license](https://creativecommons.org/licenses/by/4.0/)

## Run locally

Install Docker Engine with Compose v2, GNU Make, and Python 3.11 or newer. Allocate about 6 GiB of Docker memory for the core and console. A machine with more memory can run additional profiles concurrently. On macOS, Docker Desktop or another compatible local Docker runtime can be used.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
make up-core
make smoke-core
make demo-batch PYTHON=.venv/bin/python
make up-app
```

Open the console at `http://localhost:3000`. The initial username defaults to `admin`. Read `STRATUM_ADMIN_PASSWORD` from your local `.env`, which `make env` creates automatically. The API documentation is at `http://localhost:8000/docs`. Use `make ps` to inspect services and `make down` to stop them while keeping your data.

The smoke test compares two Spark-written values through Trino and requires an explicit access denial for an analyst write. The offline batch generates clearly labeled synthetic files and runs Bronze, Silver validation, and Gold publication. To use NYC TLC data instead, download the January 2025 inputs and run the batch below. `TRIP_LIMIT=0` processes the whole file.

```sh
make fetch-data PYTHON=.venv/bin/python
make batch TRIP_LIMIT=50000
```

| Command | Services and workflows | Default local URL |
| --- | --- | --- |
| `make up-core` | PostgreSQL, MinIO, Nessie, Spark, Trino | Trino `8080`, Spark `8081`, MinIO console `9001` |
| `make up-streaming` | Core, Kafka KRaft, and Spark stream | Kafka `9092` |
| `make up-orchestration` | Core, Airflow LocalExecutor, and dbt-trino | Airflow `8082` |
| `make up-app` | Core, FastAPI, React console | Console `3000`, API `8000` |
| `make up-monitoring` | Core, API metrics endpoint, Prometheus and Grafana | Prometheus `9090`, Grafana `3001` |
| `make up-governance` | Core, OpenMetadata and OpenSearch | OpenMetadata `8585` |
| `make up-bi` | Core, Superset and Valkey | Superset `8088` |
| `make up-full` | All profiles | All of the above |

Use `make demo-stream` with the streaming profile active, or `make demo-iceberg` on the core stack. The advanced Iceberg demo uses a uniquely named namespace and Nessie references. The [operator runbook](docs/runbook.md) covers profile options, backfills, retention, recovery, credentials, and the API. See the [architecture](docs/architecture/README.md), [roadmap](docs/roadmap.md), and [verification results](docs/verification.md) for scope and limitations.

## Test

```sh
make test-unit PYTHON=.venv/bin/python
STRATUM_RUN_DOCKER_TESTS=1 make test-integration PYTHON=.venv/bin/python
STRATUM_RUN_DOCKER_TESTS=1 make test-e2e PYTHON=.venv/bin/python
```

Run the integration tests with the core stack and Kafka running. Stop the continuous stream first so the recovery scenario can use the worker and its own topic and catalog branch. The end-to-end tests require populated Gold tables and the API. The repository also includes [reproducible benchmarks](docs/benchmarks/README.md) and a Docker-backed restart test.

## Data and licenses

NYC TLC publishes the trip records and lookup tables. The public historical weather download uses Open-Meteo for local non-commercial demonstrations, with attribution under CC BY 4.0. The offline fixture requires neither data service. [TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [Open-Meteo historical weather specification](https://github.com/open-meteo/open-meteo/blob/main/openapi/historical-weather.yml)

The Stratum source is distributed under the [Apache License 2.0](LICENSE). Service licenses are listed in the [version matrix](docs/architecture/README.md).
