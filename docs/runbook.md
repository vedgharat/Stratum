# Stratum operator runbook

## Configuration

Run `make env` before starting a profile. It generates missing MinIO, PostgreSQL, console, Airflow, Superset, and Grafana secrets in a private `.env` file. Existing values are preserved, including credentials already used by persistent services. Use `.env.example` for variable names. Keep `.env` out of Git and outside any externally served directory.

Core host services bind to loopback. If a port is occupied, set the corresponding variable in `.env` and recreate that service. Use `TRINO_HOST_PORT` for Trino, `CONSOLE_HOST_PORT` for the console, `API_HOST_PORT` for FastAPI, and `SPARK_UI_HOST_PORT` for Spark. Service-to-service DNS and ports stay fixed inside the Compose network. To run a second Compose project, set `COMPOSE_PROJECT_NAME` and assign alternate published ports for every shared service.

Set `SPARK_WORKERS` when using `make up-core`. Executor memory, worker cores, worker heap allocation, and shuffle partitions are set with `SPARK_EXECUTOR_MEMORY`, `SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, and `SPARK_SHUFFLE_PARTITIONS`. Provide at least one executor's memory and cores per worker. With the default 1.5 GiB worker reservation and two cores, one batch executor and one 512 MiB streaming executor can share the worker. Allocate extra container and Docker VM memory for simultaneous workloads.

Spark runs on Python 3.11 and Java 17. The Iceberg row reader is the ARM64 default because the vectorized reader crashed on the verified host. `ICEBERG_VECTORIZATION_ENABLED` overrides the default. JVM vectorized reads remain enabled by default on AMD64.

## Batch, replays, and backfills

- `make demo-batch` generates synthetic fixtures under `data/raw/synthetic` and runs the medallion pipeline. Set `SYNTHETIC_ROWS` to control its size.
- `make fetch-data` downloads the public January 2025 data. To prepare another month, pass `--year` and `--month` to `python -m scripts.fetch_sample_data`. Pass the corresponding input filenames to the batch or enter the selected year and month in Airflow.
- Bronze preserves the original trip columns in JSON, types fields used for processing, and keys trip and quarantine writes for replay. Silver processes unhandled keys, including late commits whose event time is older than previously processed trips. Gold merges facts and refreshes its Spark aggregation tables. The dbt hourly mart rebuilds the groups affected after the last processed Silver timestamp.
- TLC wall-clock timestamps are normalized using the New York timezone in Silver. The business trip date stays local. Source records that land in the daylight-saving overlap have no offset in the raw source, so both instants cannot be distinguished from the source timestamp alone. For Silver rows already created by older code, `BATCH_ARGS=--full-refresh` reprocesses their timestamps and joins. A dbt full refresh rebuilds changed historical groups.
- Taxi batches hold a PostgreSQL advisory lock per Nessie reference. A failed stage can be retried on the same input. A blocked Silver gate leaves the preceding Gold publication in place. The Airflow DAG also validates a bounded live sample with Great Expectations before it runs Gold. The full-table checks use Trino SQL.
- Gold commits are atomic at the Iceberg table level. A failure during the Gold build can leave different aggregates on different commits until the build is retried. The Nessie demonstration shows how to validate a branch and promote a group of changes together.
- Set `QUALITY_RULES_FILE` to a JSON list of `QualityRule` entries on the job's mounted path to override the built-in SQL suite. Use the built-in dataset identifiers for the taxi Silver and Gold stages. Keep custom SQL rules in deployment-controlled files.
- The connector framework supports local CSV, NDJSON/JSON arrays, Parquet, REST, PostgreSQL, and synthetic inputs. Run `python -m ingestion.batch config.json` against a [ConnectorConfig](../ingestion/connectors/base.py). Use `--s3 --postgres-state` to land NDJSON in MinIO and save checkpoints in PostgreSQL. The generic landing path preserves source records for dataset-specific processing. The built-in taxi batch reads its own TLC-compatible source files.

Airflow runs the same Spark stages from the scheduler and includes manual batch and backfill DAGs, a scheduled dbt build, an Iceberg maintenance DAG, metadata sync, and health checks. For a manual public data run, use this configuration in `taxi_batch` or `taxi_backfill` after preparing the month.

```json
{"source": "tlc", "year": 2025, "month": 1, "limit_rows": 50000}
```

## Streaming

`make demo-stream` submits synthetic events to the running Kafka broker. The default event producer can inject duplicates, invalid payloads, version changes, and delayed events. The stream preserves raw payload and topic/partition/offset. Valid first-seen event IDs go to Bronze. Invalid records remain in `nessie.quarantine.taxi_trips_stream`. Gold forms five-minute windows from the canonical Bronze events and uses a fifteen-minute watermark. Records outside that watermark remain available for replay in Bronze.

The default Spark checkpoints live under `s3a://checkpoints/streaming`. Preserve both Kafka and MinIO storage across restarts. Use a different checkpoint prefix and a separate table or Nessie reference for testing a changed state schema. First start and replay can be tested without modifying the normal topic or branch using `tests/integration/test_streaming_recovery.py`.

## Catalog, maintenance, and recovery

- Iceberg snapshots belong to a table and identify historical data files. Nessie branches and tags point to catalog commits across tables. Trino can read a retained snapshot with `FOR VERSION AS OF <id>`.
- Run `make demo-iceberg` for schema and partition evolution, updates, deletes, compaction, and branch promotion. The demo expires old snapshot metadata on staging and checks the historical snapshot through the release tag.
- Administrators can expire snapshot metadata for one table from the console or the Airflow maintenance DAG. Set `ICEBERG_MAINTENANCE_EXPIRE_METADATA=true` to apply this retention to every configured table during scheduled maintenance. Set the age and minimum count with `ICEBERG_MAINTENANCE_EXPIRE_HOURS` and `ICEBERG_MAINTENANCE_RETAIN_LAST`. This updates Iceberg history on the selected Nessie branch while leaving object deletion to Nessie GC.
- After a worker restart, confirm it registers with the Spark master and run `make smoke-core`. Reconcile Gold counts, distinct event keys, and the key checksum. The fault test automates this check on a disposable project. A single local broker and single PostgreSQL instance preserve committed data through ordinary restarts on the same volumes. They have no high-availability replica.
- For a consistent offline backup, stop or pause all writers, let Spark jobs finish, then dump the PostgreSQL platform, Nessie, Airflow, OpenMetadata, and Superset databases in use. Mirror or snapshot the warehouse, quarantine, and checkpoint buckets from MinIO while writes are stopped. Preserve Kafka's volume if you need offset continuity. Save engine versions, settings, and a reconciliation result alongside the backup. Restore into a fresh project first, using the same bucket names and exact stored object keys, and re-run the smoke and reconciliation tests there. PostgreSQL metadata and object storage must be restored from the same quiesced point.
- Do not run `make clean` as part of a restart. It removes local Compose data volumes.

For physical cleanup, quiesce every Iceberg and Nessie writer and take a backup before previewing a run. Use the printed live-set UUID to review candidate paths. Keep writers paused until a reviewed apply completes, and generate a new preview if any catalog reference moves. Preview defaults to retaining seven days of Nessie commits and skipping files modified in the last 72 hours. `--retain NONE` keeps all reachable commit history. The tool scans known Iceberg table locations and records its live sets in the `nessie_gc` PostgreSQL schema. [Nessie 0.102.5 GC documentation](https://projectnessie.org/nessie-0-102-5-0-103-0-0-103-1/gc/)

```sh
python -m scripts.nessie_gc preview --retain P7D --min-file-age-hours 72
python -m scripts.nessie_gc list "$live_set_id"
python -m scripts.nessie_gc apply "$live_set_id" --confirm-quiesced
```

## Governance and analytics

The console reads base-table metadata from Trino and overlays registered ownership, tags, descriptions, and lineage. OpenMetadata synchronization requires `OPENMETADATA_ENABLED=true` for the Airflow task and a configured `OPENMETADATA_JWT_TOKEN`. Use a bot or administrator token authorized to update catalog metadata and quality results. Configure team names in OpenMetadata to resolve workspace owners. Registry classifications are catalog metadata. Trino file access rules determine authorization separately.

Quality history is stored in the platform database and shown in the console. The sync publishes live schemas, classifications, table and column lineage, and recorded rule outcomes as native OpenMetadata test cases. It exports 30 days by default. Set `OPENMETADATA_QUALITY_LOOKBACK_DAYS` to expand the backfill or to `0` to disable quality export.

Superset connects to Trino's Gold schema. Its taxi dashboard uses daily revenue and payment aggregates built by the Spark batch. Chart responses are cached in Valkey memory. Dashboards and connection settings are stored in PostgreSQL. The [example SQL](../analytics/queries.sql) covers the wider transportation analysis. Grafana provisions a Prometheus data source and operations dashboard. Prometheus alerts on failed core scrapes, absent Spark workers, blocked quality gates, and repeated API errors.

## Local security boundaries

The platform API uses scrypt password verification and short-lived revocable bearer sessions. Role changes revoke active sessions. Queries accept one read-only SELECT, enforce row and response bounds, and use Trino access rules. The API filters datasets by role and hides the quarantine schema from analysts and viewers. Only administrators can request a rollback from the console. The service binds, credentials, and default HTTP transport are for a trusted workstation. Direct Trino role identities are trusted on the local Docker network. Before shared or public deployment, require authenticated identities at Trino, TLS, service-level network segmentation, production secret storage, resource quotas, and policy review. Protect the Docker socket and the host account as administrative entry points.

## Troubleshooting

- If Trino fails to bind on 8080, set `TRINO_HOST_PORT=18080` or another free loopback port. Console traffic continues through the internal address.
- If Trino runs out of memory, check both Docker memory and the configured query and JVM limits. Trino's local defaults limit task parallelism with `TRINO_TASK_CONCURRENCY` and `TRINO_MAX_DRIVERS_PER_TASK`. `TRINO_CONTAINER_MEMORY` controls the container allowance, including native overhead outside the JVM heap.
- If a Spark job cannot reserve an executor, check the worker's advertised free cores and memory. Run only a subset of profiles on a small Docker VM.
- If a data job reports a missing file, confirm the selected month and whether the source is public or synthetic. The repository is mounted read-only into job containers and the worker must see the same input paths as the driver.
- If an OpenMetadata health check fails, inspect the database migration and search container logs. The admin endpoint is internal on 8586.
