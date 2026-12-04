# Verification record

The local runtime was Docker Desktop on Apple Silicon. Its Linux guest reported ARM64, 4 virtual CPUs, and approximately 5.8 GiB of memory. Container manifests were also checked for AMD64 availability. Runtime observations below are from the ARM64 host.

| Scope | Observed result |
| --- | --- |
| Unit tests | 46 passed. The suite covers connector replay, typed checkpoints, quarantine, S3 write identities, backfill bounds, orchestration arguments, and maintenance guards. |
| Integration tests | Both infrastructure-backed tests passed against PostgreSQL and Kafka, Spark, MinIO, and Iceberg. |
| Core interoperability | Spark and Trino both returned the two expected fixture rows. Trino explicitly refused the analyst's INSERT. |
| TLC batch | A bounded replay of 1,000 public-source input rows passed Bronze, Silver, Trino quality checks, and Gold. The existing Gold fact table reconciled at 47,589 unique rows. |
| Clean installation and benchmark | Fresh Compose volumes reached Gold with 100,000 distinct rows on one and two workers. A tuned single-worker run with generated local credentials reached 1,000,000 distinct rows and replay preserved the checksum. See the [measured report](benchmarks/arm64-100k.md). |
| Iceberg and Nessie | Six logical rows and the historical snapshot survived compaction, which reduced the data files from four to two. Both concurrent append rows survived an observed optimistic commit conflict. Staging retention expired seven snapshots and kept two. The old snapshot remained queryable through the release tag. |
| Nessie garbage collection | On disposable volumes, preview listed the orphan marker and left it readable. Applying the reviewed live set deleted one file with zero failures. Trino still returned both committed Iceberg rows. |
| Kafka recovery | Checkpoint restoration and fresh-checkpoint replay passed against Kafka KRaft, Spark, MinIO, and Iceberg. The test included malformed payload bytes, duplicates, and in- and out-of-watermark events. A continuous run produced 187 distinct Bronze events and 97 Gold windows from the producer's 200 messages. |
| Airflow and dbt | The taxi DAG reached successful run state after a dbt retry. The subsequent dbt build passed all three models and six tests, including an incremental Iceberg MERGE. The Silver task ran the Great Expectations sample check. Stratum’s API also triggered the health DAG and retrieved its successful task log. |
| Management API | Real PostgreSQL and Trino backed the tested login, viewer restrictions, dataset access, snapshot preview, SQL execution and cancellation, and CSV export. Three end-to-end tests passed on fresh volumes. They verified that engineers cannot expire snapshot metadata and that a forced Silver quality failure preserves the prior Gold snapshot. |
| Browser | Headless Chrome passed sign-in, overview, SQL, snapshot preview, and mobile navigation. The [overview](screenshots/overview.png) and [SQL workspace](screenshots/sql-workspace.png) screenshots use real lakehouse data. |
| Observability | Prometheus reported successful scrapes for Spark, Trino, and FastAPI. Grafana reported its database healthy. |
| Governance | OpenMetadata received 17 live table schemas, 10 lineage edges, and 32 stored results across 12 native test cases. Repeating the sync added zero duplicate results. |
| BI | Superset booted with Valkey 8.0.2. Both dashboard charts returned real Trino results in Chrome. See [the dashboard screenshot](screenshots/superset.png). |
| Fault recovery | Two Docker-backed tests passed. Committed Gold checksums survived a Spark worker restart and a MinIO outage followed by restart. Spark accepted a new smoke job after the worker restarted. |

## Native AMD64 release checks

| Scope | Observed result |
| --- | --- |
| Native CI | The console build and the core smoke, batch, Iceberg, Kafka, end-to-end, and restart checks passed on fresh Linux AMD64 volumes. [CI run](https://github.com/vedgharat/Stratum/actions/runs/47280248946) |
| Active-write recovery | Spark and Kafka were interrupted after an Iceberg write and before the corresponding checkpoint commit. Restarting from the same checkpoint reconciled four committed microbatches, four Bronze rows, one Gold window, and one quarantine row against the fixture checksums. The scenario took 132.29 seconds. [Recovery job](https://github.com/vedgharat/Stratum/actions/runs/47309212526/job/144959947677) |
| Offline restore | The rehearsal restored PostgreSQL metadata and MinIO objects to fresh volumes, then verified current data, retained snapshots, a Nessie branch and tag, and the stored connector checkpoint. The scenario took 55.94 seconds. [Recovery job](https://github.com/vedgharat/Stratum/actions/runs/47309212526/job/144959947677) |
| Shared console | The independent Compose deployment passed TLS and private-network checks, Trino allow and deny tests, management API role checks over HTTPS, and bootstrap credential rotation with session revocation. [Shared deployment job](https://github.com/vedgharat/Stratum/actions/runs/47309212526/job/144959948059) |

## Deployment boundaries

Use the [operator runbook](runbook.md) for profile commands and sizing. The standard Compose profiles use workstation-trusted engine identities. The [shared deployment](shared-deployment.md) serves the console and query engine over TLS and authenticates Trino users. A high-availability deployment requires separately provisioned replicas and a deployment policy review. The local storage demo uses one Kafka broker and one PostgreSQL instance.

A simultaneous full-stack run and sustained tests beyond one million synthetic trips require separate verification. The benchmark harness writes measurements to `benchmarks/results/`. The full profile passed Compose configuration validation. Optional services were exercised on the available ARM64 host in smaller profile combinations.

The Spark Gold publication groups staged Iceberg table commits into one validated Nessie branch update. The dbt marts refresh downstream.
