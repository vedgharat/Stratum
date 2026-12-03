# Verification record

The local runtime was Docker Desktop on Apple Silicon. Its Linux guest reported ARM64, 4 virtual CPUs, and approximately 5.8 GiB of memory. Container manifests were also checked for AMD64 availability. Runtime observations below are from the ARM64 host.

| Scope | Observed result |
| --- | --- |
| Unit tests | 46 passed. The suite covers connector replay, typed checkpoints, quarantine, S3 write identities, backfill bounds, orchestration arguments, and maintenance guards. |
| Core interoperability | Spark and Trino both returned the two expected fixture rows. Trino explicitly refused the analyst's INSERT. |
| TLC batch | A bounded replay of 1,000 public-source input rows passed Bronze, Silver, Trino quality checks, and Gold. The existing Gold fact table reconciled at 47,589 unique rows. |
| Clean installation and benchmark | Fresh Compose volumes reached Gold with 100,000 distinct fixture rows on one and two workers. The [measured report](benchmarks/arm64-100k.md) includes timings, checksums, and file sizes. |
| Iceberg and Nessie | Six logical rows and the historical snapshot survived compaction. Data file count moved from four to two. Both concurrent append rows survived an observed optimistic commit conflict. The test verified staging isolation, promotion, and a release tag. |
| Kafka recovery | Checkpoint restoration and fresh-checkpoint replay passed against Kafka KRaft, Spark, MinIO, and Iceberg. The test included malformed payload bytes, duplicates, and in- and out-of-watermark events. |
| Airflow and dbt | The taxi DAG reached successful run state after a dbt retry. The subsequent dbt build passed all three models and six tests, including an incremental Iceberg MERGE. The Silver task ran the Great Expectations sample check. |
| Management API | Real PostgreSQL and Trino backed the tested login, viewer restrictions, dataset access, snapshot preview, SQL execution, and CSV export. |
| Browser | Headless Chrome passed sign-in, overview, SQL, snapshot preview, and mobile navigation. The [overview](screenshots/overview.png) and [SQL workspace](screenshots/sql-workspace.png) screenshots use real lakehouse data. |
| Observability | Prometheus reported successful scrapes for Spark, Trino, and FastAPI. Grafana reported its database healthy. |
| Governance | OpenMetadata initialized against PostgreSQL and OpenSearch. Its REST API received 17 live table schemas and 10 lineage edges. |
| BI | The Superset dashboard imported successfully. Both charts returned real Trino results in Chrome. See [the dashboard screenshot](screenshots/superset.png). |

## Deployment boundaries

Use the [operator runbook](runbook.md) for exact commands and configuration. Direct engine identity is trusted on the local network. TLS, per-user Trino authentication, replicated infrastructure, and an independently reviewed deployment policy are needed for shared production use. The local storage demo uses one Kafka broker and one PostgreSQL instance.

Nessie-aware garbage collection, a simultaneous full-stack run, sustained large-scale performance tests, and a native AMD64 runtime run require separate verification. The benchmark harness writes measurements to `benchmarks/results/`. Image availability and static Compose validation do not establish runtime support at every scale.

OpenMetadata synchronization covers schemas, registered metadata, and lineage. Quality run history is available in PostgreSQL and the management console. Gold publishes each table with an individual Iceberg commit.
