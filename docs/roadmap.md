# Implementation and acceptance roadmap

| Phase | Integration work | Evidence required |
| --- | --- | --- |
| 1 | Compose readiness, project isolation, pinned images, Spark and Trino | A clean Compose project boots and both engines return the same expected Iceberg data. Trino explicitly denies the analyst's write. |
| 2 | Connector checkpoints, repeatable TLC batch, Silver validation, Gold facts and aggregates | Run a bounded batch and replay the same input. Reconcile counts, distinct keys, quarantine, and Gold totals in Trino. |
| 3 | Iceberg snapshots, evolution, compaction, retention and Nessie branches | Read historical data, verify branch promotion and reference-aware cleanup, and reconcile contents before and after maintenance. |
| 4 | Single-node Kafka KRaft and checkpointed Spark stream | Produce duplicate, malformed and delayed events, restart the stream, and reconcile the committed results in Trino. |
| 5 | Airflow schedules and backfills, dbt-trino marts | Run a DAG against the local cluster and build and test the dbt marts. |
| 6 | Quality gates, lineage and OpenMetadata | A failed blocking rule prevents Gold publishing. Dataset and lineage records resolve to real tables, and quality results replay without duplicates. |
| 7 | FastAPI, PostgreSQL identity and audit, React console | Exercise role restrictions, table inspection, query execution and cancellation, and operational controls through the actual API and frontend. |
| 8 | Prometheus, Grafana and Superset | Verify scraped samples and dashboard queries against a running data pipeline. |
| 9 | Recovery and performance | Run isolated restart and replay scenarios. Record timing, configuration, dataset size and reconciliation. |
| 10 | Clean install, CI, deployment and operational documentation | Repeat the acceptance checks from a fresh environment. Document tested configurations and remaining limitations. |

The baseline ARM64 engine reports 4 virtual CPUs and approximately 5.8 GiB of RAM. Test resource-intensive profiles separately on that allocation. The architecture document lists estimates for running profiles together.

## Release checks

| Order | Work | Evidence |
| --- | --- | --- |
| 1 | Verify the published AMD64 build in GitHub Actions. | The native Linux job completed the core smoke, batch, Iceberg, Kafka, end-to-end, and fault-recovery checks from fresh volumes. [Passing run](https://github.com/vedgharat/Stratum/actions/runs/47388702305) |
| 2 | Stage Gold changes on a Nessie branch and validate them before promotion. | CLI and Airflow blocked a staged Gold rule while preserving the published snapshot. The native job also passed the partial-write, concurrent-head, and retry scenarios. [Native job](https://github.com/vedgharat/Stratum/actions/runs/47355846546/job/145120017608) · [Airflow job](https://github.com/vedgharat/Stratum/actions/runs/47357026010/job/145124185595) |
| 3 | Test recovery while writes are active and rehearse an offline backup and restore. | Spark and Kafka recovered an interrupted write from the same checkpoint. Fresh volumes restored PostgreSQL metadata, MinIO objects, catalog references, and retained Iceberg snapshots. [Recovery job](https://github.com/vedgharat/Stratum/actions/runs/47309212526/job/144959947677) |
| 4 | Verify the full Compose deployment and extend the load tests. | The full profile passed with batch, streaming, Airflow, governance, BI, and monitoring active together. The ten-million-trip initial load and replay reconciled. [Full-profile report](https://github.com/vedgharat/Stratum/actions/runs/47357026010) · [Scale report](https://github.com/vedgharat/Stratum/actions/runs/47388699295) |
| 5 | Harden and verify the shared deployment. | The TLS console and authenticated Trino deployment passed direct SQL and management API role checks, network and credential scoping checks, and bootstrap password rotation. [Shared deployment job](https://github.com/vedgharat/Stratum/actions/runs/47309212526/job/144959948059) |

The [verification record](verification.md) contains measured results and deployment boundaries. Kubernetes manifests are optional.
