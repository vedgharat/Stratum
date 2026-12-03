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
