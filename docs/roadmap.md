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

## Remaining release checks

| Order | Work | Evidence required |
| --- | --- | --- |
| 1 | Verify the published AMD64 build in GitHub Actions. | The native Linux job passes the core smoke, batch, Iceberg, Kafka, end-to-end, and fault-recovery steps from fresh volumes. The December 3 run stopped because the Nessie client tried to read the private host `.env`. The Compose configuration now mounts a comment-only file at that path in the job containers. [Failing run](https://github.com/vedgharat/Stratum/actions/runs/47140450273) |
| 2 | Stage Gold changes on a Nessie branch and validate them before promotion. | A blocking Gold rule and a failed mid-publish run both preserve the prior release. Recovery publishes one complete release. A concurrent promotion cannot overwrite a newer catalog head. Cover both the batch CLI and the Airflow DAG. [Nessie transaction semantics](https://projectnessie.org/guides/transactions/) |
| 3 | Test recovery while writes are active and rehearse an offline backup and restore. | Interrupt Spark and Kafka during a write, restart from durable state, and reconcile counts and checksums. Restore PostgreSQL and object storage into fresh volumes and verify the retained snapshots, catalog references, and data. |
| 4 | Verify the full Compose deployment and extend the load tests. | Bring up all profiles together on a host with enough memory. Run batch and streaming alongside orchestration, governance, BI, and monitoring. Record runtime, resource use, and reconciliation at the larger scales that fit the host. |
| 5 | Harden and verify the shared deployment. | Use TLS, authenticated Trino identities, scoped service credentials, and restricted network access. Test role enforcement directly in Trino and through the management API. Rotate the bootstrap console secret before granting others access. [Trino authentication](https://trino.io/docs/current/security/authentication-types.html) |

Use the [verification record](verification.md) to distinguish observed results from these remaining checks. Optional Kubernetes manifests follow verified Compose acceptance.
