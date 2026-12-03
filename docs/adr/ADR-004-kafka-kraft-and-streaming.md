# ADR-004: Streaming Architecture & Consistency Semantics (Kafka KRaft + Spark Structured Streaming)

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
Real-time taxi trip telemetry must flow through a durable event log into Bronze and Silver/Gold Iceberg tables with fault recovery, late-event handling, and malformed payload isolation.

## Decision
- Deploy **Apache Kafka 3.9.0** (`apache/kafka:3.9.0`) in **KRaft mode** (combined `broker,controller`, zero ZooKeeper).
- Serialize the taxi event envelope as JSON with `event_id`, `event_ts`, `source_system`, `schema_version`, and `payload`. JSON supports direct inspection of the original bytes during schema evolution and replay demos.
- **Spark Structured Streaming** reads from Kafka with durable checkpoints in S3/MinIO (`s3a://checkpoints/...`). The Bronze job quarantines malformed records with Kafka coordinates and uses `foreachBatch` to merge on `(event_id, source_system)`. The Gold job reads canonical Bronze events and applies an event-time watermark to five-minute windows.

## Consistency Guarantee Honesty
- Kafka and Spark provide at-least-once input delivery. Iceberg `MERGE INTO` deduplicates Bronze on `(event_id, source_system)` and Gold on its window and zone key. Each table commit is atomic. Separate sinks can advance on different commits after a failure and reconcile through checkpoint recovery and replay.
