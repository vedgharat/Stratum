# ADR-004: Streaming Architecture & Consistency Semantics (Kafka KRaft + Spark Structured Streaming)

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
Real-time taxi trip telemetry must flow through a durable event log into Bronze and Silver/Gold Iceberg tables with fault recovery, late-event handling, and malformed payload isolation.

## Decision
- Deploy **Apache Kafka 3.9.0** (`apache/kafka:3.9.0`) in **KRaft mode** (combined `broker,controller`, zero ZooKeeper).
- Support JSON and Avro payload serialization with an explicit schema envelope (`event_id`, `event_ts`, `source_system`, `schema_version`, `payload`).
- **Spark Structured Streaming** reads from Kafka with durable checkpoints stored in S3/MinIO (`s3a://checkpoints/...`) and local/shared checkpoint volume fallback, applies event-time watermarks (`withWatermark`), routes schema-invalid/malformed records to a Bronze quarantine table, and executes **idempotent `MERGE INTO` micro-batches** via `foreachBatch` keyed by `(event_id, source_system)`.

## Consistency Guarantee Honesty
- Kafka + Spark Structured Streaming checkpointing + Iceberg `MERGE INTO` (deduplicating on `event_id` within each micro-batch and against target table) yields **at-least-once delivery with idempotent, effectively-once table state**—not strict distributed two-phase commit (2PC) across external sinks. Downstream consumers querying Iceberg snapshots observe atomic, duplicate-free commits.
