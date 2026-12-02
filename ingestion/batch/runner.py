"""Batch ingestion runner coordinating connectors, checkpoints, quarantine, and audit logging."""

from __future__ import annotations

import json
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any, Callable

from ingestion.connectors.base import (
    ConnectorConfig,
    IngestionMetrics,
    IngestionMode,
    QuarantinedRecord,
)
from ingestion.connectors.checkpoint import StateStore
from ingestion.connectors.registry import get_connector, register_builtin_connectors
from ingestion.logging_utils import get_logger, new_run_id

logger = get_logger(__name__)

BatchSinkFn = Callable[[list[dict[str, Any]], str, ConnectorConfig], int]
QuarantineSinkFn = Callable[[list[QuarantinedRecord], str, ConnectorConfig], int]


class LocalJsonlSink:
    """Deterministic file sink useful for staging or unit tests."""

    def __init__(self, output_dir: str | Path) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._seen_event_ids: set[str] = set()

    def write_valid(self, records: list[dict[str, Any]], run_id: str, config: ConnectorConfig) -> int:
        target = self.output_dir / f"{config.dataset_name}.jsonl"
        written = 0
        with target.open("a", encoding="utf-8") as f:
            for rec in records:
                eid = rec["event_id"]
                if eid in self._seen_event_ids:
                    continue
                self._seen_event_ids.add(eid)
                f.write(json.dumps(rec, default=str) + "\n")
                written += 1
        return written

    def write_quarantine(self, records: list[QuarantinedRecord], run_id: str, config: ConnectorConfig) -> int:
        if not records:
            return 0
        target = self.output_dir / f"{config.dataset_name}.quarantine.jsonl"
        with target.open("a", encoding="utf-8") as f:
            for rec in records:
                f.write(json.dumps(asdict(rec), default=str) + "\n")
        return len(records)


class S3LandingSink:
    """Writes staged NDJSON batches and quarantine payloads directly to S3/MinIO."""

    def __init__(
        self,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
        warehouse_bucket: str = "lakehouse",
        quarantine_bucket: str = "quarantine",
    ) -> None:
        import boto3

        self.warehouse_bucket = warehouse_bucket
        self.quarantine_bucket = quarantine_bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )

    def write_valid(self, records: list[dict[str, Any]], run_id: str, config: ConnectorConfig) -> int:
        if not records:
            return 0
        payload = "\n".join(json.dumps(r, default=str) for r in records) + "\n"
        key = f"landing/{config.dataset_name}/run_id={run_id}/part-{int(time.time() * 1000)}.jsonl"
        self.client.put_object(Bucket=self.warehouse_bucket, Key=key, Body=payload.encode("utf-8"))
        return len(records)

    def write_quarantine(self, records: list[QuarantinedRecord], run_id: str, config: ConnectorConfig) -> int:
        if not records:
            return 0
        payload = "\n".join(json.dumps(asdict(r), default=str) for r in records) + "\n"
        key = f"{config.dataset_name}/run_id={run_id}/quarantine-{int(time.time() * 1000)}.jsonl"
        self.client.put_object(Bucket=self.quarantine_bucket, Key=key, Body=payload.encode("utf-8"))
        return len(records)


class BatchIngestionRunner:
    """Orchestrates extraction, schema validation, quarantine routing, checkpointing, and audit."""

    def __init__(
        self,
        state_store: StateStore,
        write_valid_fn: BatchSinkFn,
        write_quarantine_fn: QuarantineSinkFn | None = None,
    ) -> None:
        register_builtin_connectors()
        self.state_store = state_store
        self.write_valid_fn = write_valid_fn
        self.write_quarantine_fn = write_quarantine_fn

    def run(self, config: ConnectorConfig, run_id: str | None = None) -> IngestionMetrics:
        rid = run_id or new_run_id("ingest")
        t0 = time.monotonic()
        connector = get_connector(config)

        checkpoint_before = None
        if config.mode == IngestionMode.INCREMENTAL:
            checkpoint_before = self.state_store.get_checkpoint(config.name, config.dataset_name)

        metrics = IngestionMetrics(
            run_id=rid,
            dataset_name=config.dataset_name,
            source_type=config.source_type,
            checkpoint_before=checkpoint_before,
            checkpoint_after=checkpoint_before,
        )

        logger.info(
            f"Starting ingestion run {rid} for dataset={config.dataset_name} mode={config.mode.value}",
            extra={"run_id": rid, "connector": config.name, "dataset": config.dataset_name, "stage": "start"},
        )

        max_watermark = checkpoint_before
        try:
            for raw_batch in connector.extract_batches(checkpoint=checkpoint_before, run_id=rid):
                metrics.batches_processed += 1
                metrics.records_read += len(raw_batch)
                validated = connector.validate_and_enrich(raw_batch, run_id=rid)

                if validated.valid_records:
                    written = self.write_valid_fn(validated.valid_records, rid, config)
                    metrics.records_valid += len(validated.valid_records)
                    metrics.records_written += written

                if validated.quarantined_records:
                    metrics.records_quarantined += len(validated.quarantined_records)
                    if config.quarantine_invalid and self.write_quarantine_fn:
                        self.write_quarantine_fn(validated.quarantined_records, rid, config)

                if validated.max_watermark and (max_watermark is None or validated.max_watermark > max_watermark):
                    max_watermark = validated.max_watermark

            if config.mode == IngestionMode.INCREMENTAL and max_watermark and max_watermark != checkpoint_before:
                self.state_store.save_checkpoint(config.name, config.dataset_name, max_watermark)
                metrics.checkpoint_after = max_watermark

            metrics.status = "partial" if metrics.records_quarantined > 0 else "success"
        except Exception as exc:
            metrics.status = "failed"
            metrics.error_message = str(exc)
            logger.error(
                f"Ingestion run {rid} failed: {exc}",
                extra={"run_id": rid, "connector": config.name, "dataset": config.dataset_name, "stage": "error"},
            )
            raise
        finally:
            metrics.duration_seconds = round(time.monotonic() - t0, 4)
            self.state_store.record_audit(metrics, connector_name=config.name, mode=config.mode.value)

        logger.info(
            f"Finished ingestion run {rid}: read={metrics.records_read} valid={metrics.records_valid} quarantined={metrics.records_quarantined}",
            extra={"run_id": rid, "connector": config.name, "dataset": config.dataset_name, "stage": "finish"},
        )
        return metrics
