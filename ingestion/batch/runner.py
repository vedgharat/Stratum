"""Batch ingestion runner coordinating connectors, checkpoints, quarantine, and audit logging."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterable
from dataclasses import asdict
from fcntl import LOCK_EX, flock
from hashlib import sha256
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from ingestion.connectors.base import (
    ConnectorConfig,
    IngestionMetrics,
    IngestionMode,
    QuarantinedRecord,
    execute_with_retry,
)
from ingestion.connectors.checkpoint import StateStore
from ingestion.connectors.registry import get_connector, register_builtin_connectors
from ingestion.logging_utils import get_logger, new_run_id

logger = get_logger(__name__)

BatchSinkFn = Callable[[list[dict[str, Any]], str, ConnectorConfig], int]
QuarantineSinkFn = Callable[[list[QuarantinedRecord], str, ConnectorConfig], int]


class LocalJsonlSink:
    """Append-only staging with deduplication across runs, retries, and restarts."""

    def __init__(self, output_dir: str | Path) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self._indexes: dict[Path, tuple[int, int, set[str]]] = {}

    def write_valid(self, records: list[dict[str, Any]], run_id: str, config: ConnectorConfig) -> int:
        target = self.output_dir / f"{config.dataset_name}.jsonl"
        return self._append_unique(target, records, lambda row: row["event_id"])

    def write_quarantine(self, records: list[QuarantinedRecord], run_id: str, config: ConnectorConfig) -> int:
        target = self.output_dir / f"{config.dataset_name}.quarantine.jsonl"
        return self._append_unique(target, [asdict(row) for row in records], _quarantine_key)

    def _append_unique(
        self,
        target: Path,
        records: list[dict[str, Any]],
        record_key: Callable[[dict[str, Any]], str],
    ) -> int:
        if not records:
            return 0
        with target.open("a+b") as output:
            fd = output.fileno()
            flock(fd, LOCK_EX)
            info = os.fstat(fd)
            inode, offset, seen = self._indexes.get(target, (0, 0, set()))
            if info.st_ino != inode or info.st_size < offset:
                offset, seen = 0, set()
            output.seek(offset)
            for line in output:
                if not line.endswith(b"\n"):
                    # A process interrupted during append may leave one unfinished row.
                    output.truncate(offset)
                    os.fsync(fd)
                    break
                seen.add(record_key(json.loads(line)))
                offset += len(line)

            new_rows = {}
            for row in records:
                key = record_key(row)
                if key not in seen:
                    new_rows.setdefault(key, row)
            if new_rows:
                payload = _encode_jsonl(new_rows.values())
                try:
                    if os.write(fd, payload) != len(payload):
                        raise OSError(f"Short write to {target}")
                    os.fsync(fd)
                except OSError:
                    os.ftruncate(fd, offset)
                    raise
                seen.update(new_rows)
                offset += len(payload)
            self._indexes[target] = info.st_ino, offset, seen
            return len(new_rows)


def _quarantine_key(record: dict[str, Any]) -> str:
    values = [record[field] for field in ("source_system", "schema_version", "raw_payload", "error_reason")]
    return sha256(json.dumps(values).encode("utf-8")).hexdigest()


def _encode_jsonl(records: Iterable[dict[str, Any]]) -> bytes:
    return "".join(json.dumps(record, default=str) + "\n" for record in records).encode("utf-8")


class S3LandingSink:
    """Stage immutable JSONL batches. Consumers merge by event ID across batch boundaries."""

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
        unique = {}
        for record in records:
            unique.setdefault(record["event_id"], record)
        prefix = f"landing/{quote(config.dataset_name, safe='')}/source={quote(config.name, safe='')}"
        return self._write_batch(self.warehouse_bucket, prefix, unique)

    def write_quarantine(self, records: list[QuarantinedRecord], run_id: str, config: ConnectorConfig) -> int:
        unique = {}
        for record in records:
            row = asdict(record)
            unique.setdefault(_quarantine_key(row), row)
        prefix = f"{quote(config.dataset_name, safe='')}/source={quote(config.name, safe='')}"
        return self._write_batch(self.quarantine_bucket, prefix, unique)

    def _write_batch(self, bucket: str, prefix: str, records: dict[str, dict[str, Any]]) -> int:
        from botocore.exceptions import ClientError

        if not records:
            return 0
        digest = sha256(json.dumps(sorted(records)).encode("utf-8")).hexdigest()
        try:
            self.client.put_object(
                Bucket=bucket,
                Key=f"{prefix}/part-{digest}.jsonl",
                Body=_encode_jsonl(records.values()),
                IfNoneMatch="*",
            )
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 412:
                return 0
            raise
        return len(records)


class BatchIngestionRunner:
    """Coordinate extraction, validation, and audit with retryable, idempotent sinks."""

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
        metrics = IngestionMetrics(
            run_id=rid,
            dataset_name=config.dataset_name,
            source_type=config.source_type,
        )

        logger.info(
            f"Starting ingestion run {rid} for dataset={config.dataset_name} mode={config.mode.value}",
            extra={"run_id": rid, "connector": config.name, "dataset": config.dataset_name, "stage": "start"},
        )

        try:
            connector = get_connector(config)
            if config.mode == IngestionMode.INCREMENTAL:
                metrics.checkpoint_before = self.state_store.get_checkpoint(config.name, config.dataset_name)
            checkpoint_before = metrics.checkpoint_before
            metrics.checkpoint_after = checkpoint_before
            max_watermark = checkpoint_before
            for raw_batch in connector.extract_batches(checkpoint=checkpoint_before, run_id=rid):
                metrics.batches_processed += 1
                metrics.records_read += len(raw_batch)
                validated = connector.validate_and_enrich(raw_batch, run_id=rid)

                if validated.valid_records:
                    metrics.records_valid += len(validated.valid_records)
                    metrics.records_written += execute_with_retry(
                        lambda: self.write_valid_fn(validated.valid_records, rid, config),
                        config.retry_policy,
                        "write_valid",
                        rid,
                    )

                if validated.quarantined_records:
                    metrics.records_quarantined += len(validated.quarantined_records)
                    if config.quarantine_invalid and self.write_quarantine_fn:
                        execute_with_retry(
                            lambda: self.write_quarantine_fn(validated.quarantined_records, rid, config),
                            config.retry_policy,
                            "write_quarantine",
                            rid,
                        )

                max_watermark = connector.latest_watermark(max_watermark, validated.max_watermark)

            if (
                config.mode == IngestionMode.INCREMENTAL
                and max_watermark is not None
                and max_watermark != checkpoint_before
            ):
                metrics.checkpoint_after = self.state_store.advance_checkpoint(
                    config.name, config.dataset_name, max_watermark, connector.latest_watermark
                )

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
            try:
                self.state_store.record_audit(metrics, connector_name=config.name, mode=config.mode.value)
            except Exception:
                if metrics.status != "failed":
                    raise
                logger.exception("Could not audit failed ingestion run", extra={"run_id": rid, "stage": "audit"})

        logger.info(
            f"Finished ingestion run {rid}: read={metrics.records_read} valid={metrics.records_valid} quarantined={metrics.records_quarantined}",
            extra={"run_id": rid, "connector": config.name, "dataset": config.dataset_name, "stage": "finish"},
        )
        return metrics
