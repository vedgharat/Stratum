"""Core connector interface, schema validation, retry policy, and ingestion models."""

from __future__ import annotations

import hashlib
import json
import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional

from pydantic import BaseModel, Field

from ingestion.logging_utils import get_logger

logger = get_logger(__name__)

INTEGER_TYPES = ("int", "integer", "bigint", "long")
NUMBER_TYPES = ("float", "double", "decimal")
TIMESTAMP_TYPES = ("timestamp", "datetime")


class IngestionMode(str, Enum):
    FULL = "full"
    INCREMENTAL = "incremental"
    BACKFILL = "backfill"


class RetryPolicy(BaseModel):
    max_attempts: int = Field(default=3, ge=1, le=10)
    base_delay_seconds: float = Field(default=1.0, ge=0.05, le=60.0)
    backoff_multiplier: float = Field(default=2.0, ge=1.0, le=5.0)
    max_delay_seconds: float = Field(default=30.0, ge=1.0, le=300.0)


class ConnectorConfig(BaseModel):
    name: str
    source_type: str
    dataset_name: str
    mode: IngestionMode = IngestionMode.INCREMENTAL
    batch_size: int = Field(default=10_000, ge=1, le=1_000_000)
    primary_keys: List[str] = Field(default_factory=list)
    watermark_column: Optional[str] = Field(
        default=None,
        description="Incremental cursor column. Declare its type in column_types for numeric or time ordering.",
    )
    required_columns: List[str] = Field(default_factory=list)
    column_types: Dict[str, str] = Field(default_factory=dict)
    schema_version: str = "1.0.0"
    retry_policy: RetryPolicy = Field(default_factory=RetryPolicy)
    quarantine_invalid: bool = True
    backfill_start: Optional[str] = None
    backfill_end: Optional[str] = None
    options: Dict[str, Any] = Field(default_factory=dict)


@dataclass
class QuarantinedRecord:
    raw_payload: str
    error_reason: str
    source_system: str
    dataset_name: str
    schema_version: str
    run_id: str
    ingested_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class ValidatedBatch:
    valid_records: list[dict[str, Any]]
    quarantined_records: list[QuarantinedRecord]
    max_watermark: str | None = None


@dataclass
class IngestionMetrics:
    run_id: str
    dataset_name: str
    source_type: str
    records_read: int = 0
    records_valid: int = 0
    records_quarantined: int = 0
    records_written: int = 0
    batches_processed: int = 0
    duration_seconds: float = 0.0
    status: Literal["running", "success", "partial", "failed"] = "success"
    checkpoint_before: str | None = None
    checkpoint_after: str | None = None
    error_message: str | None = None


def execute_with_retry(
    fn: Callable[[], Any],
    policy: RetryPolicy,
    operation_name: str,
    run_id: str | None = None,
) -> Any:
    """Execute a callable with exponential backoff retries."""
    attempt = 1
    while True:
        try:
            return fn()
        except Exception as exc:
            if attempt >= policy.max_attempts:
                logger.error(
                    f"{operation_name} failed after {attempt} attempts: {exc}",
                    extra={"run_id": run_id, "stage": "retry_exhausted"},
                )
                raise
            delay = min(
                policy.base_delay_seconds * (policy.backoff_multiplier ** (attempt - 1)),
                policy.max_delay_seconds,
            )
            logger.warning(
                f"{operation_name} attempt {attempt} failed ({exc}); retrying in {delay:.2f}s",
                extra={"run_id": run_id, "stage": "retry"},
            )
            time.sleep(delay)
            attempt += 1


def compute_event_id(record: dict[str, Any], primary_keys: list[str], source_system: str) -> str:
    """Deterministic event identifier for idempotent ingestion and deduplication."""
    if primary_keys and all(record.get(k) is not None for k in primary_keys):
        key_payload = "|".join(str(record[k]) for k in primary_keys)
    else:
        key_payload = json.dumps(record, sort_keys=True, default=str)
    digest = hashlib.sha256(f"{source_system}:{key_payload}".encode("utf-8")).hexdigest()
    return digest[:32]


def _coerce_value(val: Any, target_type: str) -> Any:
    if val is None or val == "":
        return None
    t = target_type.lower()
    if t in INTEGER_TYPES:
        return int(Decimal(val)) if isinstance(val, str) and "." in val else int(val)
    if t in NUMBER_TYPES:
        number = float(val)
        if not math.isfinite(number):
            raise ValueError("Expected a finite number")
        return number
    if t in ("bool", "boolean"):
        if isinstance(val, bool):
            return val
        s = str(val).strip().lower()
        if s in ("true", "1", "yes", "y"):
            return True
        if s in ("false", "0", "no", "n"):
            return False
        raise ValueError(f"Invalid boolean literal: {val!r}")
    if t in ("str", "string"):
        return str(val)
    if t in TIMESTAMP_TYPES:
        if isinstance(val, datetime):
            return val.isoformat()
        text = str(val).strip()
        # Validate ISO-like timestamp parsing
        datetime.fromisoformat(text)
        return text
    if t == "date":
        text = str(val).strip()
        date.fromisoformat(text)
        return text
    return val


class BaseConnector(ABC):
    """Abstract base class for all Stratum ingestion connectors."""

    source_type: str = "base"

    def __init__(self, config: ConnectorConfig) -> None:
        self.config = config

    @abstractmethod
    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[Any]]:
        """Yield raw record batches respecting batch_size, mode, and optional checkpoint."""

    def _watermark_key(self, value: Any) -> str | Decimal | datetime | date:
        dtype = self.config.column_types.get(self.config.watermark_column, "").lower()
        if dtype in INTEGER_TYPES:
            return Decimal(_coerce_value(value, dtype))
        if dtype in NUMBER_TYPES:
            key = Decimal(str(value))
            if not key.is_finite():
                raise ValueError("Expected a finite watermark")
            return key
        if dtype in TIMESTAMP_TYPES:
            timestamp = datetime.fromisoformat(str(value).strip())
            if timestamp.tzinfo is None:
                return timestamp.replace(tzinfo=timezone.utc)
            return timestamp.astimezone(timezone.utc)
        if dtype == "date":
            return date.fromisoformat(str(value).strip())
        return str(value)

    def latest_watermark(self, current: str | None, candidate: str | None) -> str | None:
        if candidate is None:
            return current
        candidate_key = self._watermark_key(candidate)
        if current is None or candidate_key > self._watermark_key(current):
            return candidate
        return current

    def filter_watermark(self, rows: Iterable[Any], checkpoint: str | None) -> Iterable[Any]:
        """Filter a source window, preserving invalid cursors for quarantine."""
        column = self.config.watermark_column
        if not column or self.config.mode == IngestionMode.FULL:
            yield from rows
            return

        incremental = self.config.mode == IngestionMode.INCREMENTAL
        start = checkpoint if incremental else self.config.backfill_start
        end = None if incremental else self.config.backfill_end
        start_key = self._watermark_key(start) if start is not None else None
        end_key = self._watermark_key(end) if end is not None else None
        if start_key is not None and end_key is not None and start_key > end_key:
            raise ValueError("Backfill start is after backfill end")

        for row in rows:
            value = row.get(column) if isinstance(row, dict) else None
            if value in (None, ""):
                yield row
                continue
            try:
                key = self._watermark_key(value)
            except (ArithmeticError, TypeError, ValueError):
                yield row
                continue
            if start_key is not None and (key < start_key or (incremental and key == start_key)):
                continue
            if end_key is not None and key > end_key:
                continue
            yield row

    def batch_records(self, rows: Iterable[Any]) -> Iterable[list[Any]]:
        batch: list[Any] = []
        for row in rows:
            batch.append(row)
            if len(batch) >= self.config.batch_size:
                yield batch
                batch = []
        if batch:
            yield batch

    def validate_and_enrich(
        self,
        raw_records: list[Any],
        run_id: str,
    ) -> ValidatedBatch:
        """Validate schema constraints, separate malformed records, and attach Bronze metadata."""
        valid: list[dict[str, Any]] = []
        quarantined: list[QuarantinedRecord] = []
        max_wm: str | None = None
        ingested_at = datetime.now(timezone.utc).isoformat()

        for row in raw_records:
            raw_payload = json.dumps(row, default=str)
            try:
                if not isinstance(row, dict):
                    raise ValueError("Record is not a JSON object/mapping")
                if row.get("_corrupt_record") is not None:
                    raw_payload = str(row["_corrupt_record"])
                    raise ValueError("Malformed source record")
                typed_row = self._validate_columns(row)
                wm_col = self.config.watermark_column
                if wm_col and row.get(wm_col) not in (None, ""):
                    value = row[wm_col]
                    watermark = value.isoformat() if isinstance(value, date) else str(value)
                    max_wm = self.latest_watermark(max_wm, watermark)
            except (ArithmeticError, TypeError, ValueError) as exc:
                quarantined.append(
                    QuarantinedRecord(
                        raw_payload=raw_payload,
                        error_reason=str(exc),
                        source_system=self.config.name,
                        dataset_name=self.config.dataset_name,
                        schema_version=self.config.schema_version,
                        run_id=run_id,
                    )
                )
                continue

            enriched = {
                **typed_row,
                "event_id": compute_event_id(typed_row, self.config.primary_keys, self.config.name),
                "source_system": self.config.name,
                "schema_version": self.config.schema_version,
                "ingestion_run_id": run_id,
                "ingested_at": ingested_at,
                "raw_payload": raw_payload,
            }
            valid.append(enriched)

        return ValidatedBatch(
            valid_records=valid,
            quarantined_records=quarantined,
            max_watermark=max_wm,
        )

    def _validate_columns(self, row: dict[str, Any]) -> dict[str, Any]:
        required = self.config.required_columns
        missing = [col for col in required if row.get(col) in (None, "")]
        if missing:
            raise ValueError(f"Missing required columns: {missing}")

        typed = dict(row)
        for column, dtype in self.config.column_types.items():
            if column in typed:
                try:
                    typed[column] = _coerce_value(typed[column], dtype)
                except (ArithmeticError, TypeError, ValueError) as exc:
                    raise ValueError(f"Column '{column}' expected {dtype}: {exc}") from exc
        return typed
