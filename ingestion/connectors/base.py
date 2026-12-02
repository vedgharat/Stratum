"""Core connector interface, schema validation, retry policy, and ingestion models."""

from __future__ import annotations

import hashlib
import json
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, Iterable, List, Literal, Optional

from pydantic import BaseModel, Field

from ingestion.logging_utils import get_logger

logger = get_logger(__name__)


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
    watermark_column: Optional[str] = None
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
    status: Literal["success", "partial", "failed"] = "success"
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
    if t in ("int", "integer", "bigint", "long"):
        return int(float(val)) if isinstance(val, str) and "." in val else int(val)
    if t in ("float", "double", "decimal"):
        return float(val)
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
    if t in ("timestamp", "datetime"):
        if isinstance(val, datetime):
            return val.isoformat()
        text = str(val).strip()
        # Validate ISO-like timestamp parsing
        datetime.fromisoformat(text.replace("Z", "+00:00"))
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
    ) -> Iterable[list[dict[str, Any]]]:
        """Yield raw record batches respecting batch_size, mode, and optional checkpoint."""

    def validate_and_enrich(
        self,
        raw_records: list[dict[str, Any]],
        run_id: str,
    ) -> ValidatedBatch:
        """Validate schema constraints, separate malformed records, and attach Bronze metadata."""
        valid: list[dict[str, Any]] = []
        quarantined: list[QuarantinedRecord] = []
        max_wm: str | None = None
        ingested_at = datetime.now(timezone.utc).isoformat()

        for row in raw_records:
            if not isinstance(row, dict):
                quarantined.append(
                    QuarantinedRecord(
                        raw_payload=str(row),
                        error_reason="Record is not a JSON object/mapping",
                        source_system=self.config.name,
                        dataset_name=self.config.dataset_name,
                        schema_version=self.config.schema_version,
                        run_id=run_id,
                    )
                )
                continue

            if "_corrupt_record" in row and row["_corrupt_record"] is not None:
                quarantined.append(
                    QuarantinedRecord(
                        raw_payload=str(row["_corrupt_record"]),
                        error_reason="Malformed source record",
                        source_system=self.config.name,
                        dataset_name=self.config.dataset_name,
                        schema_version=self.config.schema_version,
                        run_id=run_id,
                    )
                )
                continue

            missing = [col for col in self.config.required_columns if row.get(col) in (None, "")]
            if missing:
                quarantined.append(
                    QuarantinedRecord(
                        raw_payload=json.dumps(row, default=str),
                        error_reason=f"Missing required columns: {missing}",
                        source_system=self.config.name,
                        dataset_name=self.config.dataset_name,
                        schema_version=self.config.schema_version,
                        run_id=run_id,
                    )
                )
                continue

            typed_row = dict(row)
            type_error: str | None = None
            for col, dtype in self.config.column_types.items():
                if col in typed_row:
                    try:
                        typed_row[col] = _coerce_value(typed_row[col], dtype)
                    except (ValueError, TypeError) as exc:
                        type_error = f"Column '{col}' expected {dtype}: {exc}"
                        break

            if type_error:
                quarantined.append(
                    QuarantinedRecord(
                        raw_payload=json.dumps(row, default=str),
                        error_reason=type_error,
                        source_system=self.config.name,
                        dataset_name=self.config.dataset_name,
                        schema_version=self.config.schema_version,
                        run_id=run_id,
                    )
                )
                continue

            wm_col = self.config.watermark_column
            if wm_col and typed_row.get(wm_col) is not None:
                wm_val = str(typed_row[wm_col])
                if max_wm is None or wm_val > max_wm:
                    max_wm = wm_val

            event_id = compute_event_id(typed_row, self.config.primary_keys, self.config.name)
            enriched = {
                "event_id": event_id,
                "source_system": self.config.name,
                "schema_version": self.config.schema_version,
                "ingestion_run_id": run_id,
                "ingested_at": ingested_at,
                "raw_payload": json.dumps(row, default=str),
                **typed_row,
            }
            valid.append(enriched)

        return ValidatedBatch(
            valid_records=valid,
            quarantined_records=quarantined,
            max_watermark=max_wm,
        )
