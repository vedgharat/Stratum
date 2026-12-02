"""Synthetic generator connector wrapping deterministic taxi trip generation."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable

from ingestion.connectors.base import BaseConnector
from ingestion.generators.taxi_generator import generate_taxi_trip_records


class SyntheticGeneratorConnector(BaseConnector):
    source_type = "synthetic"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        opts = self.config.options
        count = int(opts.get("count", 1000))
        seed = int(opts.get("seed", 42))
        duplicate_rate = float(opts.get("duplicate_rate", 0.02))
        malformed_rate = float(opts.get("malformed_rate", 0.01))
        late_rate = float(opts.get("late_rate", 0.02))
        schema_drift_rate = float(opts.get("schema_drift_rate", 0.0))
        start_raw = opts.get("start_time")
        start_time = datetime.fromisoformat(start_raw) if start_raw else None

        batch: list[dict[str, Any]] = []
        for rec in generate_taxi_trip_records(
            count=count,
            seed=seed,
            start_time=start_time,
            duplicate_rate=duplicate_rate,
            malformed_rate=malformed_rate,
            late_rate=late_rate,
            schema_drift_rate=schema_drift_rate,
        ):
            batch.append(rec)
            if len(batch) >= self.config.batch_size:
                yield batch
                batch = []
        if batch:
            yield batch
