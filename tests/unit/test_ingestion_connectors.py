"""Unit tests for the Stratum extensible ingestion framework."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.batch.runner import BatchIngestionRunner, LocalJsonlSink
from ingestion.connectors.base import ConnectorConfig, IngestionMode, RetryPolicy, execute_with_retry
from ingestion.connectors.checkpoint import StateStore


def test_csv_incremental_and_quarantine(tmp_path: Path) -> None:
    csv_file = tmp_path / "trips.csv"
    with csv_file.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["trip_id", "ts", "amount"])
        writer.writeheader()
        writer.writerow({"trip_id": "t1", "ts": "2025-01-01T01:00:00", "amount": "15.5"})
        writer.writerow({"trip_id": "t2", "ts": "2025-01-01T02:00:00", "amount": "bad_num"})
        writer.writerow({"trip_id": "", "ts": "2025-01-01T03:00:00", "amount": "20.0"})

    state = StateStore(local_state_dir=tmp_path / "state")
    sink = LocalJsonlSink(tmp_path / "out")
    runner = BatchIngestionRunner(state, sink.write_valid, sink.write_quarantine)

    cfg = ConnectorConfig(
        name="csv_trips",
        source_type="csv",
        dataset_name="taxi_trips",
        mode=IngestionMode.INCREMENTAL,
        watermark_column="ts",
        primary_keys=["trip_id"],
        required_columns=["trip_id", "ts", "amount"],
        column_types={"amount": "float", "ts": "timestamp"},
        options={"path": str(csv_file)},
    )
    res1 = runner.run(cfg, run_id="run-1")
    assert res1.records_read == 3
    assert res1.records_valid == 1
    assert res1.records_quarantined == 2
    assert res1.checkpoint_after == "2025-01-01T01:00:00"
    assert res1.status == "partial"

    # Append a newer row and re-run incrementally; older row should be skipped via checkpoint
    with csv_file.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["trip_id", "ts", "amount"])
        writer.writerow({"trip_id": "t4", "ts": "2025-01-01T04:00:00", "amount": "30.25"})

    res2 = runner.run(cfg, run_id="run-2")
    assert res2.records_read == 3  # t2, t3, t4 (> checkpoint 01:00)
    assert res2.records_valid == 1
    assert res2.checkpoint_after == "2025-01-01T04:00:00"


def test_json_malformed_lines_quarantined(tmp_path: Path) -> None:
    ndjson = tmp_path / "events.jsonl"
    ndjson.write_text(
        '{"event_key": "a1", "val": 10}\n'
        '{not valid json}\n'
        '{"event_key": "a2", "val": 25}\n',
        encoding="utf-8",
    )

    state = StateStore(local_state_dir=tmp_path / "state")
    sink = LocalJsonlSink(tmp_path / "out")
    runner = BatchIngestionRunner(state, sink.write_valid, sink.write_quarantine)

    cfg = ConnectorConfig(
        name="json_events",
        source_type="json",
        dataset_name="raw_events",
        mode=IngestionMode.FULL,
        primary_keys=["event_key"],
        required_columns=["event_key", "val"],
        column_types={"val": "int"},
        options={"path": str(ndjson)},
    )
    res = runner.run(cfg, run_id="run-json")
    assert res.records_valid == 2
    assert res.records_quarantined == 1


def test_parquet_and_synthetic_connectors(tmp_path: Path) -> None:
    pq_file = tmp_path / "sample.parquet"
    table = pa.table({"id": [1, 2, 3], "fare": [12.5, 18.0, 22.75]})
    pq.write_table(table, pq_file)

    state = StateStore(local_state_dir=tmp_path / "state")
    sink = LocalJsonlSink(tmp_path / "out")
    runner = BatchIngestionRunner(state, sink.write_valid, sink.write_quarantine)

    pq_cfg = ConnectorConfig(
        name="pq_test",
        source_type="parquet",
        dataset_name="pq_trips",
        mode=IngestionMode.FULL,
        primary_keys=["id"],
        required_columns=["id", "fare"],
        column_types={"id": "int", "fare": "float"},
        options={"path": str(pq_file)},
    )
    pq_res = runner.run(pq_cfg, run_id="run-pq")
    assert pq_res.records_valid == 3
    assert pq_res.status == "success"

    syn_cfg = ConnectorConfig(
        name="syn_test",
        source_type="synthetic",
        dataset_name="syn_trips",
        mode=IngestionMode.FULL,
        primary_keys=["trip_id"],
        required_columns=["trip_id", "tpep_pickup_datetime", "total_amount"],
        column_types={"total_amount": "float", "passenger_count": "int"},
        options={"count": 100, "seed": 7, "duplicate_rate": 0.05, "malformed_rate": 0.05},
    )
    syn_res = runner.run(syn_cfg, run_id="run-syn")
    assert syn_res.records_read == 100
    assert syn_res.records_quarantined > 0
    assert syn_res.records_valid > 0


def test_retry_exponential_backoff() -> None:
    attempts = {"count": 0}

    def flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("transient error")
        return "ok"

    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.05, backoff_multiplier=1.5)
    assert execute_with_retry(flaky, policy, "flaky_op") == "ok"
    assert attempts["count"] == 3
