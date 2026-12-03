"""Unit tests for the Stratum extensible ingestion framework."""

from __future__ import annotations

import csv
import json
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from urllib.parse import parse_qs, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import psycopg2
import pytest
import requests
from botocore.stub import ANY, Stubber

from ingestion.batch.runner import BatchIngestionRunner, LocalJsonlSink, S3LandingSink
from ingestion.connectors.base import ConnectorConfig, IngestionMode, RetryPolicy, execute_with_retry
from ingestion.connectors.checkpoint import StateStore
from ingestion.connectors.postgres_connector import PostgresConnector
from ingestion.generators.taxi_generator import generate_taxi_trip_records
from scripts import fetch_sample_data


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def _local_runner(tmp_path: Path) -> BatchIngestionRunner:
    sink = LocalJsonlSink(tmp_path / "out")
    return BatchIngestionRunner(
        StateStore(local_state_dir=tmp_path / "state"), sink.write_valid, sink.write_quarantine
    )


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


@pytest.mark.parametrize(
    ("data_type", "first", "second", "third"),
    [
        ("int", "9", "10", "11"),
        ("timestamp", "2025-01-01T23:15:00+02:00", "2025-01-01T20:30:00-02:00", "2025-01-01T23:00:00Z"),
    ],
)
def test_typed_watermarks_across_batches_and_backfill(
    tmp_path: Path, data_type: str, first: str, second: str, third: str
) -> None:
    source = tmp_path / "events.jsonl"
    source.write_text(
        json.dumps({"id": "first", "cursor": first}) + "\n"
        + json.dumps({"id": "second", "cursor": second}) + "\n",
        encoding="utf-8",
    )
    config = ConnectorConfig(
        name="typed",
        source_type="json",
        dataset_name="events",
        batch_size=1,
        watermark_column="cursor",
        primary_keys=["id"],
        column_types={"cursor": data_type},
        options={"path": str(source)},
    )

    assert _local_runner(tmp_path).run(config).checkpoint_after == second
    with source.open("a", encoding="utf-8") as series:
        series.write(json.dumps({"id": "third", "cursor": third}) + "\n")

    incremental = _local_runner(tmp_path).run(config)
    assert incremental.records_read == 1
    assert incremental.checkpoint_after == third

    full_replay = config.model_copy(
        update={"mode": IngestionMode.BACKFILL, "backfill_start": first, "backfill_end": second}
    )
    (tmp_path / "out" / "events.jsonl").unlink()
    backfill = _local_runner(tmp_path).run(full_replay)
    assert backfill.records_read == 2
    assert [row["id"] for row in _read_jsonl(tmp_path / "out" / "events.jsonl")] == ["first", "second"]
    assert _local_runner(tmp_path).state_store.get_checkpoint("typed", "events") == third


def test_malformed_rows_survive_watermark_filtering_and_preserve_payload(tmp_path: Path) -> None:
    source = tmp_path / "events.json"
    source.write_text(
        '[42, {"id": "broken", "cursor": "invalid"}, {"id": "valid", "cursor": "11"}]', encoding="utf-8"
    )
    config = ConnectorConfig(
        name="source",
        source_type="json",
        dataset_name="events",
        watermark_column="cursor",
        column_types={"cursor": "int"},
        options={"path": str(source)},
    )
    runner = _local_runner(tmp_path)
    runner.state_store.save_checkpoint("source", "events", "10")

    metrics = runner.run(config)

    assert metrics.records_quarantined == 2
    rejected = _read_jsonl(tmp_path / "out" / "events.quarantine.jsonl")
    assert [json.loads(row["raw_payload"]) for row in rejected] == [42, {"id": "broken", "cursor": "invalid"}]
    assert metrics.checkpoint_after == "11"


def test_replay_after_sink_restart_preserves_first_valid_and_quarantine_records(tmp_path: Path) -> None:
    source = tmp_path / "events.jsonl"
    source.write_text('{"id": "a"}\n{malformed}\n{"id": "a"}\n{"id": "b"}\n', encoding="utf-8")
    config = ConnectorConfig(
        name="source",
        source_type="json",
        dataset_name="events",
        mode=IngestionMode.FULL,
        batch_size=1,
        primary_keys=["id"],
        options={"path": str(source)},
    )
    assert _local_runner(tmp_path).run(config, run_id="first").records_written == 2
    assert _local_runner(tmp_path).run(config, run_id="replay").records_written == 0

    rows = _read_jsonl(tmp_path / "out" / "events.jsonl")
    assert [(row["id"], row["ingestion_run_id"]) for row in rows] == [("a", "first"), ("b", "first")]
    quarantine = _read_jsonl(tmp_path / "out" / "events.quarantine.jsonl")
    assert [row["run_id"] for row in quarantine] == ["first"]
    assert [row["run_id"] for row in _read_jsonl(tmp_path / "state" / "audit_history.jsonl")] == ["first", "replay"]


def test_local_sink_recovers_after_incomplete_tail(tmp_path: Path) -> None:
    source = tmp_path / "events.jsonl"
    source.write_text('{"id": "a"}\n', encoding="utf-8")
    config = ConnectorConfig(
        name="source",
        source_type="json",
        dataset_name="events",
        mode=IngestionMode.FULL,
        primary_keys=["id"],
        options={"path": str(source)},
    )
    _local_runner(tmp_path).run(config)
    target = tmp_path / "out" / "events.jsonl"
    with target.open("ab") as output:
        output.write(b'{"event_id": "incomplete')
    source.write_text('{"id": "a"}\n{"id": "b"}\n', encoding="utf-8")

    assert _local_runner(tmp_path).run(config).records_written == 1
    assert [row["id"] for row in _read_jsonl(target)] == ["a", "b"]


def test_failure_leaves_checkpoint_and_retries_committed_output_safely(tmp_path: Path) -> None:
    source = tmp_path / "events.jsonl"
    source.write_text('{"id": "first", "cursor": 1}\n{"id": "second", "cursor": 2}\n', encoding="utf-8")
    state = StateStore(local_state_dir=tmp_path / "state")
    sink = LocalJsonlSink(tmp_path / "out")
    failed_writes = []

    def unavailable(records: list[dict], run_id: str, config: ConnectorConfig) -> int:
        if records[0]["id"] == "second":
            failed_writes.append(records[0]["event_id"])
            raise OSError("sink unavailable")
        return sink.write_valid(records, run_id, config)

    config = ConnectorConfig(
        name="source",
        source_type="json",
        dataset_name="events",
        batch_size=1,
        watermark_column="cursor",
        column_types={"cursor": "int"},
        primary_keys=["id"],
        options={"path": str(source)},
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0.05),
    )
    with pytest.raises(OSError, match="sink unavailable"):
        BatchIngestionRunner(state, unavailable).run(config, run_id="failed")

    assert len(failed_writes) == 2
    assert failed_writes[0] == failed_writes[1]
    assert state.get_checkpoint("source", "events") is None
    rerun = _local_runner(tmp_path).run(config, run_id="recovered")
    assert rerun.records_written == 1
    assert rerun.checkpoint_after == "2"
    assert [row["status"] for row in _read_jsonl(tmp_path / "state" / "audit_history.jsonl")] == ["failed", "success"]
    assert [row["id"] for row in _read_jsonl(tmp_path / "out" / "events.jsonl")] == ["first", "second"]


def test_out_of_order_run_completion_does_not_regress_the_checkpoint(tmp_path: Path) -> None:
    early_source = tmp_path / "early.csv"
    early_source.write_text("cursor\n11\n", encoding="utf-8")
    later_source = tmp_path / "later.csv"
    later_source.write_text("cursor\n12\n", encoding="utf-8")
    config = ConnectorConfig(
        name="source",
        source_type="csv",
        dataset_name="events",
        watermark_column="cursor",
        column_types={"cursor": "int"},
        options={"path": str(early_source)},
    )
    early_started = Event()
    finish_early = Event()
    sink = LocalJsonlSink(tmp_path / "out")
    state = StateStore(local_state_dir=tmp_path / "state")

    def pause_early_write(records: list[dict], run_id: str, settings: ConnectorConfig) -> int:
        early_started.set()
        assert finish_early.wait(5)
        return sink.write_valid(records, run_id, settings)

    with ThreadPoolExecutor(max_workers=1) as pool:
        early = pool.submit(BatchIngestionRunner(state, pause_early_write).run, config)
        try:
            assert early_started.wait(5)
            newer = config.model_copy(update={"options": {"path": str(later_source)}})
            assert _local_runner(tmp_path).run(newer).checkpoint_after == "12"
        finally:
            finish_early.set()
        assert early.result(timeout=5).checkpoint_after == "12"
    assert state.get_checkpoint("source", "events") == "12"


def test_s3_landing_replay_uses_the_same_conditional_batch_key(monkeypatch: pytest.MonkeyPatch) -> None:
    sink = S3LandingSink("http://127.0.0.1:9000", "test-key", "test-secret")
    config = ConnectorConfig(name="csv", source_type="csv", dataset_name="events")
    row = {"event_id": "first", "ingestion_run_id": "original"}
    calls: list[str] = []
    put_object = sink.client.put_object

    def capture_key(**params: object):
        calls.append(str(params["Key"]))
        return put_object(**params)

    monkeypatch.setattr(sink.client, "put_object", capture_key)
    params = {"Bucket": "lakehouse", "Key": ANY, "Body": ANY, "IfNoneMatch": "*"}
    with Stubber(sink.client) as s3:
        s3.add_response("put_object", {}, params)
        s3.add_client_error(
            "put_object",
            service_error_code="PreconditionFailed",
            http_status_code=412,
            expected_params=params,
        )
        assert sink.write_valid([row, row], "original", config) == 1
        assert sink.write_valid([row | {"ingestion_run_id": "replay"}], "replay", config) == 0
        s3.assert_no_pending_responses()

    assert calls[0] == calls[1]
    assert calls[0].startswith("landing/events/")


def test_rest_retries_pages_and_filters_checkpoint_without_a_since_parameter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempted_pages: list[str] = []

    def send(adapter: requests.adapters.HTTPAdapter, request: requests.PreparedRequest, **kwargs: object):
        assert request.url is not None
        page = parse_qs(urlsplit(request.url).query)["page"][0]
        attempted_pages.append(page)
        response = requests.Response()
        response.request = request
        response.url = request.url
        response.status_code = 503 if len(attempted_pages) == 1 else 200
        data = {
            "1": [{"id": "old", "cursor": 9}, {"id": "first", "cursor": 10}],
            "2": [{"id": "second", "cursor": 11}],
            "3": [],
        }
        response._content = json.dumps({"data": {"events": data[page]}}).encode()
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    config = ConnectorConfig(
        name="api",
        source_type="rest",
        dataset_name="events",
        batch_size=1,
        watermark_column="cursor",
        column_types={"cursor": "int"},
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0.05),
        options={
            "url": "https://api.example.test/events",
            "pagination_param": "page",
            "records_path": "data.events",
            "max_pages": 3,
        },
    )
    runner = _local_runner(tmp_path)
    runner.state_store.save_checkpoint("api", "events", "9")
    metrics = runner.run(config)

    assert attempted_pages == ["1", "1", "2", "3"]
    assert metrics.checkpoint_after == "11"
    assert [row["id"] for row in _read_jsonl(tmp_path / "out" / "events.jsonl")] == ["first", "second"]


def test_postgres_releases_the_reader_when_a_consumer_stops_early(monkeypatch: pytest.MonkeyPatch) -> None:
    class Cursor:
        closed = False
        fetches = 0

        def __enter__(self) -> Cursor:
            return self

        def __exit__(self, *args: object) -> None:
            self.close()

        def close(self) -> None:
            self.closed = True

        def execute(self, query: object, args: object) -> None:
            pass

        def fetchmany(self, size: int) -> list[dict]:
            self.fetches += 1
            return [{"id": 1}] if self.fetches == 1 else []

    cursor = Cursor()

    class Connection:
        closed = False

        def __enter__(self) -> Connection:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def set_session(self, *, readonly: bool) -> None:
            pass

        def cursor(self, **kwargs: object) -> Cursor:
            return cursor

        def close(self) -> None:
            self.closed = True

    connection = Connection()
    monkeypatch.setattr(psycopg2, "connect", lambda *args, **kwargs: connection)
    config = ConnectorConfig(
        name="database",
        source_type="postgres",
        dataset_name="events",
        batch_size=1,
        options={"dsn": "dbname=source", "table": "public.events"},
    )
    batches = PostgresConnector(config).extract_batches()
    assert next(batches) == [{"id": 1}]
    assert cursor.fetches == 1
    batches.close()
    assert cursor.closed and connection.closed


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


def test_taxi_generator_is_deterministic_and_injects_requested_anomalies() -> None:
    start = datetime(2025, 2, 1, tzinfo=timezone.utc)
    baseline = {"duplicate_rate": 0.0, "malformed_rate": 0.0, "late_rate": 0.0, "schema_drift_rate": 0.0}

    def generate(**rates: float) -> list[dict]:
        return list(generate_taxi_trip_records(count=10, seed=102, start_time=start, **(baseline | rates)))

    trips = generate()
    assert trips == generate()
    assert len({trip["trip_id"] for trip in trips}) == 10
    assert all(datetime.fromisoformat(trip["tpep_pickup_datetime"]) >= start for trip in trips)
    assert len({trip["trip_id"] for trip in generate(duplicate_rate=1.0)}) == 1
    assert all(trip["VendorID"] == "INVALID_VENDOR" for trip in generate(malformed_rate=1.0))
    assert all(datetime.fromisoformat(trip["tpep_pickup_datetime"]) < start for trip in generate(late_rate=1.0))
    assert all(trip["dispatch_channel"] for trip in generate(schema_drift_rate=1.0))


@pytest.mark.parametrize("settings", [{"count": -1}, {"duplicate_rate": 1.1}, {"late_rate": float("nan")}])
def test_taxi_generator_rejects_invalid_counts_and_rates(settings: dict) -> None:
    with pytest.raises(ValueError):
        list(generate_taxi_trip_records(**settings))


def test_offline_samples_are_deterministic_and_use_distinct_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbid_network(*args: object, **kwargs: object) -> None:
        pytest.fail("Offline sample generation attempted a network request")

    monkeypatch.setattr(fetch_sample_data.requests, "get", forbid_network)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "fetch_sample_data",
            "--synthetic",
            "--raw-dir",
            str(tmp_path),
            "--year",
            "2024",
            "--month",
            "2",
            "--rows",
            "20",
        ],
    )
    fetch_sample_data.main()

    trips_path = tmp_path / "synthetic_yellow_tripdata_2024-02.parquet"
    weather_path = tmp_path / "synthetic_nyc_weather_2024_02.json"
    trips = pq.read_table(trips_path).to_pylist()
    weather = json.loads(weather_path.read_text())
    assert len(trips) == 20
    assert trips[0]["tpep_pickup_datetime"].startswith("2024-02-01")
    assert len(weather["hourly"]["time"]) == 29 * 24
    assert weather["hourly"]["time"][-1] == "2024-02-29T23:00"
    assert not (tmp_path / "yellow_tripdata_2024-02.parquet").exists()

    fetch_sample_data.main()
    assert pq.read_table(trips_path).to_pylist() == trips
    assert json.loads(weather_path.read_text()) == weather


def test_failed_public_download_does_not_produce_synthetic_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unavailable(*args: object, **kwargs: object) -> None:
        raise requests.ConnectionError("public source unavailable")

    monkeypatch.setattr(fetch_sample_data.requests, "get", unavailable)
    monkeypatch.setattr(sys, "argv", ["fetch_sample_data", "--raw-dir", str(tmp_path), "--skip-trips"])

    with pytest.raises(SystemExit) as exc:
        fetch_sample_data.main()

    assert exc.value.code != 0
    assert not (tmp_path / "taxi_zone_lookup.csv").exists()
    assert not (tmp_path / "nyc_weather_2025_01.json").exists()


def test_interrupted_download_preserves_existing_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class InterruptedResponse:
        def __enter__(self) -> InterruptedResponse:
            return self

        def __exit__(self, *args: object) -> None:
            pass

        def raise_for_status(self) -> None:
            pass

        def iter_content(self, chunk_size: int) -> Iterator[bytes]:
            yield b"incomplete data"
            raise requests.ConnectionError("connection closed")

    target = tmp_path / "lookup.csv"
    target.write_bytes(b"complete file")
    monkeypatch.setattr(fetch_sample_data.requests, "get", lambda *args, **kwargs: InterruptedResponse())

    with pytest.raises(requests.ConnectionError, match="connection closed"):
        fetch_sample_data._download_file(fetch_sample_data.TLC_ZONE_URL, target)

    assert target.read_bytes() == b"complete file"
    assert list(tmp_path.iterdir()) == [target]
