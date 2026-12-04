"""Measure a local batch, replay, Gold query, and table storage from real services."""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import time
from collections import deque
from datetime import UTC, datetime
from pathlib import Path

from processing.trino import TrinoClient

COMPOSE = ["docker", "compose", "--profile", "core"]
FINGERPRINT = """
SELECT count(*), count(DISTINCT event_id), to_hex(checksum(event_id)), sum(total_amount)
FROM nessie.gold.fact_trips
"""


def output(command: list[str]) -> str:
    return subprocess.check_output(command, text=True, timeout=40).strip()


def report_failure(log: Path) -> None:
    # A Spark log can end with only the frames from its outer stack trace.
    values = list(os.environ.items())
    env_file = Path(".env")
    if env_file.is_file():
        for line in env_file.read_text().splitlines():
            if not line.lstrip().startswith("#"):
                name, _, value = line.partition("=")
                values.append((name.strip(), value.strip().strip("'\"")))
    secret_name = re.compile(r"PASS|SECRET|TOKEN|KEY", re.IGNORECASE)
    secrets = sorted(
        {value for name, value in values if value and secret_name.search(name)},
        key=len,
        reverse=True,
    )
    pattern = re.compile(
        r"ERROR|Exception|Caused by|could not evaluate|exit(?:ed)? (?:with |status |code )", re.IGNORECASE,
    )
    with log.open(errors="replace") as stream:
        details = deque((line.rstrip() for line in stream if pattern.search(line)), maxlen=32)
    for line in details:
        for secret in secrets:
            line = line.replace(secret, "[redacted]")
        print(f"benchmark | {line[:1200]}", flush=True)


def execute(command: list[str], log: Path, timeout: int = 7200) -> float:
    start = time.perf_counter()
    try:
        with log.open("w") as stream:
            subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=timeout)
    except subprocess.SubprocessError:
        report_failure(log)
        raise
    return time.perf_counter() - start


def reconcile(trino: TrinoClient, expected: tuple, operation: str) -> None:
    observed = trino.run(FINGERPRINT)[0]
    matches = observed[:3] == expected[:3] and abs(observed[3] - expected[3]) < 0.001
    if not matches:
        raise RuntimeError(f"Gold fingerprint changed after {operation}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results"))
    parser.add_argument("--raw-dir", type=Path, help="Fixture directory inside the mounted project")
    parser.add_argument("--query-runs", type=int, default=5)
    parser.add_argument("--compare-refresh", action="store_true", help="Also time a full Silver reprocessing batch.")
    options = parser.parse_args()
    if options.rows < 1 or options.query_runs < 1:
        parser.error("--rows and --query-runs must be positive")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    root = Path(__file__).resolve().parents[1]
    raw_dir = options.raw_dir or Path("data/raw/synthetic/benchmarks") / stamp
    if not raw_dir.resolve().is_relative_to(root):
        parser.error("--raw-dir must be inside the mounted project")
    mounted_raw_dir = raw_dir.resolve().relative_to(root)
    result_dir = options.output / stamp
    result_dir.mkdir(parents=True, exist_ok=False)

    hardware = json.loads(output([
        "docker", "info", "--format", '{"architecture":{{json .Architecture}},"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}}}',
    ]))
    workers = json.loads(output([*COMPOSE, "exec", "-T", "spark-master", "curl", "-fsS", "http://localhost:8080/json/"]))
    trino_address = output([*COMPOSE, "port", "trino", "8080"])
    trino = TrinoClient("data_analyst", base_url=f"http://{trino_address}")
    before_tables = trino.run(
        "SELECT count(*) FROM nessie.information_schema.tables WHERE table_schema='gold' AND table_name='fact_trips'"
    )[0][0]
    before_rows = trino.run(FINGERPRINT)[0][0] if before_tables else 0

    prefix = [*COMPOSE, "exec", "-T", "spark-master", "/opt/spark/bin/spark-submit", "/opt/stratum/processing/batch_pipeline.py"]
    flags = [
        "--raw-dir", str(mounted_raw_dir), "--limit-rows", "0",
        "--trips-file", "synthetic_yellow_tripdata_2025-01.parquet",
        "--weather-file", "synthetic_nyc_weather_2025_01.json",
        "--source-system", "synthetic_taxi",
    ]
    fixture_seconds = execute(
        [sys.executable, "-m", "scripts.fetch_sample_data", "--synthetic", "--rows", str(options.rows),
         "--raw-dir", str(raw_dir)],
        result_dir / "fixture.log",
    )
    batch_seconds = execute(prefix + flags + ["--run-id", f"benchmark-{stamp}"], result_dir / "batch.log")
    first = trino.run(FINGERPRINT)[0]
    if first[0] != first[1] or (before_rows == 0 and first[0] != options.rows):
        raise RuntimeError(f"Gold did not reconcile after batch: {first[:2]}")
    print(f"First batch reconciled {first[1]:,} distinct Gold events in {batch_seconds:.2f}s.", flush=True)
    replay_seconds = execute(prefix + flags + ["--run-id", f"benchmark-{stamp}-replay"], result_dir / "replay.log")
    reconcile(trino, first, "incremental replay")
    refresh_seconds = None
    if options.compare_refresh:
        refresh_seconds = execute(
            prefix + flags + ["--full-refresh", "--run-id", f"benchmark-{stamp}-refresh"],
            result_dir / "full-refresh.log",
        )
        reconcile(trino, first, "full Silver reprocessing")

    latencies = []
    sql = "SELECT trip_date, sum(trip_count) FROM nessie.gold.agg_daily_revenue GROUP BY trip_date ORDER BY trip_date"
    for _ in range(options.query_runs):
        start = time.perf_counter()
        trino.run(sql)
        latencies.append(time.perf_counter() - start)
    file_count, file_bytes = trino.run(
        'SELECT count(*), coalesce(sum(file_size_in_bytes),0) FROM nessie.gold."fact_trips$files"'
    )[0]
    result = {
        "recorded_at_utc": stamp, "host": platform.platform(), "docker": hardware,
        "compose_project": os.getenv("COMPOSE_PROJECT_NAME") or "Compose default",
        "spark_workers": [{key: worker[key] for key in ("cores", "memory", "state")} for worker in workers["workers"]],
        "requested_fixture_rows": options.rows,
        "fixture_seconds": fixture_seconds,
        "fixture_file_bytes": (raw_dir / "synthetic_yellow_tripdata_2025-01.parquet").stat().st_size,
        "gold_rows_before": before_rows,
        "gold_rows_after": first[0],
        "gold_distinct_events": first[1],
        "gold_event_checksum": first[2],
        "gold_revenue": first[3],
        "first_batch_wall_seconds": batch_seconds,
        "replay_wall_seconds": replay_seconds,
        "input_rows_per_batch_wall_second": options.rows / batch_seconds,
        "trino_query": sql,
        "trino_client_seconds_samples": latencies,
        "gold_data_files": file_count,
        "gold_data_file_bytes": file_bytes,
    }
    if refresh_seconds is not None:
        result["full_refresh_wall_seconds"] = refresh_seconds
    (result_dir / "results.json").write_text(json.dumps(result, indent=2) + "\n")
    print(result_dir / "results.json")


if __name__ == "__main__":
    main()
