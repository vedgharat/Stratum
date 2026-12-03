"""Exercise orchestration's runtime argument validation and command boundaries."""

from __future__ import annotations

from pathlib import Path

import pytest

from orchestration.runtime import batch_args, maintenance_args, spark_command


def _sample_inputs(raw_dir: Path, month: str, synthetic: bool = True) -> None:
    raw_dir.mkdir(parents=True)
    prefix = "synthetic_" if synthetic else ""
    for file_name in (
        "taxi_zone_lookup.csv",
        f"{prefix}yellow_tripdata_{month}.parquet",
        f"{prefix}nyc_weather_{month.replace('-', '_')}.json",
    ):
        (raw_dir / file_name).touch()


def test_backfill_chooses_requested_tlc_month_and_keeps_auditable_stage(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _sample_inputs(root, "2024-02", synthetic=False)
    options = {"source": "tlc", "year": 2024, "month": 2, "limit_rows": 150, "full_refresh": True}

    args = batch_args(options, raw_root=root, stage="silver", run_id="taxi_backfill:manual-1")

    assert args == [
        "--stage", "silver", "--run-id", "taxi_backfill:manual-1", "--raw-dir", str(root),
        "--trips-file", "yellow_tripdata_2024-02.parquet", "--weather-file", "nyc_weather_2024_02.json",
        "--source-system", "nyc_tlc_yellow", "--limit-rows", "150", "--full-refresh",
    ]


def test_offline_batches_are_labeled_and_use_synthetic_subdirectory(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _sample_inputs(root / "synthetic", "2025-01")

    args = batch_args({}, raw_root=root, stage="bronze", run_id="test")

    assert args[args.index("--raw-dir") + 1] == str(root / "synthetic")
    assert args[args.index("--trips-file") + 1] == "synthetic_yellow_tripdata_2025-01.parquet"
    assert args[args.index("--source-system") + 1] == "synthetic_taxi"


@pytest.mark.parametrize("option", [{"raw_dir": "../outside"}, {"trips_file": "/private/sample.parquet"}])
def test_batch_options_are_confined_to_mounted_raw_data(tmp_path: Path, option: dict) -> None:
    root = tmp_path / "raw"
    _sample_inputs(root / "synthetic", "2025-01")

    with pytest.raises(ValueError):
        batch_args(option, raw_root=root, stage="bronze", run_id="test")


def test_batch_rejects_a_file_that_links_outside_the_raw_root(tmp_path: Path) -> None:
    root = tmp_path / "raw"
    _sample_inputs(root / "synthetic", "2025-01")
    external = tmp_path / "external.parquet"
    external.touch()
    (root / "synthetic" / "external.parquet").symlink_to(external)

    with pytest.raises(ValueError):
        batch_args({"trips_file": "external.parquet"}, raw_root=root, stage="bronze", run_id="test")


def test_rollback_passes_the_full_snapshot_id_without_numeric_rounding() -> None:
    args = maintenance_args(
        {"action": "rollback", "table": "nessie.gold.fact_trips", "snapshot_id": "9223372036854775807"},
        run_id="maintenance:test",
    )
    assert args == [
        "--action", "rollback", "--run-id", "maintenance:test",
        "--tables", "nessie.gold.fact_trips", "--snapshot-id", "9223372036854775807",
    ]


@pytest.mark.parametrize(
    "config",
    [
        {"action": "rollback", "table": "nessie.gold.fact_trips"},
        {"action": "rollback", "tables": ["nessie.gold.fact_trips", "nessie.gold.dim_zone"], "snapshot_id": "17"},
        {"action": "rollback", "table": "nessie.gold.fact_trips", "snapshot_id": "9223372036854775808"},
        {"action": "compact", "table": "nessie.gold.wrong-name"},
    ],
)
def test_maintenance_rejects_invalid_parameters(config: dict) -> None:
    with pytest.raises(ValueError):
        maintenance_args(config, run_id="maintenance:test")


def test_spark_command_addresses_the_scheduler_and_caps_executor_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    monkeypatch.setenv("STRATUM_SPARK_DRIVER_HOST", "airflow-scheduler")
    command = spark_command("processing/batch_pipeline.py", ["--stage", "bronze"])

    assert command[command.index("--master") + 1] == "spark://spark-master:7077"
    assert "spark.driver.host=airflow-scheduler" in command
    assert "spark.driver.bindAddress=0.0.0.0" in command
    assert "spark.cores.max=1" in command
    assert command[-3:] == ["/opt/stratum/processing/batch_pipeline.py", "--stage", "bronze"]
