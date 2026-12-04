"""Execute the TLC batch stages with one Spark driver and a persistent run record."""

from __future__ import annotations

import argparse
import os
import time
from contextlib import closing, contextmanager
from typing import Iterator

import psycopg2
from pyspark.sql import SparkSession

from ingestion.config import get_settings
from ingestion.connectors.base import IngestionMetrics
from ingestion.connectors.checkpoint import StateStore
from ingestion.logging_utils import get_logger, new_run_id
from processing.bronze.ingest_bronze import add_input_options, run_bronze
from processing.gold.publication import publish_gold
from processing.maintenance.iceberg_ops import nessie_get_reference
from processing.silver.transform_silver import run_silver
from processing.spark_session import build_spark_session
from processing.trino import TrinoClient
from quality.rules_config import load_rules
from quality.validator import DataQualityValidator, QualityStore

logger = get_logger(__name__)
SILVER_TRIPS = "nessie.silver.taxi_trips_clean"


@contextmanager
def lock_batch(dsn: str, ref: str) -> Iterator[None]:
    with closing(psycopg2.connect(dsn, connect_timeout=5)) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (f"stratum:taxi-batch:{ref}",))
            if not cursor.fetchone()[0]:
                raise RuntimeError("A batch job is already running on this Nessie reference.")
        yield


def run_batch(
    spark: SparkSession, args: argparse.Namespace, run_id: str, dsn: str, ref: str
) -> dict[str, dict[str, int]]:
    results = {}
    metrics = IngestionMetrics(run_id=run_id, dataset_name="taxi_trips", source_type=args.source_system)
    clock_start = time.monotonic()
    with lock_batch(dsn, ref):
        audit = StateStore(pg_dsn=dsn)
        metrics.status = "running"
        audit.record_audit(metrics, connector_name="spark_taxi_batch", mode=args.stage)
        try:
            if args.stage in ("all", "bronze") and not args.skip_bronze:
                bronze = run_bronze(spark, args, run_id)
                results["bronze"] = bronze
                metrics.records_read = bronze["trips"] + bronze["quarantined"]
                metrics.records_valid = bronze["trips"]
                metrics.records_quarantined = bronze["quarantined"]
            if args.stage in ("all", "silver"):
                results["silver"] = run_silver(spark, run_id, args.full_refresh)
            if args.stage in ("all", "quality", "gold"):
                store = QualityStore(dsn)
                validator = DataQualityValidator(TrinoClient("data_engineer").run, store)
                rules = load_rules(os.getenv("QUALITY_RULES_FILE"))
                target = None if args.stage == "quality" else nessie_get_reference(
                    ref, spark.conf.get("spark.sql.catalog.nessie.uri"),
                )
                if target is not None and target["type"] != "BRANCH":
                    raise ValueError(f"Gold publication requires a Nessie branch, got {ref!r}.")
                validator.run_suite(rules=rules, dataset_filter=SILVER_TRIPS, run_id=f"{run_id}-silver")
                if target is not None:
                    results["gold"] = publish_gold(
                        spark, run_id, target_ref=ref, expected_hash=target["hash"],
                        rules=rules, store=store,
                    )
            metrics.status = "success"
        except Exception as exc:
            metrics.status = "failed"
            metrics.error_message = str(exc)[:2000]
            raise
        finally:
            metrics.duration_seconds = time.monotonic() - clock_start
            audit.record_audit(metrics, connector_name="spark_taxi_batch", mode=args.stage)
    return results


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_input_options(parser)
    parser.add_argument("--run-id")
    parser.add_argument("--stage", choices=("all", "bronze", "silver", "quality", "gold"), default="all")
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--skip-bronze", action="store_true")
    args = parser.parse_args(argv)
    settings = get_settings()
    run_id = args.run_id or new_run_id("batch")
    spark = build_spark_session("stratum-taxi-batch")
    try:
        result = run_batch(spark, args, run_id, settings.postgres.dsn, settings.nessie.default_ref)
        logger.info("Batch finished: %s", result, extra={"run_id": run_id, "stage": args.stage})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
