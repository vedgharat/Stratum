"""Run Gold write, conflict, and recovery checks inside the real Spark cluster."""

from __future__ import annotations

from unittest.mock import patch
from uuid import uuid4

import requests
from pyspark.sql import SparkSession

from ingestion.config import get_settings
from processing.gold import publication
from processing.maintenance.iceberg_ops import (
    nessie_assign_branch,
    nessie_create_branch,
    nessie_delete_branch,
    nessie_get_reference,
)
from processing.spark_session import build_spark_session
from quality.rules_config import default_lakehouse_rules
from quality.validator import QualityStore


def _data_signature(spark: SparkSession) -> tuple[int, float, int, float]:
    row = spark.sql(
        """
        SELECT facts.trips, facts.revenue, daily.trips, daily.revenue FROM
            (SELECT COUNT(*) AS trips, ROUND(SUM(total_amount), 2) AS revenue FROM nessie.gold.fact_trips) facts
        CROSS JOIN
            (SELECT SUM(trip_count) AS trips, ROUND(SUM(total_revenue), 2) AS revenue
             FROM nessie.gold.agg_daily_revenue) daily
        """
    ).first()
    return int(row[0]), float(row[1]), int(row[2]), float(row[3])


def run_scenario(spark: SparkSession, ref: str, uri: str, store: QualityStore) -> None:
    rules = default_lakehouse_rules()
    target = spark.newSession()
    target.conf.set("spark.sql.catalog.nessie.ref", ref)
    before = _data_signature(target)
    target.sql("UPDATE nessie.silver.taxi_trips_clean SET total_amount = total_amount + 100.0").collect()
    base_hash = nessie_get_reference(ref, uri)["hash"]
    first_commit: tuple[str, str] | None = None

    def fail_after_first_write(stage: SparkSession, _run_id: str) -> None:
        nonlocal first_commit
        stage_ref = stage.conf.get("spark.sql.catalog.nessie.ref")
        stage.sql("UPDATE nessie.gold.fact_trips SET total_amount = total_amount + 25.0").collect()
        first_commit = (stage_ref, nessie_get_reference(stage_ref, uri)["hash"])
        assert first_commit[1] != base_hash
        assert nessie_get_reference(ref, uri)["hash"] == base_hash
        raise RuntimeError("Injected failure after a staged Gold write")

    with patch.object(publication, "build_gold", side_effect=fail_after_first_write):
        try:
            publication.publish_gold(
                spark, f"{ref}-interrupted", target_ref=ref, expected_hash=base_hash, rules=rules, store=store,
            )
        except RuntimeError as exc:
            assert str(exc) == "Injected failure after a staged Gold write"
        else:
            raise AssertionError("Gold publication succeeded after an injected write failure")
    assert first_commit is not None
    try:
        nessie_get_reference(first_commit[0], uri)
    except requests.HTTPError as exc:
        assert exc.response is not None and exc.response.status_code == 404
    else:
        raise AssertionError("The interrupted publication left its staging branch")
    assert nessie_get_reference(ref, uri)["hash"] == base_hash
    assert _data_signature(target) == before

    external_head: str | None = None
    namespace = f"concurrent_{uuid4().hex[:10]}"

    def interleave_other_write(branch, stage, nessie_uri, *, expected_hash, source_hash):
        nonlocal external_head
        assert nessie_get_reference(ref, uri)["hash"] == base_hash
        target.sql(f"CREATE NAMESPACE nessie.{namespace}").collect()
        external_head = nessie_get_reference(ref, uri)["hash"]
        assert external_head != base_hash
        return nessie_assign_branch(branch, stage, nessie_uri, expected_hash=expected_hash, source_hash=source_hash)

    with patch.object(publication, "nessie_assign_branch", side_effect=interleave_other_write):
        try:
            publication.publish_gold(
                spark, f"{ref}-conflict", target_ref=ref, expected_hash=base_hash, rules=rules, store=store,
            )
        except RuntimeError as exc:
            assert "changed before Gold publication" in str(exc)
            assert isinstance(exc.__cause__, requests.HTTPError) and exc.__cause__.response.status_code == 409
        else:
            raise AssertionError("Gold publication overwrote a concurrent catalog commit")
    assert external_head is not None
    assert nessie_get_reference(ref, uri)["hash"] == external_head
    assert _data_signature(target) == before

    counts = publication.publish_gold(
        spark, f"{ref}-retry", target_ref=ref, expected_hash=external_head, rules=rules, store=store,
    )
    assert set(counts) == {
        "dim_zone", "dim_payment_method", "fact_trips", "agg_hourly_demand", "agg_daily_revenue",
        "agg_airport_metrics", "agg_weather_demand_correlation",
    }
    assert nessie_get_reference(ref, uri)["hash"] != external_head
    promoted = spark.newSession()
    promoted.conf.set("spark.sql.catalog.nessie.ref", ref)
    assert promoted.catalog.databaseExists(f"nessie.{namespace}")
    fact_count, fact_revenue, daily_count, daily_revenue = _data_signature(promoted)
    assert fact_count == counts["fact_trips"] == daily_count == before[0] > 0
    assert abs(fact_revenue - (before[1] + 100.0 * fact_count)) < 0.01
    assert abs(fact_revenue - daily_revenue) < 0.1


def main() -> None:
    settings = get_settings()
    uri, target = settings.nessie.uri, settings.nessie.default_ref
    ref = f"verify-gold-{uuid4().hex[:12]}"
    nessie_create_branch(ref, target, uri, exist_ok=False)
    try:
        spark = build_spark_session("stratum-verify-gold-publication")
        try:
            run_scenario(spark, ref, uri, QualityStore(settings.postgres.dsn))
        finally:
            spark.stop()
    finally:
        nessie_delete_branch(ref, uri, expected_hash=nessie_get_reference(ref, uri)["hash"])


if __name__ == "__main__":
    main()
