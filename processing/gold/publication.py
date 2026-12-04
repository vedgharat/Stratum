"""Build, validate, and atomically publish a group of Gold Iceberg tables."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import requests

from ingestion.logging_utils import get_logger
from processing.gold.build_gold import build_gold
from processing.maintenance.iceberg_ops import (
    nessie_assign_branch,
    nessie_create_branch,
    nessie_delete_branch,
    nessie_get_reference,
)
from quality.rules_config import QualityRule, default_lakehouse_rules
from quality.validator import DataQualityValidator, QualityStore

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def _session_on_ref(spark: SparkSession, ref: str, commit_hash: str | None = None) -> SparkSession:
    # A new SQL session has its own catalog plugins and uses the same Spark driver and executors.
    session = spark.newSession()
    session.conf.set("spark.sql.catalog.nessie.ref", ref)
    if commit_hash is None:
        session.conf.unset("spark.sql.catalog.nessie.ref.hash")
    else:
        session.conf.set("spark.sql.catalog.nessie.ref.hash", commit_hash)
    return session


def publish_gold(
    spark: SparkSession,
    run_id: str,
    *,
    target_ref: str,
    expected_hash: str,
    rules: list[QualityRule],
    store: QualityStore | None = None,
) -> dict[str, int]:
    nessie_uri = spark.conf.get("spark.sql.catalog.nessie.uri")
    stage = f"stratum-gold-{uuid4().hex}"
    branch = nessie_create_branch(stage, target_ref, nessie_uri, from_hash=expected_hash, exist_ok=False)
    stage_hash = None
    try:
        if branch["hash"] != expected_hash:
            raise RuntimeError("Gold staging branch was not created at the expected commit.")
        counts = build_gold(_session_on_ref(spark, stage), run_id)
        stage_hash = nessie_get_reference(stage, nessie_uri)["hash"]

        gold_rules = [rule for rule in rules if rule.dataset.startswith("nessie.gold.")]
        if not gold_rules:
            gold_rules = [rule for rule in default_lakehouse_rules() if rule.dataset.startswith("nessie.gold.")]
        validation = _session_on_ref(spark, stage, stage_hash)
        validator = DataQualityValidator(
            lambda sql: list(map(tuple, validation.sql(sql).collect())), store, dialect="spark",
        )
        validator.run_suite(rules=gold_rules, run_id=f"{run_id}-gold")

        # Fast-forward the entire catalog to the validated commit only if the target has not moved.
        try:
            nessie_assign_branch(target_ref, stage, nessie_uri, expected_hash=expected_hash, source_hash=stage_hash)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 409:
                raise RuntimeError(f"Nessie branch {target_ref!r} changed before Gold publication.") from exc
            raise
        logger.info(
            "Published Gold on Nessie branch %s at %s", target_ref, stage_hash,
            extra={"run_id": run_id, "layer": "gold"},
        )
        return counts
    finally:
        try:
            cleanup_hash = stage_hash or nessie_get_reference(stage, nessie_uri)["hash"]
            nessie_delete_branch(stage, nessie_uri, expected_hash=cleanup_hash)
        except (requests.RequestException, KeyError) as exc:
            logger.warning("Could not delete Gold staging branch %s: %s", stage, exc, extra={"run_id": run_id})
