"""Default data quality rule suites for Bronze, Silver, and Gold lakehouse datasets."""

from __future__ import annotations

from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional
from pydantic import BaseModel, Field, TypeAdapter


class GateSeverity(str, Enum):
    WARN = "warn"
    QUARANTINE = "quarantine"
    BLOCK = "block"


class RuleType(str, Enum):
    SCHEMA = "schema"
    NULL_THRESHOLD = "null_threshold"
    UNIQUENESS = "uniqueness"
    RANGE = "range"
    ACCEPTED_VALUES = "accepted_values"
    REFERENTIAL_INTEGRITY = "referential_integrity"
    FRESHNESS = "freshness"
    VOLUME_ANOMALY = "volume_anomaly"
    DISTRIBUTION_DRIFT = "distribution_drift"
    DUPLICATE_CHECK = "duplicate_check"
    CUSTOM_SQL = "custom_sql"
    RECONCILIATION = "reconciliation"


class QualityRule(BaseModel):
    rule_id: str
    name: str
    rule_type: RuleType
    dataset: str
    severity: GateSeverity = GateSeverity.BLOCK
    column: Optional[str] = None
    params: Dict[str, Any] = Field(default_factory=dict)
    description: str = ""


def load_rules(path: str | None = None) -> list[QualityRule]:
    if not path:
        return default_lakehouse_rules()
    rules = TypeAdapter(list[QualityRule]).validate_json(Path(path).read_text(encoding="utf-8"))
    if not rules:
        raise ValueError("A configured quality suite must contain at least one rule.")
    return rules


def default_lakehouse_rules() -> List[QualityRule]:
    """Return built-in quality rules across Bronze, Silver, and Gold datasets."""
    return [
        QualityRule(
            rule_id="silver_trips_schema",
            name="Silver Taxi Trips Required Columns",
            rule_type=RuleType.SCHEMA,
            dataset="nessie.silver.taxi_trips_clean",
            severity=GateSeverity.BLOCK,
            params={
                "expected_columns": [
                    "event_id",
                    "pickup_ts",
                    "dropoff_ts",
                    "pu_location_id",
                    "do_location_id",
                    "fare_amount",
                    "total_amount",
                ]
            },
            description="Ensures core Silver schema contract is intact before Gold build.",
        ),
        QualityRule(
            rule_id="silver_trips_unique_event",
            name="Silver Event ID Uniqueness",
            rule_type=RuleType.UNIQUENESS,
            dataset="nessie.silver.taxi_trips_clean",
            column="event_id",
            severity=GateSeverity.BLOCK,
            description="Verifies deduplication eliminated duplicate event_ids.",
        ),
        QualityRule(
            rule_id="silver_trips_null_total",
            name="Silver Total Amount Null Threshold <= 0.1%",
            rule_type=RuleType.NULL_THRESHOLD,
            dataset="nessie.silver.taxi_trips_clean",
            column="total_amount",
            severity=GateSeverity.BLOCK,
            params={"max_null_pct": 0.1},
        ),
        QualityRule(
            rule_id="silver_trips_fare_range",
            name="Silver Fare Amount Within [0, 2500]",
            rule_type=RuleType.RANGE,
            dataset="nessie.silver.taxi_trips_clean",
            column="fare_amount",
            severity=GateSeverity.QUARANTINE,
            params={"min_value": 0.0, "max_value": 2500.0},
        ),
        QualityRule(
            rule_id="silver_trips_payment_accepted",
            name="Silver Accepted Payment Types",
            rule_type=RuleType.ACCEPTED_VALUES,
            dataset="nessie.silver.taxi_trips_clean",
            column="payment_type",
            severity=GateSeverity.WARN,
            params={"accepted_values": [1, 2, 3, 4, 5, 6]},
        ),
        QualityRule(
            rule_id="silver_trips_pu_ref_integrity",
            name="Silver Pickup Location Referential Integrity",
            rule_type=RuleType.REFERENTIAL_INTEGRITY,
            dataset="nessie.silver.taxi_trips_clean",
            column="pu_location_id",
            severity=GateSeverity.WARN,
            params={"ref_dataset": "nessie.silver.taxi_zones_clean", "ref_column": "location_id"},
        ),
        QualityRule(
            rule_id="silver_trips_volume_check",
            name="Silver Volume Minimum Threshold",
            rule_type=RuleType.VOLUME_ANOMALY,
            dataset="nessie.silver.taxi_trips_clean",
            severity=GateSeverity.BLOCK,
            params={"min_rows": 1, "max_zscore": 4.0},
        ),
        QualityRule(
            rule_id="silver_trips_freshness",
            name="Silver Pipeline Freshness",
            rule_type=RuleType.FRESHNESS,
            dataset="nessie.silver.taxi_trips_clean",
            column="silver_processed_at",
            severity=GateSeverity.WARN,
            params={"max_age_hours": 48},
        ),
        QualityRule(
            rule_id="silver_trips_fare_drift",
            name="Silver Mean Fare Drift Guard",
            rule_type=RuleType.DISTRIBUTION_DRIFT,
            dataset="nessie.silver.taxi_trips_clean",
            column="fare_amount",
            severity=GateSeverity.WARN,
            params={"baseline_mean": 19.5, "max_relative_shift": 0.75},
        ),
        QualityRule(
            rule_id="gold_fact_reconciliation",
            name="Silver-to-Gold Fact Trip Count & Revenue Reconciliation",
            rule_type=RuleType.RECONCILIATION,
            dataset="nessie.gold.fact_trips",
            severity=GateSeverity.BLOCK,
            params={
                "source_dataset": "nessie.silver.taxi_trips_clean",
                "metric_column": "total_amount",
                "max_diff_pct": 0.01,
            },
        ),
        QualityRule(
            rule_id="gold_daily_rev_non_negative",
            name="Gold Daily Revenue Non-Negative SQL Rule",
            rule_type=RuleType.CUSTOM_SQL,
            dataset="nessie.gold.agg_daily_revenue",
            severity=GateSeverity.BLOCK,
            params={
                "sql": "SELECT COUNT(*) FROM nessie.gold.agg_daily_revenue WHERE total_revenue < 0 OR trip_count <= 0"
            },
        ),
    ]
