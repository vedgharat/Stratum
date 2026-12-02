"""PostgreSQL metadata, ownership, tagging, classification, and table/column lineage registry."""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

DEFAULT_DATASET_GOVERNANCE: List[Dict[str, Any]] = [
    {
        "fqn": "nessie.bronze.taxi_trips_raw",
        "layer": "bronze",
        "owner": "data-platform-eng",
        "classification": "INTERNAL",
        "tags": ["nyc-tlc", "raw", "immutable", "medallion-bronze"],
        "description": "Immutable raw NYC yellow taxi trip records with original JSON payload and ingestion audit metadata.",
        "column_descriptions": {
            "event_id": "Deterministic SHA-256 event identifier used for idempotent MERGE.",
            "raw_payload": "Original unparsed source record serialized as JSON.",
            "tpep_pickup_datetime": "Raw pickup timestamp from TLC source.",
            "total_amount": "Raw total fare charged to passenger.",
        },
    },
    {
        "fqn": "nessie.bronze.taxi_trips_stream",
        "layer": "bronze",
        "owner": "streaming-eng",
        "classification": "INTERNAL",
        "tags": ["kafka", "streaming", "raw", "medallion-bronze"],
        "description": "Real-time taxi trip events ingested via Kafka KRaft and Spark Structured Streaming.",
        "column_descriptions": {
            "event_id": "Unique streaming event key.",
            "kafka_offset": "Source Kafka partition offset.",
        },
    },
    {
        "fqn": "nessie.bronze.taxi_zones_raw",
        "layer": "bronze",
        "owner": "data-platform-eng",
        "classification": "PUBLIC",
        "tags": ["reference", "geo", "nyc-tlc"],
        "description": "NYC TLC taxi zone geographic lookup table.",
        "column_descriptions": {"location_id": "TLC Taxi Zone numeric identifier."},
    },
    {
        "fqn": "nessie.bronze.weather_hourly_raw",
        "layer": "bronze",
        "owner": "data-platform-eng",
        "classification": "PUBLIC",
        "tags": ["weather", "open-meteo", "external-api"],
        "description": "Hourly historical NYC weather observations from Open-Meteo.",
        "column_descriptions": {"weather_ts": "Observation timestamp in UTC."},
    },
    {
        "fqn": "nessie.silver.taxi_trips_clean",
        "layer": "silver",
        "owner": "analytics-eng",
        "classification": "INTERNAL",
        "tags": ["cleaned", "deduplicated", "enriched", "medallion-silver"],
        "description": "Cleaned, deduplicated, UTC-normalized taxi trips enriched with borough, zone, and weather context.",
        "column_descriptions": {
            "event_id": "Unique deduplicated trip identifier.",
            "trip_duration_minutes": "Normalized trip duration in minutes.",
            "avg_speed_mph": "Calculated average trip speed in miles per hour.",
            "referential_valid": "Whether pickup and dropoff location IDs match known TLC zones.",
        },
    },
    {
        "fqn": "nessie.silver.dim_taxi_zones_scd2",
        "layer": "silver",
        "owner": "analytics-eng",
        "classification": "PUBLIC",
        "tags": ["scd2", "dimension", "medallion-silver"],
        "description": "Slowly Changing Dimension Type 2 history for NYC TLC taxi zones.",
        "column_descriptions": {"zone_sk": "Surrogate key per zone version."},
    },
    {
        "fqn": "nessie.gold.fact_trips",
        "layer": "gold",
        "owner": "bi-analytics",
        "classification": "INTERNAL",
        "tags": ["star-schema", "fact", "bi-ready", "medallion-gold"],
        "description": "Star-schema fact table of validated taxi trips partitioned by day and pickup zone bucket.",
        "column_descriptions": {"total_amount": "Total revenue collected per trip (USD)."},
    },
    {
        "fqn": "nessie.gold.dim_zone",
        "layer": "gold",
        "owner": "bi-analytics",
        "classification": "PUBLIC",
        "tags": ["star-schema", "dimension", "bi-ready"],
        "description": "Conformed taxi zone dimension.",
        "column_descriptions": {"is_airport": "True for JFK, LaGuardia, and Newark airports."},
    },
    {
        "fqn": "nessie.gold.dim_payment_method",
        "layer": "gold",
        "owner": "bi-analytics",
        "classification": "PUBLIC",
        "tags": ["star-schema", "dimension", "bi-ready"],
        "description": "Conformed payment method dimension.",
        "column_descriptions": {"is_electronic": "True for electronic/card payments."},
    },
    {
        "fqn": "nessie.gold.agg_hourly_demand",
        "layer": "gold",
        "owner": "bi-analytics",
        "classification": "INTERNAL",
        "tags": ["kpi", "aggregation", "bi-ready", "medallion-gold"],
        "description": "Hourly trip demand, revenue, and tip metrics by pickup zone and weather condition.",
        "column_descriptions": {"trip_count": "Total trips starting in the hour and pickup zone."},
    },
    {
        "fqn": "nessie.gold.agg_daily_revenue",
        "layer": "gold",
        "owner": "finance-analytics",
        "classification": "CONFIDENTIAL",
        "tags": ["revenue", "finance", "bi-ready", "medallion-gold"],
        "description": "Daily revenue breakdown by payment method and airport flag.",
        "column_descriptions": {"total_revenue": "Total daily revenue in USD."},
    },
    {
        "fqn": "nessie.gold.agg_airport_metrics",
        "layer": "gold",
        "owner": "bi-analytics",
        "classification": "INTERNAL",
        "tags": ["airport", "kpi", "bi-ready"],
        "description": "Daily arrival and departure metrics for JFK, LaGuardia, and Newark airports.",
        "column_descriptions": {"airport_zone": "Airport terminal zone name."},
    },
    {
        "fqn": "nessie.gold.agg_weather_demand_correlation",
        "layer": "gold",
        "owner": "data-science",
        "classification": "INTERNAL",
        "tags": ["weather", "correlation", "bi-ready"],
        "description": "Trip demand, fare, and speed correlation across weather and temperature buckets.",
        "column_descriptions": {"avg_trips_per_hour": "Average hourly trips under weather condition."},
    },
    {
        "fqn": "nessie.gold.stream_window_metrics",
        "layer": "gold",
        "owner": "streaming-eng",
        "classification": "INTERNAL",
        "tags": ["streaming", "real-time", "windowed"],
        "description": "5-minute tumbling watermarked streaming metrics per pickup zone.",
        "column_descriptions": {"window_start": "Event-time 5-minute window start."},
    },
]

DEFAULT_LINEAGE_EDGES: List[Dict[str, Any]] = [
    {
        "upstream": "nessie.bronze.taxi_trips_raw",
        "downstream": "nessie.silver.taxi_trips_clean",
        "pipeline": "silver_transform",
        "column_mappings": [
            {"from": "event_id", "to": "event_id"},
            {"from": "tpep_pickup_datetime", "to": "pickup_ts"},
            {"from": "tpep_dropoff_datetime", "to": "dropoff_ts"},
            {"from": "trip_distance", "to": "trip_distance_miles"},
            {"from": "fare_amount", "to": "fare_amount"},
            {"from": "total_amount", "to": "total_amount"},
        ],
    },
    {
        "upstream": "nessie.bronze.taxi_zones_raw",
        "downstream": "nessie.silver.taxi_trips_clean",
        "pipeline": "silver_transform (broadcast join)",
        "column_mappings": [
            {"from": "borough", "to": "pu_borough"},
            {"from": "zone", "to": "pu_zone"},
        ],
    },
    {
        "upstream": "nessie.bronze.taxi_zones_raw",
        "downstream": "nessie.silver.dim_taxi_zones_scd2",
        "pipeline": "silver_scd2_zones",
        "column_mappings": [{"from": "location_id", "to": "location_id"}],
    },
    {
        "upstream": "nessie.bronze.weather_hourly_raw",
        "downstream": "nessie.silver.taxi_trips_clean",
        "pipeline": "silver_transform (broadcast join)",
        "column_mappings": [
            {"from": "temperature_2m", "to": "temperature_c"},
            {"from": "precipitation", "to": "precipitation_mm"},
        ],
    },
    {
        "upstream": "nessie.silver.taxi_trips_clean",
        "downstream": "nessie.gold.fact_trips",
        "pipeline": "gold_star_schema",
        "column_mappings": [
            {"from": "event_id", "to": "event_id"},
            {"from": "total_amount", "to": "total_amount"},
        ],
    },
    {
        "upstream": "nessie.silver.taxi_zones_clean",
        "downstream": "nessie.gold.dim_zone",
        "pipeline": "gold_star_schema",
        "column_mappings": [{"from": "location_id", "to": "location_id"}],
    },
    {
        "upstream": "nessie.silver.taxi_trips_clean",
        "downstream": "nessie.gold.agg_hourly_demand",
        "pipeline": "gold_aggregations",
        "column_mappings": [
            {"from": "pickup_hour", "to": "pickup_hour"},
            {"from": "total_amount", "to": "total_revenue"},
        ],
    },
    {
        "upstream": "nessie.silver.taxi_trips_clean",
        "downstream": "nessie.gold.agg_daily_revenue",
        "pipeline": "gold_aggregations",
        "column_mappings": [
            {"from": "trip_date", "to": "trip_date"},
            {"from": "total_amount", "to": "total_revenue"},
        ],
    },
    {
        "upstream": "nessie.silver.taxi_trips_clean",
        "downstream": "nessie.gold.agg_airport_metrics",
        "pipeline": "gold_aggregations",
        "column_mappings": [
            {"from": "pu_zone", "to": "airport_zone"},
            {"from": "total_amount", "to": "total_revenue"},
        ],
    },
    {
        "upstream": "nessie.silver.taxi_trips_clean",
        "downstream": "nessie.gold.agg_weather_demand_correlation",
        "pipeline": "gold_aggregations",
        "column_mappings": [
            {"from": "weather_condition", "to": "weather_condition"},
            {"from": "avg_speed_mph", "to": "avg_speed_mph"},
        ],
    },
    {
        "upstream": "nessie.bronze.taxi_trips_stream",
        "downstream": "nessie.gold.stream_window_metrics",
        "pipeline": "spark_structured_streaming",
        "column_mappings": [
            {"from": "pickup_ts", "to": "window_start"},
            {"from": "total_amount", "to": "total_revenue"},
        ],
    },
]


class GovernanceRegistry:
    """Stores dataset governance metadata and lineage edges in PostgreSQL."""

    def __init__(self, pg_dsn: str) -> None:
        self.pg_dsn = pg_dsn
        self._ensure_tables()
        self.seed_defaults()

    def _connect(self) -> Any:
        import psycopg2

        return psycopg2.connect(self.pg_dsn)

    def _ensure_tables(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS governance_datasets (
                    fqn TEXT PRIMARY KEY,
                    layer TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    classification TEXT NOT NULL DEFAULT 'INTERNAL',
                    tags JSONB NOT NULL DEFAULT '[]'::jsonb,
                    description TEXT NOT NULL DEFAULT '',
                    column_descriptions JSONB NOT NULL DEFAULT '{}'::jsonb,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                CREATE TABLE IF NOT EXISTS governance_lineage (
                    upstream_fqn TEXT NOT NULL,
                    downstream_fqn TEXT NOT NULL,
                    pipeline_name TEXT NOT NULL,
                    column_mappings JSONB NOT NULL DEFAULT '[]'::jsonb,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (upstream_fqn, downstream_fqn)
                );
                """
            )
            conn.commit()

    def seed_defaults(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            for item in DEFAULT_DATASET_GOVERNANCE:
                cur.execute(
                    """
                    INSERT INTO governance_datasets (
                        fqn, layer, owner, classification, tags, description, column_descriptions
                    ) VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s::jsonb)
                    ON CONFLICT (fqn) DO NOTHING
                    """,
                    (
                        item["fqn"],
                        item["layer"],
                        item["owner"],
                        item["classification"],
                        json.dumps(item["tags"]),
                        item["description"],
                        json.dumps(item["column_descriptions"]),
                    ),
                )
            for edge in DEFAULT_LINEAGE_EDGES:
                cur.execute(
                    """
                    INSERT INTO governance_lineage (
                        upstream_fqn, downstream_fqn, pipeline_name, column_mappings
                    ) VALUES (%s, %s, %s, %s::jsonb)
                    ON CONFLICT (upstream_fqn, downstream_fqn) DO NOTHING
                    """,
                    (
                        edge["upstream"],
                        edge["downstream"],
                        edge["pipeline"],
                        json.dumps(edge["column_mappings"]),
                    ),
                )
            conn.commit()

    def list_datasets(self, search: Optional[str] = None, classification: Optional[str] = None) -> List[Dict[str, Any]]:
        import psycopg2.extras

        clauses: List[str] = []
        params: List[Any] = []
        if search:
            clauses.append(
                "(fqn ILIKE %s OR description ILIKE %s OR owner ILIKE %s OR tags::text ILIKE %s)"
            )
            like = f"%{search}%"
            params.extend([like, like, like, like])
        if classification:
            clauses.append("classification = %s")
            params.append(classification)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(f"SELECT * FROM governance_datasets {where_sql} ORDER BY fqn", params)
            return [dict(r) for r in cur.fetchall()]

    def update_dataset(
        self,
        fqn: str,
        owner: Optional[str] = None,
        classification: Optional[str] = None,
        tags: Optional[List[str]] = None,
        description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
    ) -> Optional[Dict[str, Any]]:
        import psycopg2.extras

        with self._connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM governance_datasets WHERE fqn = %s", (fqn,))
            existing = cur.fetchone()
            if not existing:
                return None
            cur.execute(
                """
                UPDATE governance_datasets
                SET owner = %s,
                    classification = %s,
                    tags = %s::jsonb,
                    description = %s,
                    column_descriptions = %s::jsonb,
                    updated_at = NOW()
                WHERE fqn = %s
                RETURNING *
                """,
                (
                    owner if owner is not None else existing["owner"],
                    classification if classification is not None else existing["classification"],
                    json.dumps(tags if tags is not None else existing["tags"]),
                    description if description is not None else existing["description"],
                    json.dumps(
                        column_descriptions if column_descriptions is not None else existing["column_descriptions"]
                    ),
                    fqn,
                ),
            )
            conn.commit()
            row = cur.fetchone()
            return dict(row) if row else None

    def get_lineage_graph(self, dataset_fqn: Optional[str] = None) -> Dict[str, Any]:
        import psycopg2.extras

        with self._connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT fqn, layer, owner, classification, tags, description FROM governance_datasets ORDER BY fqn")
            nodes = [dict(r) for r in cur.fetchall()]
            if dataset_fqn:
                cur.execute(
                    """
                    SELECT upstream_fqn, downstream_fqn, pipeline_name, column_mappings
                    FROM governance_lineage
                    WHERE upstream_fqn = %s OR downstream_fqn = %s
                    """,
                    (dataset_fqn, dataset_fqn),
                )
            else:
                cur.execute(
                    "SELECT upstream_fqn, downstream_fqn, pipeline_name, column_mappings FROM governance_lineage"
                )
            edges = [dict(r) for r in cur.fetchall()]
        return {"nodes": nodes, "edges": edges}
