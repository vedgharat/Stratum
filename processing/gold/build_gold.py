"""Gold layer star schema and business-ready analytical tables."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from ingestion.logging_utils import get_logger, new_run_id
from processing.spark_session import build_spark_session

logger = get_logger(__name__)


def ensure_gold_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.dim_zone (
            location_id INT,
            borough STRING,
            zone STRING,
            service_zone STRING,
            is_airport BOOLEAN
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.dim_payment_method (
            payment_type INT,
            payment_method_name STRING,
            is_electronic BOOLEAN
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.fact_trips (
            event_id STRING,
            trip_id STRING,
            pickup_ts TIMESTAMP,
            dropoff_ts TIMESTAMP,
            pickup_hour TIMESTAMP,
            trip_date DATE,
            pu_location_id INT,
            do_location_id INT,
            payment_type INT,
            vendor_id INT,
            ratecode_id INT,
            passenger_count INT,
            trip_distance_miles DOUBLE,
            trip_duration_minutes DOUBLE,
            avg_speed_mph DOUBLE,
            fare_amount DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            total_amount DOUBLE,
            tip_pct DOUBLE,
            is_airport_trip BOOLEAN,
            weather_condition STRING,
            temperature_c DOUBLE,
            precipitation_mm DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(pickup_ts), bucket(16, pu_location_id))
        TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.agg_hourly_demand (
            pickup_hour TIMESTAMP,
            trip_date DATE,
            pu_location_id INT,
            pu_borough STRING,
            pu_zone STRING,
            is_airport_trip BOOLEAN,
            weather_condition STRING,
            trip_count BIGINT,
            total_revenue DOUBLE,
            avg_fare DOUBLE,
            avg_distance_miles DOUBLE,
            avg_duration_minutes DOUBLE,
            avg_tip_pct DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(pickup_hour))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.agg_daily_revenue (
            trip_date DATE,
            payment_method_name STRING,
            is_airport_trip BOOLEAN,
            trip_count BIGINT,
            total_passengers BIGINT,
            total_fare_amount DOUBLE,
            total_tip_amount DOUBLE,
            total_tolls_amount DOUBLE,
            total_revenue DOUBLE,
            avg_fare DOUBLE,
            avg_tip_pct DOUBLE
        )
        USING iceberg
        PARTITIONED BY (trip_date)
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.agg_airport_metrics (
            trip_date DATE,
            airport_zone STRING,
            direction STRING,
            trip_count BIGINT,
            total_revenue DOUBLE,
            avg_fare DOUBLE,
            avg_tip_amount DOUBLE,
            avg_tolls_amount DOUBLE,
            avg_duration_minutes DOUBLE
        )
        USING iceberg
        PARTITIONED BY (trip_date)
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.agg_weather_demand_correlation (
            trip_date DATE,
            weather_condition STRING,
            temp_bucket STRING,
            hours_observed BIGINT,
            total_trips BIGINT,
            avg_trips_per_hour DOUBLE,
            avg_fare DOUBLE,
            avg_speed_mph DOUBLE,
            avg_tip_pct DOUBLE
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )


def build_gold_models(spark: SparkSession, run_id: str) -> dict[str, int]:
    counts: dict[str, int] = {}

    # 1. Dimensions
    spark.sql(
        """
        MERGE INTO nessie.gold.dim_zone t
        USING (
            SELECT location_id, borough, zone, service_zone, is_airport
            FROM nessie.silver.taxi_zones_clean
        ) s
        ON t.location_id = s.location_id
        WHEN MATCHED AND NOT (
            t.borough <=> s.borough AND t.zone <=> s.zone AND t.service_zone <=> s.service_zone
            AND t.is_airport <=> s.is_airport
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    counts["dim_zone"] = spark.table("nessie.gold.dim_zone").count()

    spark.sql(
        """
        MERGE INTO nessie.gold.dim_payment_method t
        USING (
            SELECT 1 AS payment_type, 'Credit card' AS payment_method_name, true AS is_electronic UNION ALL
            SELECT 2, 'Cash', false UNION ALL
            SELECT 3, 'No charge', false UNION ALL
            SELECT 4, 'Dispute', false UNION ALL
            SELECT 5, 'Unknown', false UNION ALL
            SELECT 6, 'Voided trip', false
        ) s
        ON t.payment_type = s.payment_type
        WHEN MATCHED AND NOT (
            t.payment_method_name <=> s.payment_method_name AND t.is_electronic <=> s.is_electronic
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    counts["dim_payment_method"] = spark.table("nessie.gold.dim_payment_method").count()

    # 2. Fact table incremental merge
    fact_fields = (
        "event_id", "trip_id", "pickup_ts", "dropoff_ts", "pickup_hour", "trip_date",
        "pu_location_id", "do_location_id", "payment_type", "vendor_id", "ratecode_id",
        "passenger_count", "trip_distance_miles", "trip_duration_minutes", "avg_speed_mph",
        "fare_amount", "tip_amount", "tolls_amount", "total_amount", "tip_pct",
        "is_airport_trip", "weather_condition", "temperature_c", "precipitation_mm",
    )
    same_fact = " AND ".join(f"t.{field} <=> s.{field}" for field in fact_fields[1:])
    spark.sql(
        f"""
        MERGE INTO nessie.gold.fact_trips t
        USING (
            SELECT {", ".join(fact_fields)}
            FROM nessie.silver.taxi_trips_clean
        ) s
        ON t.event_id = s.event_id
        WHEN MATCHED AND NOT ({same_fact}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    counts["fact_trips"] = spark.table("nessie.gold.fact_trips").count()

    # 3. Hourly demand aggregation
    spark.sql(
        """
        INSERT OVERWRITE nessie.gold.agg_hourly_demand
        SELECT
            pickup_hour,
            trip_date,
            pu_location_id,
            pu_borough,
            pu_zone,
            is_airport_trip,
            weather_condition,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(trip_distance_miles), 2) AS avg_distance_miles,
            ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes,
            ROUND(AVG(tip_pct), 2) AS avg_tip_pct
        FROM nessie.silver.taxi_trips_clean
        GROUP BY pickup_hour, trip_date, pu_location_id, pu_borough, pu_zone, is_airport_trip, weather_condition
        """
    )
    counts["agg_hourly_demand"] = spark.table("nessie.gold.agg_hourly_demand").count()

    # 4. Daily revenue breakdown
    spark.sql(
        """
        INSERT OVERWRITE nessie.gold.agg_daily_revenue
        SELECT
            trip_date,
            payment_method_name,
            is_airport_trip,
            COUNT(*) AS trip_count,
            SUM(passenger_count) AS total_passengers,
            ROUND(SUM(fare_amount), 2) AS total_fare_amount,
            ROUND(SUM(tip_amount), 2) AS total_tip_amount,
            ROUND(SUM(tolls_amount), 2) AS total_tolls_amount,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(tip_pct), 2) AS avg_tip_pct
        FROM nessie.silver.taxi_trips_clean
        GROUP BY trip_date, payment_method_name, is_airport_trip
        """
    )
    counts["agg_daily_revenue"] = spark.table("nessie.gold.agg_daily_revenue").count()

    # 5. Airport metrics
    spark.sql(
        """
        INSERT OVERWRITE nessie.gold.agg_airport_metrics
        SELECT
            trip_date,
            CASE
                WHEN pu_location_id IN (1, 132, 138) THEN pu_zone
                ELSE do_zone
            END AS airport_zone,
            CASE
                WHEN pu_location_id IN (1, 132, 138) THEN 'departure'
                ELSE 'arrival'
            END AS direction,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(tip_amount), 2) AS avg_tip_amount,
            ROUND(AVG(tolls_amount), 2) AS avg_tolls_amount,
            ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes
        FROM nessie.silver.taxi_trips_clean
        WHERE is_airport_trip = true
        GROUP BY 1, 2, 3
        """
    )
    counts["agg_airport_metrics"] = spark.table("nessie.gold.agg_airport_metrics").count()

    # 6. Weather & demand correlation
    spark.sql(
        """
        INSERT OVERWRITE nessie.gold.agg_weather_demand_correlation
        WITH hourly AS (
            SELECT
                trip_date,
                pickup_hour,
                weather_condition,
                CASE
                    WHEN temperature_c IS NULL THEN 'Unknown'
                    WHEN temperature_c < 0 THEN 'Below 0C'
                    WHEN temperature_c < 10 THEN '0-10C'
                    WHEN temperature_c < 20 THEN '10-20C'
                    ELSE '20C+'
                END AS temp_bucket,
                COUNT(*) AS trips_in_hour,
                AVG(fare_amount) AS hour_avg_fare,
                AVG(avg_speed_mph) AS hour_avg_speed,
                AVG(tip_pct) AS hour_avg_tip_pct
            FROM nessie.silver.taxi_trips_clean
            GROUP BY 1, 2, 3, 4
        )
        SELECT
            trip_date,
            weather_condition,
            temp_bucket,
            COUNT(*) AS hours_observed,
            SUM(trips_in_hour) AS total_trips,
            ROUND(AVG(trips_in_hour), 2) AS avg_trips_per_hour,
            ROUND(AVG(hour_avg_fare), 2) AS avg_fare,
            ROUND(AVG(hour_avg_speed), 2) AS avg_speed_mph,
            ROUND(AVG(hour_avg_tip_pct), 2) AS avg_tip_pct
        FROM hourly
        GROUP BY trip_date, weather_condition, temp_bucket
        """
    )
    counts["agg_weather_demand_correlation"] = spark.table("nessie.gold.agg_weather_demand_correlation").count()
    return counts


def run_gold(spark: SparkSession, run_id: str) -> dict[str, int]:
    ensure_gold_tables(spark)
    counts = build_gold_models(spark, run_id)
    logger.info("Gold build finished: %s", counts, extra={"run_id": run_id, "layer": "gold"})
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold layer star schema and aggregations.")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    spark = build_spark_session("stratum-gold-models")
    try:
        run_gold(spark, args.run_id or new_run_id("gold"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
