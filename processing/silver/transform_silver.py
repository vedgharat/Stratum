"""Silver layer transformations: cleaning, deduplication, SCD2, broadcast enrichment, and incremental MERGE."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from ingestion.logging_utils import get_logger, new_run_id
from processing.bronze.quarantine import merge_quarantine
from processing.spark_session import build_spark_session

logger = get_logger(__name__)

AIRPORT_LOCATION_IDS = [1, 132, 138]


def ensure_silver_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.silver.taxi_zones_clean (
            location_id INT,
            borough STRING,
            zone STRING,
            service_zone STRING,
            is_airport BOOLEAN,
            updated_at TIMESTAMP
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.silver.dim_taxi_zones_scd2 (
            zone_sk STRING,
            location_id INT,
            borough STRING,
            zone STRING,
            service_zone STRING,
            is_airport BOOLEAN,
            record_hash STRING,
            effective_from TIMESTAMP,
            effective_to TIMESTAMP,
            is_current BOOLEAN
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.silver.weather_hourly_clean (
            weather_hour TIMESTAMP,
            temperature_c DOUBLE,
            precipitation_mm DOUBLE,
            rain_mm DOUBLE,
            snowfall_cm DOUBLE,
            wind_speed_kmh DOUBLE,
            weather_condition STRING,
            updated_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(weather_hour))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.silver.taxi_trips_clean (
            event_id STRING,
            trip_id STRING,
            source_system STRING,
            ingestion_run_id STRING,
            ingested_at TIMESTAMP,
            vendor_id INT,
            pickup_ts TIMESTAMP,
            dropoff_ts TIMESTAMP,
            pickup_hour TIMESTAMP,
            trip_date DATE,
            trip_duration_minutes DOUBLE,
            passenger_count INT,
            trip_distance_miles DOUBLE,
            avg_speed_mph DOUBLE,
            ratecode_id INT,
            pu_location_id INT,
            do_location_id INT,
            pu_borough STRING,
            pu_zone STRING,
            do_borough STRING,
            do_zone STRING,
            is_airport_trip BOOLEAN,
            payment_type INT,
            payment_method_name STRING,
            fare_amount DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            total_amount DOUBLE,
            tip_pct DOUBLE,
            temperature_c DOUBLE,
            precipitation_mm DOUBLE,
            weather_condition STRING,
            referential_valid BOOLEAN,
            is_late_arrival BOOLEAN,
            silver_processed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(pickup_ts))
        TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
        """
    )


def refresh_zones_and_scd2(spark: SparkSession) -> int:
    zones_df = (
        spark.table("nessie.bronze.taxi_zones_raw")
        .withColumn("borough", F.coalesce(F.trim(F.col("borough")), F.lit("Unknown")))
        .withColumn("zone", F.coalesce(F.trim(F.col("zone")), F.lit("Unknown")))
        .withColumn("service_zone", F.coalesce(F.trim(F.col("service_zone")), F.lit("Unknown")))
        .withColumn("is_airport", F.col("location_id").isin(AIRPORT_LOCATION_IDS))
        .withColumn("updated_at", F.current_timestamp())
        .select("location_id", "borough", "zone", "service_zone", "is_airport", "updated_at")
        .dropDuplicates(["location_id"])
    )
    zones_df.createOrReplaceTempView("stg_silver_zones")
    spark.sql(
        """
        MERGE INTO nessie.silver.taxi_zones_clean t
        USING stg_silver_zones s
        ON t.location_id = s.location_id
        WHEN MATCHED AND NOT (
            t.borough <=> s.borough AND t.zone <=> s.zone AND t.service_zone <=> s.service_zone
            AND t.is_airport <=> s.is_airport
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    # SCD Type 2 maintenance
    staged_scd = zones_df.withColumn(
        "record_hash",
        F.sha2(F.concat_ws("|", F.col("borough"), F.col("zone"), F.col("service_zone"), F.col("is_airport")), 256),
    )
    staged_scd.createOrReplaceTempView("stg_zones_scd")

    # Use one Iceberg commit to close the previous version and insert its replacement.
    spark.sql(
        """
        MERGE INTO nessie.silver.dim_taxi_zones_scd2 t
        USING (
            SELECT s.*, s.location_id AS match_id
            FROM stg_zones_scd s
            UNION ALL
            SELECT s.*, CAST(NULL AS INT) AS match_id
            FROM stg_zones_scd s
            JOIN nessie.silver.dim_taxi_zones_scd2 t ON s.location_id = t.location_id
            WHERE t.is_current AND t.record_hash <> s.record_hash
        ) s
        ON t.location_id = s.match_id AND t.is_current
        WHEN MATCHED AND t.record_hash <> s.record_hash THEN
            UPDATE SET t.effective_to = CURRENT_TIMESTAMP(), t.is_current = false
        WHEN NOT MATCHED THEN INSERT (
            zone_sk, location_id, borough, zone, service_zone, is_airport, record_hash,
            effective_from, effective_to, is_current
        ) VALUES (
            sha2(concat_ws(':', cast(s.location_id AS STRING), s.record_hash, cast(current_timestamp() AS STRING)), 256),
            s.location_id, s.borough, s.zone, s.service_zone, s.is_airport, s.record_hash,
            CURRENT_TIMESTAMP(), TIMESTAMP '9999-12-31 23:59:59', true
        )
        """
    )
    return zones_df.count()


def refresh_weather(spark: SparkSession) -> int:
    priority = Window.partitionBy("weather_hour").orderBy(
        (F.col("source_system") == "open_meteo_nyc").desc(), F.col("ingested_at").desc(), "event_id",
    )
    wx_df = (
        spark.table("nessie.bronze.weather_hourly_raw")
        .withColumn("weather_hour", F.date_trunc("hour", F.col("weather_ts")))
        .withColumn("_source_priority", F.row_number().over(priority))
        .filter(F.col("_source_priority") == 1)
        .withColumn("temperature_c", F.col("temperature_2m"))
        .withColumn("precipitation_mm", F.coalesce(F.col("precipitation"), F.lit(0.0)))
        .withColumn("rain_mm", F.coalesce(F.col("rain"), F.lit(0.0)))
        .withColumn("snowfall_cm", F.coalesce(F.col("snowfall"), F.lit(0.0)))
        .withColumn("wind_speed_kmh", F.coalesce(F.col("wind_speed_10m"), F.lit(0.0)))
        .withColumn(
            "weather_condition",
            F.when(F.col("snowfall_cm") > 0.1, F.lit("Snow"))
            .when(F.col("precipitation_mm") > 0.2, F.lit("Rain"))
            .when(F.col("temperature_c") < 0.0, F.lit("Freezing"))
            .otherwise(F.lit("Clear")),
        )
        .withColumn("updated_at", F.current_timestamp())
        .select(
            "weather_hour",
            "temperature_c",
            "precipitation_mm",
            "rain_mm",
            "snowfall_cm",
            "wind_speed_kmh",
            "weather_condition",
            "updated_at",
        )
    )
    wx_df.createOrReplaceTempView("stg_silver_weather")
    spark.sql(
        """
        MERGE INTO nessie.silver.weather_hourly_clean t
        USING stg_silver_weather s
        ON t.weather_hour = s.weather_hour
        WHEN MATCHED AND NOT (
            t.temperature_c <=> s.temperature_c AND t.precipitation_mm <=> s.precipitation_mm
            AND t.rain_mm <=> s.rain_mm AND t.snowfall_cm <=> s.snowfall_cm
            AND t.wind_speed_kmh <=> s.wind_speed_kmh AND t.weather_condition <=> s.weather_condition
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return wx_df.count()


def transform_trips_incremental(
    spark: SparkSession,
    run_id: str,
    full_refresh: bool = False,
) -> tuple[int, int]:
    """Incrementally clean, enrich (broadcast joins), deduplicate, and MERGE trips into Silver."""
    bronze_df = spark.table("nessie.bronze.taxi_trips_raw").withColumn(
        "_quarantine_id", F.sha2(F.concat_ws(":", F.lit("silver"), F.col("event_id")), 256)
    )

    if not full_refresh:
        processed = spark.table("nessie.silver.taxi_trips_clean").select("event_id")
        rejected = spark.table("nessie.quarantine.records").select(
            F.col("quarantine_id").alias("_quarantine_id")
        )
        bronze_df = bronze_df.join(processed, "event_id", "left_anti").join(
            rejected, "_quarantine_id", "left_anti"
        )

    # Deduplicate by event_id keeping latest ingestion
    dedup_win = Window.partitionBy("event_id").orderBy(F.col("ingested_at").desc())
    deduped = (
        bronze_df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    if deduped.isEmpty():
        logger.info("No new Bronze trips to process into Silver.", extra={"run_id": run_id, "layer": "silver"})
        return 0, 0

    # TLC Parquet stores New York wall-clock time. Synthetic events carry UTC.
    is_tlc = F.col("source_system") == "nyc_tlc_yellow"
    deduped = deduped.withColumns({
        "pickup_ts": F.when(is_tlc, F.to_utc_timestamp("tpep_pickup_datetime", "America/New_York"))
        .otherwise(F.col("tpep_pickup_datetime")),
        "dropoff_ts": F.when(is_tlc, F.to_utc_timestamp("tpep_dropoff_datetime", "America/New_York"))
        .otherwise(F.col("tpep_dropoff_datetime")),
    })
    # Quarantine invalid numeric/domain records
    duration = (F.unix_micros("dropoff_ts") - F.unix_micros("pickup_ts")) / 60_000_000.0
    invalid_domain = (
        (duration <= 0.2)
        | (duration > 360.0)
        | F.col("trip_distance").isNull()
        | F.isnan("trip_distance")
        | (F.col("trip_distance") <= 0.0)
        | (F.col("trip_distance") > 250.0)
        | F.col("fare_amount").isNull()
        | F.isnan("fare_amount")
        | (F.col("fare_amount") < 0.0)
        | (F.col("fare_amount") > 2500.0)
        | (F.col("total_amount") <= 0.0)
    )

    quarantine_df = deduped.filter(invalid_domain).select(
        F.col("_quarantine_id").alias("quarantine_id"),
        F.lit(run_id).alias("run_id"),
        F.col("source_system"),
        F.lit("silver_taxi_trips_clean").alias("dataset_name"),
        F.col("schema_version"),
        F.lit("Failed Silver domain checks (duration/distance/fare bounds)").alias("error_reason"),
        F.col("raw_payload"),
        F.current_timestamp().alias("quarantined_at"),
    )
    q_count = merge_quarantine(spark, quarantine_df)

    clean_base = (
        deduped.filter(~invalid_domain)
        .withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .withColumn("trip_date", F.to_date(F.col("tpep_pickup_datetime")))
        .withColumn(
            "trip_duration_minutes",
            F.round(duration, 2),
        )
        .withColumn("passenger_count", F.coalesce(F.col("passenger_count"), F.lit(1)))
        .withColumn("trip_distance_miles", F.round(F.col("trip_distance"), 2))
        .withColumn(
            "avg_speed_mph",
            F.round(F.col("trip_distance_miles") / (F.col("trip_duration_minutes") / 60.0), 2),
        )
        .withColumn("tip_amount", F.coalesce(F.col("tip_amount"), F.lit(0.0)))
        .withColumn("tolls_amount", F.coalesce(F.col("tolls_amount"), F.lit(0.0)))
        .withColumn(
            "tip_pct",
            F.when(F.col("fare_amount") > 0, F.round((F.col("tip_amount") / F.col("fare_amount")) * 100.0, 2)).otherwise(
                F.lit(0.0)
            ),
        )
        .withColumn(
            "payment_method_name",
            F.when(F.col("payment_type") == 1, F.lit("Credit card"))
            .when(F.col("payment_type") == 2, F.lit("Cash"))
            .when(F.col("payment_type") == 3, F.lit("No charge"))
            .when(F.col("payment_type") == 4, F.lit("Dispute"))
            .otherwise(F.lit("Unknown")),
        )
        .withColumn(
            "is_late_arrival",
            (F.unix_timestamp("ingested_at") - F.unix_timestamp("pickup_ts")) > (3600 * 2),
        )
    )

    zones = F.broadcast(spark.table("nessie.silver.taxi_zones_clean"))
    pu_zones = zones.select(
        F.col("location_id").alias("_pu_id"),
        F.col("borough").alias("pu_borough"),
        F.col("zone").alias("pu_zone"),
        F.col("is_airport").alias("_pu_airport"),
    )
    do_zones = zones.select(
        F.col("location_id").alias("_do_id"),
        F.col("borough").alias("do_borough"),
        F.col("zone").alias("do_zone"),
        F.col("is_airport").alias("_do_airport"),
    )
    wx = F.broadcast(
        spark.table("nessie.silver.weather_hourly_clean").select(
            "weather_hour", "temperature_c", "precipitation_mm", "weather_condition"
        )
    )

    enriched = (
        clean_base.join(pu_zones, clean_base.pu_location_id == pu_zones._pu_id, "left")
        .join(do_zones, clean_base.do_location_id == do_zones._do_id, "left")
        .join(wx, clean_base.pickup_hour == wx.weather_hour, "left")
        .withColumn(
            "referential_valid",
            F.col("pu_borough").isNotNull() & F.col("do_borough").isNotNull(),
        )
        .withColumn("pu_borough", F.coalesce(F.col("pu_borough"), F.lit("Unknown")))
        .withColumn("pu_zone", F.coalesce(F.col("pu_zone"), F.lit("Unknown")))
        .withColumn("do_borough", F.coalesce(F.col("do_borough"), F.lit("Unknown")))
        .withColumn("do_zone", F.coalesce(F.col("do_zone"), F.lit("Unknown")))
        .withColumn(
            "is_airport_trip",
            F.coalesce(F.col("_pu_airport"), F.lit(False)) | F.coalesce(F.col("_do_airport"), F.lit(False)),
        )
        .withColumn("weather_condition", F.coalesce(F.col("weather_condition"), F.lit("Unknown")))
        .withColumn("silver_processed_at", F.current_timestamp())
        .select(
            "event_id",
            "trip_id",
            "source_system",
            "ingestion_run_id",
            "ingested_at",
            "vendor_id",
            "pickup_ts",
            "dropoff_ts",
            "pickup_hour",
            "trip_date",
            "trip_duration_minutes",
            "passenger_count",
            "trip_distance_miles",
            "avg_speed_mph",
            "ratecode_id",
            "pu_location_id",
            "do_location_id",
            "pu_borough",
            "pu_zone",
            "do_borough",
            "do_zone",
            "is_airport_trip",
            "payment_type",
            "payment_method_name",
            "fare_amount",
            "tip_amount",
            "tolls_amount",
            "total_amount",
            "tip_pct",
            "temperature_c",
            "precipitation_mm",
            "weather_condition",
            "referential_valid",
            "is_late_arrival",
            "silver_processed_at",
        )
    )

    valid_count = enriched.count()
    enriched.createOrReplaceTempView("stg_trips_silver")
    spark.sql(
        """
        MERGE INTO nessie.silver.taxi_trips_clean t
        USING stg_trips_silver s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return valid_count, q_count


def run_silver(spark: SparkSession, run_id: str, full_refresh: bool = False) -> dict[str, int]:
    ensure_silver_tables(spark)
    zones = refresh_zones_and_scd2(spark)
    weather = refresh_weather(spark)
    trips, quarantined = transform_trips_incremental(spark, run_id, full_refresh)
    counts = {"zones": zones, "weather": weather, "trips": trips, "quarantined": quarantined}
    logger.info("Silver transformation finished: %s", counts, extra={"run_id": run_id, "layer": "silver"})
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Silver layer transformations.")
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    spark = build_spark_session("stratum-silver-transform")
    try:
        run_silver(spark, args.run_id or new_run_id("silver"), args.full_refresh)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
