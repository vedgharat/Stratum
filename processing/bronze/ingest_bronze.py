"""Bronze layer ingestion into Apache Iceberg via Spark with idempotent writes and quarantine."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from ingestion.logging_utils import get_logger, new_run_id
from processing.bronze.quarantine import merge_quarantine
from processing.spark_session import build_spark_session

logger = get_logger(__name__)


def ensure_bronze_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.quarantine")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.bronze.taxi_trips_raw (
            event_id STRING,
            source_system STRING,
            schema_version STRING,
            ingestion_run_id STRING,
            ingested_at TIMESTAMP,
            raw_payload STRING,
            trip_id STRING,
            vendor_id INT,
            tpep_pickup_datetime TIMESTAMP,
            tpep_dropoff_datetime TIMESTAMP,
            passenger_count INT,
            trip_distance DOUBLE,
            ratecode_id INT,
            store_and_fwd_flag STRING,
            pu_location_id INT,
            do_location_id INT,
            payment_type INT,
            fare_amount DOUBLE,
            extra DOUBLE,
            mta_tax DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            improvement_surcharge DOUBLE,
            total_amount DOUBLE,
            congestion_surcharge DOUBLE,
            airport_fee DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(tpep_pickup_datetime))
        TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.bronze.taxi_zones_raw (
            event_id STRING,
            source_system STRING,
            schema_version STRING,
            ingestion_run_id STRING,
            ingested_at TIMESTAMP,
            location_id INT,
            borough STRING,
            zone STRING,
            service_zone STRING
        )
        USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.bronze.weather_hourly_raw (
            event_id STRING,
            source_system STRING,
            schema_version STRING,
            ingestion_run_id STRING,
            ingested_at TIMESTAMP,
            weather_ts TIMESTAMP,
            temperature_2m DOUBLE,
            precipitation DOUBLE,
            rain DOUBLE,
            snowfall DOUBLE,
            wind_speed_10m DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(weather_ts))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.quarantine.records (
            quarantine_id STRING,
            run_id STRING,
            source_system STRING,
            dataset_name STRING,
            schema_version STRING,
            error_reason STRING,
            raw_payload STRING,
            quarantined_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(quarantined_at))
        TBLPROPERTIES ('format-version'='2')
        """
    )


def ingest_taxi_zones(spark: SparkSession, csv_path: str, run_id: str) -> int:
    df = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(csv_path)
        .select(
            F.col("LocationID").cast(IntegerType()).alias("location_id"),
            F.col("Borough").cast(StringType()).alias("borough"),
            F.col("Zone").cast(StringType()).alias("zone"),
            F.col("service_zone").cast(StringType()).alias("service_zone"),
        )
        .filter(F.col("location_id").isNotNull())
    )
    enriched = df.withColumn(
        "event_id", F.sha2(F.concat_ws(":", F.lit("tlc_zones"), F.col("location_id").cast("string")), 256)
    ).withColumns(
        {
            "source_system": F.lit("tlc_zone_csv"),
            "schema_version": F.lit("1.0.0"),
            "ingestion_run_id": F.lit(run_id),
            "ingested_at": F.current_timestamp(),
        }
    )
    enriched.createOrReplaceTempView("stg_zones")
    spark.sql(
        """
        MERGE INTO nessie.bronze.taxi_zones_raw t
        USING stg_zones s
        ON t.location_id = s.location_id
        WHEN MATCHED AND NOT (
            t.borough <=> s.borough AND t.zone <=> s.zone AND t.service_zone <=> s.service_zone
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return enriched.count()


def ingest_weather_json(
    spark: SparkSession, json_path: str, run_id: str, source_system: str = "open_meteo_nyc"
) -> int:
    raw = json.loads(Path(json_path).read_text(encoding="utf-8"))
    hourly = raw.get("hourly", {})
    times = hourly.get("time", [])
    rows = []
    for idx, ts in enumerate(times):
        rows.append(
            {
                "weather_ts": ts.replace("T", " ") + ":00" if len(ts) == 16 else ts,
                "temperature_2m": float(hourly["temperature_2m"][idx]) if hourly["temperature_2m"][idx] is not None else None,
                "precipitation": float(hourly["precipitation"][idx]) if hourly["precipitation"][idx] is not None else 0.0,
                "rain": float(hourly["rain"][idx]) if hourly["rain"][idx] is not None else 0.0,
                "snowfall": float(hourly["snowfall"][idx]) if hourly["snowfall"][idx] is not None else 0.0,
                "wind_speed_10m": float(hourly["wind_speed_10m"][idx]) if hourly["wind_speed_10m"][idx] is not None else 0.0,
            }
        )
    if not rows:
        return 0
    schema = StructType(
        [
            StructField("weather_ts", StringType(), True),
            StructField("temperature_2m", DoubleType(), True),
            StructField("precipitation", DoubleType(), True),
            StructField("rain", DoubleType(), True),
            StructField("snowfall", DoubleType(), True),
            StructField("wind_speed_10m", DoubleType(), True),
        ]
    )
    event_source = "open_meteo" if source_system == "open_meteo_nyc" else source_system
    df = (
        spark.createDataFrame(rows, schema=schema)
        .withColumn("weather_ts", F.to_timestamp("weather_ts"))
        .withColumn("event_id", F.sha2(F.concat_ws(":", F.lit(event_source), F.col("weather_ts").cast("string")), 256))
        .withColumn("source_system", F.lit(source_system))
        .withColumn("schema_version", F.lit("1.0.0"))
        .withColumn("ingestion_run_id", F.lit(run_id))
        .withColumn("ingested_at", F.current_timestamp())
    )
    df.createOrReplaceTempView("stg_weather")
    spark.sql(
        """
        MERGE INTO nessie.bronze.weather_hourly_raw t
        USING stg_weather s
        ON t.event_id = s.event_id
        WHEN MATCHED AND NOT (
            t.temperature_2m <=> s.temperature_2m AND t.precipitation <=> s.precipitation
            AND t.rain <=> s.rain AND t.snowfall <=> s.snowfall AND t.wind_speed_10m <=> s.wind_speed_10m
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    return df.count()


def ingest_taxi_trips_parquet(
    spark: SparkSession,
    parquet_path: str,
    run_id: str,
    source_system: str = "nyc_tlc_yellow",
    limit_rows: int | None = None,
) -> tuple[int, int]:
    """Ingest TLC-compatible Parquet and preserve the original columns in the payload."""
    df = spark.read.parquet(parquet_path)
    if limit_rows is not None and limit_rows > 0:
        df = df.limit(limit_rows)

    # Normalize Airport_fee vs airport_fee column casing across TLC releases
    cols_lower = {c.lower(): c for c in df.columns}
    airport_col = cols_lower.get("airport_fee")
    trip_id_col = cols_lower.get("trip_id")

    source_columns = df.columns
    staged = df.withColumn(
        "raw_payload", F.to_json(F.struct(*source_columns), {"ignoreNullFields": "false"})
    ).select(
        "raw_payload",
        (F.col(trip_id_col).cast("string") if trip_id_col else F.lit(None).cast("string")).alias("trip_id"),
        F.col(cols_lower["vendorid"]).cast(IntegerType()).alias("vendor_id"),
        F.to_timestamp(F.col(cols_lower["tpep_pickup_datetime"])).alias("tpep_pickup_datetime"),
        F.to_timestamp(F.col(cols_lower["tpep_dropoff_datetime"])).alias("tpep_dropoff_datetime"),
        F.col(cols_lower["passenger_count"]).cast(IntegerType()).alias("passenger_count"),
        F.col(cols_lower["trip_distance"]).cast(DoubleType()).alias("trip_distance"),
        F.col(cols_lower["ratecodeid"]).cast(IntegerType()).alias("ratecode_id"),
        F.col(cols_lower["store_and_fwd_flag"]).cast(StringType()).alias("store_and_fwd_flag"),
        F.col(cols_lower["pulocationid"]).cast(IntegerType()).alias("pu_location_id"),
        F.col(cols_lower["dolocationid"]).cast(IntegerType()).alias("do_location_id"),
        F.col(cols_lower["payment_type"]).cast(IntegerType()).alias("payment_type"),
        F.col(cols_lower["fare_amount"]).cast(DoubleType()).alias("fare_amount"),
        F.col(cols_lower["extra"]).cast(DoubleType()).alias("extra"),
        F.col(cols_lower["mta_tax"]).cast(DoubleType()).alias("mta_tax"),
        F.col(cols_lower["tip_amount"]).cast(DoubleType()).alias("tip_amount"),
        F.col(cols_lower["tolls_amount"]).cast(DoubleType()).alias("tolls_amount"),
        F.col(cols_lower["improvement_surcharge"]).cast(DoubleType()).alias("improvement_surcharge"),
        F.col(cols_lower["total_amount"]).cast(DoubleType()).alias("total_amount"),
        (F.col(cols_lower["congestion_surcharge"]).cast(DoubleType())
         if "congestion_surcharge" in cols_lower else F.lit(None).cast(DoubleType())).alias("congestion_surcharge"),
        (F.col(airport_col).cast(DoubleType()) if airport_col else F.lit(0.0)).alias("airport_fee"),
    )

    invalid_cond = (
        F.col("tpep_pickup_datetime").isNull()
        | F.col("tpep_dropoff_datetime").isNull()
        | F.col("pu_location_id").isNull()
        | F.col("do_location_id").isNull()
        | F.col("total_amount").isNull()
        | F.isnan("total_amount")
        | (F.abs(F.col("total_amount")) == float("inf"))
    )

    bad_df = staged.filter(invalid_cond).select(
        F.sha2(F.concat_ws(":", F.lit("bronze"), F.lit(source_system), F.col("raw_payload")), 256)
        .alias("quarantine_id"),
        F.lit(run_id).alias("run_id"),
        F.lit(source_system).alias("source_system"),
        F.lit("taxi_trips_raw").alias("dataset_name"),
        F.lit("1.0.0").alias("schema_version"),
        F.lit("Missing required pickup/dropoff/location/total_amount").alias("error_reason"),
        F.col("raw_payload"),
        F.current_timestamp().alias("quarantined_at"),
    )
    bad_count = merge_quarantine(spark, bad_df)

    valid_df = (
        staged.filter(~invalid_cond)
        .withColumn(
            "event_id",
            F.coalesce(
                F.col("trip_id"),
                F.sha2(
                    F.concat_ws(
                        "|",
                        F.lit(source_system),
                        F.col("vendor_id").cast("string"),
                        F.col("tpep_pickup_datetime").cast("string"),
                        F.col("tpep_dropoff_datetime").cast("string"),
                        F.col("pu_location_id").cast("string"),
                        F.col("do_location_id").cast("string"),
                        F.col("fare_amount").cast("string"),
                        F.col("total_amount").cast("string"),
                    ),
                    256,
                ),
            ),
        )
        .withColumn("trip_id", F.coalesce(F.col("trip_id"), F.col("event_id")))
        .withColumn("source_system", F.lit(source_system))
        .withColumn("schema_version", F.lit("1.0.0"))
        .withColumn("ingestion_run_id", F.lit(run_id))
        .withColumn("ingested_at", F.current_timestamp())
        # Deduplicate within the incoming batch before MERGE
        .dropDuplicates(["event_id"])
    )

    valid_count = valid_df.count()
    valid_df.createOrReplaceTempView("stg_trips_bronze")
    spark.sql(
        """
        MERGE INTO nessie.bronze.taxi_trips_raw t
        USING stg_trips_bronze s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT (
            event_id, source_system, schema_version, ingestion_run_id, ingested_at, raw_payload,
            trip_id, vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
            trip_distance, ratecode_id, store_and_fwd_flag, pu_location_id, do_location_id,
            payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
            improvement_surcharge, total_amount, congestion_surcharge, airport_fee
        ) VALUES (
            s.event_id, s.source_system, s.schema_version, s.ingestion_run_id, s.ingested_at, s.raw_payload,
            s.trip_id, s.vendor_id, s.tpep_pickup_datetime, s.tpep_dropoff_datetime, s.passenger_count,
            s.trip_distance, s.ratecode_id, s.store_and_fwd_flag, s.pu_location_id, s.do_location_id,
            s.payment_type, s.fare_amount, s.extra, s.mta_tax, s.tip_amount, s.tolls_amount,
            s.improvement_surcharge, s.total_amount, s.congestion_surcharge, s.airport_fee
        )
        """
    )
    return valid_count, bad_count


def add_input_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--trips-file", default="yellow_tripdata_2025-01.parquet")
    parser.add_argument("--weather-file", default="nyc_weather_2025_01.json")
    parser.add_argument("--limit-rows", type=int, default=50000)
    parser.add_argument("--source-system", default="nyc_tlc_yellow")


def run_bronze(spark: SparkSession, args: argparse.Namespace, run_id: str) -> dict[str, int]:
    raw_dir = Path(args.raw_dir)
    zones_path = raw_dir / "taxi_zone_lookup.csv"
    weather_path = raw_dir / args.weather_file
    trips_path = raw_dir / args.trips_file
    for path in (zones_path, weather_path, trips_path):
        if not path.is_file():
            raise FileNotFoundError(path)
    if args.limit_rows < 0:
        raise ValueError("--limit-rows must be zero (all rows) or positive")

    ensure_bronze_tables(spark)
    zones_count = ingest_taxi_zones(spark, str(zones_path.resolve()), run_id)
    weather_source = "synthetic_weather" if args.source_system == "synthetic_taxi" else "open_meteo_nyc"
    wx_count = ingest_weather_json(spark, str(weather_path), run_id, weather_source)
    valid_count, bad_count = ingest_taxi_trips_parquet(
        spark, str(trips_path.resolve()), run_id, source_system=args.source_system, limit_rows=args.limit_rows
    )
    counts = {"zones": zones_count, "weather": wx_count, "trips": valid_count, "quarantined": bad_count}
    logger.info("Bronze ingestion finished: %s", counts, extra={"run_id": run_id, "layer": "bronze"})
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest raw datasets into Iceberg Bronze layer.")
    add_input_options(parser)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    spark = build_spark_session("stratum-bronze-ingestion")
    try:
        run_bronze(spark, args, args.run_id or new_run_id("bronze"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
