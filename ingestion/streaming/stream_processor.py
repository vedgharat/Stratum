"""Spark Structured Streaming pipeline: Kafka -> Bronze Iceberg + Quarantine + Watermarked Gold Windows."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from ingestion.logging_utils import get_logger
from processing.spark_session import build_spark_session

logger = get_logger(__name__)

TRIP_PAYLOAD_SCHEMA = StructType(
    [
        StructField("trip_id", StringType(), True),
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", StringType(), True),
        StructField("tpep_dropoff_datetime", StringType(), True),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("dispatch_channel", StringType(), True),
        StructField("surge_multiplier", DoubleType(), True),
    ]
)

ENVELOPE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("source_system", StringType(), True),
        StructField("schema_version", StringType(), True),
        StructField("payload", TRIP_PAYLOAD_SCHEMA, True),
    ]
)


def ensure_streaming_tables(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.quarantine")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.bronze.taxi_trips_stream (
            event_id STRING,
            source_system STRING,
            schema_version STRING,
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            ingested_at TIMESTAMP,
            raw_payload STRING,
            trip_id STRING,
            vendor_id INT,
            pickup_ts TIMESTAMP,
            dropoff_ts TIMESTAMP,
            passenger_count INT,
            trip_distance DOUBLE,
            pu_location_id INT,
            do_location_id INT,
            payment_type INT,
            fare_amount DOUBLE,
            tip_amount DOUBLE,
            total_amount DOUBLE,
            dispatch_channel STRING,
            surge_multiplier DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(pickup_ts))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.gold.stream_window_metrics (
            window_start TIMESTAMP,
            window_end TIMESTAMP,
            pu_location_id INT,
            trip_count BIGINT,
            total_revenue DOUBLE,
            avg_fare DOUBLE,
            avg_distance DOUBLE,
            updated_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(window_start))
        TBLPROPERTIES ('format-version'='2')
        """
    )


def _process_raw_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    spark = batch_df.sparkSession
    parsed = batch_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("bigint").alias("kafka_offset"),
        F.col("value").cast("string").alias("raw_payload"),
        F.from_json(F.col("value").cast("string"), ENVELOPE_SCHEMA).alias("env"),
    )

    flattened = parsed.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "raw_payload",
        F.col("env.event_id").alias("event_id"),
        F.col("env.source_system").alias("source_system"),
        F.col("env.schema_version").alias("schema_version"),
        F.col("env.payload.trip_id").alias("trip_id"),
        F.col("env.payload.VendorID").alias("vendor_id"),
        F.to_timestamp(F.col("env.payload.tpep_pickup_datetime")).alias("pickup_ts"),
        F.to_timestamp(F.col("env.payload.tpep_dropoff_datetime")).alias("dropoff_ts"),
        F.col("env.payload.passenger_count").alias("passenger_count"),
        F.col("env.payload.trip_distance").alias("trip_distance"),
        F.col("env.payload.PULocationID").alias("pu_location_id"),
        F.col("env.payload.DOLocationID").alias("do_location_id"),
        F.col("env.payload.payment_type").alias("payment_type"),
        F.col("env.payload.fare_amount").alias("fare_amount"),
        F.col("env.payload.tip_amount").alias("tip_amount"),
        F.col("env.payload.total_amount").alias("total_amount"),
        F.col("env.payload.dispatch_channel").alias("dispatch_channel"),
        F.col("env.payload.surge_multiplier").alias("surge_multiplier"),
    )

    invalid_cond = (
        F.col("event_id").isNull()
        | F.col("pickup_ts").isNull()
        | F.col("total_amount").isNull()
        | (F.col("total_amount") <= 0)
        | (F.col("trip_distance") <= 0)
    )

    bad_df = flattened.filter(invalid_cond).select(
        F.sha2(F.concat_ws(":", F.lit(str(batch_id)), F.col("kafka_offset").cast("string"), F.col("raw_payload")), 256).alias(
            "quarantine_id"
        ),
        F.lit(f"stream-batch-{batch_id}").alias("run_id"),
        F.coalesce(F.col("source_system"), F.lit("kafka_taxi_sim")).alias("source_system"),
        F.lit("taxi_trips_stream").alias("dataset_name"),
        F.coalesce(F.col("schema_version"), F.lit("1.0.0")).alias("schema_version"),
        F.lit("Malformed streaming envelope or failed domain checks").alias("error_reason"),
        F.col("raw_payload"),
        F.current_timestamp().alias("quarantined_at"),
    )
    if not bad_df.isEmpty():
        bad_df.writeTo("nessie.quarantine.records").append()

    valid_df = (
        flattened.filter(~invalid_cond)
        .withColumn("ingested_at", F.current_timestamp())
        .dropDuplicates(["event_id"])
    )
    if valid_df.isEmpty():
        return

    valid_df.createOrReplaceTempView("stg_stream_bronze")
    spark.sql(
        """
        MERGE INTO nessie.bronze.taxi_trips_stream t
        USING stg_stream_bronze s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def _process_window_microbatch(agg_df: DataFrame, batch_id: int) -> None:
    if agg_df.isEmpty():
        return
    spark = agg_df.sparkSession
    staged = agg_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("pu_location_id"),
        F.col("trip_count"),
        F.round(F.col("total_revenue"), 2).alias("total_revenue"),
        F.round(F.col("avg_fare"), 2).alias("avg_fare"),
        F.round(F.col("avg_distance"), 2).alias("avg_distance"),
        F.current_timestamp().alias("updated_at"),
    )
    staged.createOrReplaceTempView("stg_stream_windows")
    spark.sql(
        """
        MERGE INTO nessie.gold.stream_window_metrics t
        USING stg_stream_windows s
        ON t.window_start = s.window_start AND t.window_end = s.window_end AND t.pu_location_id = s.pu_location_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def run_streaming(
    bootstrap_servers: str,
    topic: str,
    checkpoint_base: str,
    available_now: bool = False,
    processing_interval: str = "10 seconds",
) -> None:
    spark = build_spark_session("stratum-structured-streaming")
    ensure_streaming_tables(spark)

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    trigger_kwargs = {"availableNow": True} if available_now else {"processingTime": processing_interval}

    raw_query = (
        raw_stream.writeStream.foreachBatch(_process_raw_microbatch)
        .option("checkpointLocation", f"{checkpoint_base}/bronze_taxi_trips_stream")
        .trigger(**trigger_kwargs)
        .start()
    )

    # Stateful event-time windowed aggregation with watermark for late events
    parsed_valid = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), ENVELOPE_SCHEMA).alias("env"))
        .select(
            F.col("env.event_id").alias("event_id"),
            F.to_timestamp(F.col("env.payload.tpep_pickup_datetime")).alias("pickup_ts"),
            F.col("env.payload.PULocationID").alias("pu_location_id"),
            F.col("env.payload.fare_amount").alias("fare_amount"),
            F.col("env.payload.total_amount").alias("total_amount"),
            F.col("env.payload.trip_distance").alias("trip_distance"),
        )
        .filter(
            F.col("event_id").isNotNull()
            & F.col("pickup_ts").isNotNull()
            & F.col("pu_location_id").isNotNull()
            & (F.col("total_amount") > 0)
            & (F.col("trip_distance") > 0)
        )
        .withWatermark("pickup_ts", "15 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    windowed = (
        parsed_valid.groupBy(
            F.window(F.col("pickup_ts"), "5 minutes"),
            F.col("pu_location_id"),
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg("trip_distance").alias("avg_distance"),
        )
    )

    window_query = (
        windowed.writeStream.outputMode("update")
        .foreachBatch(_process_window_microbatch)
        .option("checkpointLocation", f"{checkpoint_base}/gold_stream_windows")
        .trigger(**trigger_kwargs)
        .start()
    )

    raw_query.awaitTermination()
    window_query.awaitTermination()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark Structured Streaming pipeline.")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw"))
    parser.add_argument(
        "--checkpoint-base",
        default=os.getenv("STREAM_CHECKPOINT_BASE", "s3a://checkpoints/streaming"),
    )
    parser.add_argument("--available-now", action="store_true", help="Process available Kafka data and exit.")
    parser.add_argument("--interval", default="10 seconds")
    args = parser.parse_args()

    run_streaming(
        bootstrap_servers=args.bootstrap,
        topic=args.topic,
        checkpoint_base=args.checkpoint_base,
        available_now=args.available_now,
        processing_interval=args.interval,
    )


if __name__ == "__main__":
    main()
