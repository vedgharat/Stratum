"""Checkpointed Kafka ingestion and event-time Iceberg aggregation."""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from ingestion.logging_utils import get_logger
from processing.spark_session import build_spark_session

logger = get_logger(__name__)

BRONZE_TABLE = "nessie.bronze.taxi_trips_stream"
GOLD_TABLE = "nessie.gold.stream_window_metrics"
QUARANTINE_TABLE = "nessie.quarantine.taxi_trips_stream"
WATERMARK_DELAY = "15 minutes"
WINDOW_DURATION = "5 minutes"
KAFKA_COORDINATES = ("kafka_topic", "kafka_partition", "kafka_offset")

TRIP_PAYLOAD_SCHEMA = StructType(
    [
        StructField("trip_id", StringType()),
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", StringType()),
        StructField("tpep_dropoff_datetime", StringType()),
        StructField("passenger_count", IntegerType()),
        StructField("trip_distance", DoubleType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", IntegerType()),
        StructField("fare_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("dispatch_channel", StringType()),
        StructField("surge_multiplier", DoubleType()),
    ]
)

ENVELOPE_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("source_system", StringType()),
        StructField("schema_version", StringType()),
        StructField("payload", TRIP_PAYLOAD_SCHEMA),
        StructField("_corrupt_record", StringType()),
    ]
)

BRONZE_METADATA_COLUMNS = {
    "event_ts": "TIMESTAMP",
    "kafka_timestamp": "TIMESTAMP",
    "kafka_key": "BINARY",
    "raw_payload_bytes": "BINARY",
    "is_late": "BOOLEAN",
}


def ensure_streaming_tables(spark: SparkSession) -> None:
    for namespace in ("bronze", "gold", "quarantine"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS nessie.{namespace}")

    metadata_columns = ",\n".join(f"{name} {dtype}" for name, dtype in BRONZE_METADATA_COLUMNS.items())
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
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
            surge_multiplier DOUBLE,
            {metadata_columns}
        )
        USING iceberg
        PARTITIONED BY (days(pickup_ts))
        TBLPROPERTIES ('format-version'='2')
        """
    )
    # Existing Bronze rows keep their original payload and Kafka coordinates.
    existing_columns = set(spark.table(BRONZE_TABLE).columns)
    missing = [f"{name} {dtype}" for name, dtype in BRONZE_METADATA_COLUMNS.items() if name not in existing_columns]
    if missing:
        spark.sql(f"ALTER TABLE {BRONZE_TABLE} ADD COLUMNS ({', '.join(missing)})")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
            quarantine_id STRING,
            run_id STRING,
            source_system STRING,
            dataset_name STRING,
            schema_version STRING,
            error_reason STRING,
            raw_payload STRING,
            quarantined_at TIMESTAMP,
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            kafka_key BINARY,
            raw_payload_bytes BINARY
        )
        USING iceberg
        PARTITIONED BY (days(quarantined_at))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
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


def _parse_kafka_batch(batch_df: DataFrame) -> DataFrame:
    decoded = batch_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").alias("kafka_key"),
        F.col("value").alias("raw_payload_bytes"),
        F.decode("value", "UTF-8").alias("raw_payload"),
    ).withColumn(
        "envelope",
        F.from_json(
            "raw_payload", ENVELOPE_SCHEMA, {"allowNonNumericNumbers": "false", "allowSingleQuotes": "false"}
        ),
    )
    flattened = decoded.select(
        *KAFKA_COORDINATES,
        "kafka_timestamp",
        "kafka_key",
        "raw_payload_bytes",
        "raw_payload",
        F.trim("envelope.event_id").alias("event_id"),
        F.try_to_timestamp("envelope.event_ts").alias("event_ts"),
        F.trim("envelope.source_system").alias("source_system"),
        F.col("envelope.schema_version").alias("schema_version"),
        F.col("envelope._corrupt_record").alias("_corrupt_record"),
        F.trim("envelope.payload.trip_id").alias("trip_id"),
        F.col("envelope.payload.VendorID").alias("vendor_id"),
        F.try_to_timestamp("envelope.payload.tpep_pickup_datetime").alias("pickup_ts"),
        F.try_to_timestamp("envelope.payload.tpep_dropoff_datetime").alias("dropoff_ts"),
        F.col("envelope.payload.passenger_count").alias("passenger_count"),
        F.col("envelope.payload.trip_distance").alias("trip_distance"),
        F.col("envelope.payload.PULocationID").alias("pu_location_id"),
        F.col("envelope.payload.DOLocationID").alias("do_location_id"),
        F.col("envelope.payload.payment_type").alias("payment_type"),
        F.col("envelope.payload.fare_amount").alias("fare_amount"),
        F.col("envelope.payload.tip_amount").alias("tip_amount"),
        F.col("envelope.payload.total_amount").alias("total_amount"),
        F.col("envelope.payload.dispatch_channel").alias("dispatch_channel"),
        F.col("envelope.payload.surge_multiplier").alias("surge_multiplier"),
    )

    valid_envelope = (F.length("event_id") > 0) & (F.length("source_system") > 0) & F.col("event_ts").isNotNull()
    valid_payload = (
        (F.length("trip_id") > 0)
        & (F.col("dropoff_ts") >= F.col("pickup_ts"))
        & (F.col("pu_location_id") > 0)
        & (F.expr("try_cast(trip_distance AS DECIMAL(24, 6))") > 0)
        & (F.expr("try_cast(total_amount AS DECIMAL(24, 6))") > 0)
        & (F.expr("try_cast(fare_amount AS DECIMAL(24, 6))") >= 0)
    )
    return flattened.withColumn(
        "error_reason",
        F.when(F.col("raw_payload_bytes").isNull(), "Null Kafka value")
        .when(F.col("_corrupt_record").isNotNull(), "Malformed JSON or incompatible field type")
        .when(~F.coalesce(valid_envelope, F.lit(False)), "Missing or invalid envelope fields")
        .when(~F.coalesce(F.col("schema_version").isin("1.0.0", "1.1.0"), F.lit(False)), "Unsupported schema version")
        .when(~F.coalesce(valid_payload, F.lit(False)), "Missing or invalid trip fields"),
    ).drop("_corrupt_record")


def _merge_rows(rows: DataFrame, view: str, statement: str) -> None:
    rows.createOrReplaceTempView(view)
    try:
        rows.sparkSession.sql(statement)
    finally:
        rows.sparkSession.catalog.dropTempView(view)


def _process_raw_microbatch(batch_df: DataFrame, batch_id: int) -> None:
    parsed = _parse_kafka_batch(batch_df).persist()
    try:
        counts = {row.valid: row["count"] for row in parsed.groupBy(F.col("error_reason").isNull().alias("valid"))
                  .count().collect()}
        invalid_count, valid_count = counts.get(False, 0), counts.get(True, 0)
        if invalid_count:
            quarantine = parsed.filter(F.col("error_reason").isNotNull()).select(
                F.sha2(F.to_json(F.struct(*KAFKA_COORDINATES)), 256).alias("quarantine_id"),
                F.lit(f"stream-batch-{batch_id}").alias("run_id"),
                F.coalesce(F.col("source_system"), F.lit("kafka")).alias("source_system"),
                F.lit("taxi_trips_stream").alias("dataset_name"),
                "schema_version",
                "error_reason",
                "raw_payload",
                F.current_timestamp().alias("quarantined_at"),
                *KAFKA_COORDINATES,
                "kafka_timestamp",
                "kafka_key",
                "raw_payload_bytes",
            )
            _merge_rows(
                quarantine,
                "stg_stream_quarantine",
                f"""
                MERGE INTO {QUARANTINE_TABLE} t
                USING stg_stream_quarantine s ON t.quarantine_id = s.quarantine_id
                WHEN NOT MATCHED THEN INSERT *
                """,
            )
        if valid_count:
            _merge_bronze_rows(parsed.filter(F.col("error_reason").isNull()).drop("error_reason"))

        logger.info(
            "Kafka microbatch committed",
            extra={
                "run_id": f"stream-batch-{batch_id}",
                "stage": "stream_bronze",
                "extra_fields": {"valid_candidates": valid_count, "invalid_candidates": invalid_count},
            },
        )
    finally:
        parsed.unpersist()


def _merge_bronze_rows(rows: DataFrame) -> None:
    # Pick one record per event consistently, even when the Kafka read is shuffled.
    order = Window.partitionBy("source_system", "event_id").orderBy(*KAFKA_COORDINATES)
    canonical = rows.withColumn("_rank", F.row_number().over(order)).filter(F.col("_rank") == 1).drop("_rank")

    # Record the cutoff decision with the original event. Rebuilding Gold from
    # scratch can then preserve it even if Iceberg groups snapshots differently.
    prior_watermark = rows.sparkSession.table(BRONZE_TABLE).agg(
        (F.max("pickup_ts") - F.expr(f"INTERVAL {WATERMARK_DELAY}")).alias("_watermark"),
    )
    window_end = F.window("pickup_ts", WINDOW_DURATION).getField("end")
    staged = (
        canonical.crossJoin(F.broadcast(prior_watermark))
        .withColumn("is_late", F.coalesce(window_end <= F.col("_watermark"), F.lit(False)))
        .drop("_watermark")
        .withColumn("ingested_at", F.current_timestamp())
    )
    _merge_rows(
        staged,
        "stg_stream_bronze",
        f"""
        MERGE INTO {BRONZE_TABLE} t
        USING stg_stream_bronze s ON t.event_id = s.event_id AND t.source_system = s.source_system
        WHEN NOT MATCHED THEN INSERT *
        """,
    )


def _process_window_microbatch(agg_df: DataFrame, batch_id: int) -> None:
    staged = agg_df.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "pu_location_id",
        "trip_count",
        F.round("total_revenue", 2).cast("double").alias("total_revenue"),
        F.round("avg_fare", 2).cast("double").alias("avg_fare"),
        F.round("avg_distance", 2).cast("double").alias("avg_distance"),
        F.current_timestamp().alias("updated_at"),
    ).persist()
    try:
        # A stateful foreachBatch must consume the full output even on a replay.
        updated = staged.count()
        if updated:
            _merge_rows(
                staged,
                "stg_stream_windows",
                f"""
                MERGE INTO {GOLD_TABLE} t
                USING stg_stream_windows s
                ON t.window_start = s.window_start AND t.window_end = s.window_end
                    AND t.pu_location_id = s.pu_location_id
                WHEN MATCHED AND s.trip_count > t.trip_count THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """,
            )
            logger.info(
                "Window microbatch committed",
                extra={
                    "run_id": f"stream-gold-batch-{batch_id}",
                    "stage": "stream_gold",
                    "extra_fields": {"window_candidates": updated},
                },
            )
    finally:
        staged.unpersist()


def stream_taxi_events(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    checkpoint_base: str,
    available_now: bool = False,
    processing_interval: str = "10 seconds",
    max_offsets_per_trigger: int = 10_000,
) -> None:
    """Drain or continuously consume the Kafka topic and publish Iceberg tables."""
    if max_offsets_per_trigger < 1:
        raise ValueError("max_offsets_per_trigger must be positive")

    checkpoint_base = checkpoint_base.rstrip("/")
    ensure_streaming_tables(spark)
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
    )

    trigger = {"availableNow": True} if available_now else {"processingTime": processing_interval}
    bronze_query = (
        kafka.writeStream.queryName("stratum_taxi_bronze")
        .foreachBatch(_process_raw_microbatch)
        .option("checkpointLocation", f"{checkpoint_base}/bronze_taxi_trips_stream")
        .trigger(**trigger)
        .start()
    )
    gold_query = None
    try:
        if available_now:
            bronze_query.awaitTermination()

        bronze = spark.readStream.format("iceberg").load(BRONZE_TABLE)
        accepted = bronze.filter(
            ~F.coalesce(F.col("is_late"), F.lit(False))
            & F.col("pickup_ts").isNotNull()
            & F.col("pu_location_id").isNotNull()
        )
        windowed = (
            accepted.withWatermark("pickup_ts", WATERMARK_DELAY)
            .groupBy(F.window("pickup_ts", WINDOW_DURATION), "pu_location_id")
            .agg(
                F.count("*").alias("trip_count"),
                F.sum(F.col("total_amount").cast("decimal(24, 6)")).alias("total_revenue"),
                F.avg(F.col("fare_amount").cast("decimal(24, 6)")).alias("avg_fare"),
                F.avg(F.col("trip_distance").cast("decimal(24, 6)")).alias("avg_distance"),
            )
        )
        gold_query = (
            windowed.writeStream.queryName("stratum_taxi_gold")
            .outputMode("update")
            .foreachBatch(_process_window_microbatch)
            .option("checkpointLocation", f"{checkpoint_base}/gold_bronze_windows")
            .trigger(**trigger)
            .start()
        )
        if available_now:
            gold_query.awaitTermination()
        else:
            spark.streams.awaitAnyTermination()
    finally:
        for query in (bronze_query, gold_query):
            if query is not None and query.isActive:
                query.stop()


def run_streaming(
    bootstrap_servers: str,
    topic: str,
    checkpoint_base: str,
    available_now: bool = False,
    processing_interval: str = "10 seconds",
    max_offsets_per_trigger: int = 10_000,
) -> None:
    spark = build_spark_session(
        "stratum-structured-streaming", extra_configs={"spark.sql.session.timeZone": "UTC"}
    )
    try:
        if metrics_port := os.getenv("STREAM_METRICS_PORT"):
            from ingestion.streaming.telemetry import start_metrics

            start_metrics(spark, int(metrics_port))
        stream_taxi_events(spark, bootstrap_servers, topic, checkpoint_base, available_now,
                           processing_interval, max_offsets_per_trigger)
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark Structured Streaming pipeline.")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw"))
    default_checkpoint = f"s3a://{os.getenv('S3_BUCKET_CHECKPOINTS', 'checkpoints')}/streaming"
    parser.add_argument("--checkpoint-base", default=os.getenv("STREAM_CHECKPOINT_BASE", default_checkpoint))
    parser.add_argument("--available-now", action="store_true", help="Drain available Kafka data and exit.")
    parser.add_argument("--interval", default=os.getenv("STREAM_PROCESSING_INTERVAL", "10 seconds"))
    parser.add_argument("--max-offsets-per-trigger", type=int, default=os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER", "10000"))
    args = parser.parse_args()

    run_streaming(
        bootstrap_servers=args.bootstrap,
        topic=args.topic,
        checkpoint_base=args.checkpoint_base,
        available_now=args.available_now,
        processing_interval=args.interval,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
    )


if __name__ == "__main__":
    main()
