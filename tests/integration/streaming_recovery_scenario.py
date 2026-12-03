"""End-to-end Spark driver for the Docker-backed streaming recovery test."""

from __future__ import annotations

import json
import os
import uuid
from contextlib import closing

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from ingestion.streaming import stream_processor
from processing.maintenance.iceberg_ops import nessie_create_branch, nessie_get_reference
from processing.spark_session import build_spark_session

BRONZE = "nessie.bronze.taxi_trips_stream"
GOLD = "nessie.gold.stream_window_metrics"
QUARANTINE = "nessie.quarantine.taxi_trips_stream"


def event(event_id, time, *, source="fixture-a", total=14.25, version="1.0.0"):
    pickup = f"2025-01-15T{time}:00+00:00"
    return json.dumps({
        "event_id": event_id,
        "event_ts": pickup,
        "source_system": source,
        "schema_version": version,
        "payload": {
            "trip_id": event_id,
            "VendorID": 1,
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": "2025-01-15T11:00:00+00:00",
            "PULocationID": 161,
            "DOLocationID": 138,
            "trip_distance": 2.5,
            "fare_amount": 4.5,
            "total_amount": total,
        },
    }).encode()


def run_scenario(spark, producer, topic, bootstrap, checkpoint):
    def send(value, partition):
        return producer.send(topic, value=value, partition=partition).get(timeout=30)

    def drain(base=checkpoint):
        stream_processor.stream_taxi_events(
            spark, bootstrap, topic, base, available_now=True, max_offsets_per_trigger=10,
        )
        for name in (BRONZE, GOLD, QUARANTINE):
            spark.catalog.refreshTable(name)

    def windows():
        return {
            (row[0].isoformat(), row[1]): (row[2], row[3])
            for row in spark.sql(f"SELECT window_start, pu_location_id, trip_count, total_revenue FROM {GOLD}")
            .collect()
        }

    accepted = send(event("trip-a", "10:01"), 0)
    send(event("trip-a", "10:01", total=99.0), 0)
    send(event("trip-a", "10:01", source="fixture-b", total=5.75, version="1.1.0"), 1)
    send(event("unsupported", "10:02", version="9.9.9"), 1)
    corrupt = b'{"payload":\xff'
    malformed = [send(corrupt, partition) for partition in (0, 1)]
    assert malformed[0].offset == malformed[1].offset

    drain()
    canonical = spark.sql(f"SELECT kafka_partition, kafka_offset, total_amount FROM {BRONZE} "
                          "WHERE event_id = 'trip-a' AND source_system = 'fixture-a'").collect()
    assert [tuple(row) for row in canonical] == [(accepted.partition, accepted.offset, 14.25)]
    assert spark.table(BRONZE).count() == 2
    assert windows() == {("2025-01-15T10:00:00", 161): (2, 20.0)}

    invalid = spark.table(QUARANTINE).collect()
    assert len(invalid) == len({row.quarantine_id for row in invalid}) == 3
    assert {
        (row.kafka_topic, row.kafka_partition, row.kafka_offset)
        for row in invalid if bytes(row.raw_payload_bytes) == corrupt
    } == {(topic, msg.partition, msg.offset) for msg in malformed}

    send(event("advance-watermark", "10:27"), 0)
    drain()

    send(event("late", "10:02", total=8.0), 1)
    send(event("within-watermark", "10:26", total=10.0), 1)
    send(event("trip-a", "10:01"), 0)
    drain()

    assert spark.table(BRONZE).count() == 5
    assert spark.sql(f"SELECT is_late FROM {BRONZE} WHERE event_id = 'late'").first()[0]
    expected = {
        ("2025-01-15T10:00:00", 161): (2, 20.0),
        ("2025-01-15T10:25:00", 161): (2, 24.25),
    }
    assert windows() == expected

    # Starting at earliest with a fresh checkpoint must preserve committed results.
    drain(f"{checkpoint}/replay")
    assert spark.table(BRONZE).count() == 5
    assert spark.table(QUARANTINE).count() == 3
    assert windows() == expected


def main():
    name = f"stream-check-{uuid.uuid4().hex[:12]}"
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    checkpoint = f"{os.environ['STREAM_CHECKPOINT_BASE'].rstrip('/')}/{name}"
    uri = os.getenv("NESSIE_URI", "http://nessie:19120/api/v2").rstrip("/")
    warehouse = f"{os.getenv('NESSIE_WAREHOUSE_URI', 's3a://lakehouse/warehouse').rstrip('/')}/{name}"
    config = requests.get(f"{uri}/config", timeout=15)
    config.raise_for_status()
    nessie_create_branch(name, config.json()["defaultBranch"], uri, from_hash=config.json()["noAncestorHash"])

    with closing(KafkaAdminClient(bootstrap_servers=bootstrap.split(","))) as admin:
        admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=1)])
        spark = build_spark_session(
            "stratum-streaming-recovery-test", nessie_ref=name, shuffle_partitions=2,
            extra_configs={"spark.sql.catalog.nessie.warehouse": warehouse, "spark.sql.session.timeZone": "UTC"},
        )
        try:
            with closing(KafkaProducer(bootstrap_servers=bootstrap.split(","), acks="all")) as producer:
                run_scenario(spark, producer, name, bootstrap, checkpoint)
            print("Kafka to Iceberg replay and checkpoint recovery passed")
        finally:
            spark.stop()
            admin.delete_topics([name])
            branch = nessie_get_reference(name, uri)
            deletion = requests.delete(f"{uri}/trees/{name}@{branch['hash']}", params={"type": "BRANCH"}, timeout=15)
            deletion.raise_for_status()


if __name__ == "__main__":
    main()
