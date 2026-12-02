"""Deterministic Kafka KRaft taxi trip event producer with anomaly injection."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaProducer

from ingestion.generators.taxi_generator import generate_taxi_trip_records
from ingestion.logging_utils import get_logger

logger = get_logger(__name__)


def produce_taxi_events(
    bootstrap_servers: str,
    topic: str,
    count: int = 200,
    rate_per_sec: float = 50.0,
    seed: int = 101,
    duplicate_rate: float = 0.05,
    malformed_rate: float = 0.03,
    late_rate: float = 0.05,
    schema_drift_rate: float = 0.05,
) -> dict[str, int]:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
    )

    sent = 0
    malformed_sent = 0
    interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    now_base = datetime.now(timezone.utc)

    try:
        for idx, rec in enumerate(
            generate_taxi_trip_records(
                count=count,
                seed=seed,
                start_time=now_base,
                duplicate_rate=duplicate_rate,
                malformed_rate=malformed_rate,
                late_rate=late_rate,
                schema_drift_rate=schema_drift_rate,
            )
        ):
            if rec.get("VendorID") == "INVALID_VENDOR":
                # Deliberately send raw malformed JSON string for DLQ/quarantine testing
                bad_payload = json.dumps(
                    {
                        "event_id": rec["trip_id"],
                        "event_ts": "invalid-ts",
                        "source_system": "kafka_taxi_sim",
                        "schema_version": "1.0.0",
                        "payload": rec,
                    }
                ).encode("utf-8")
                producer.send(topic, key=rec["trip_id"], value=bad_payload)
                malformed_sent += 1
            else:
                envelope: dict[str, Any] = {
                    "event_id": rec["trip_id"],
                    "event_ts": rec["tpep_pickup_datetime"],
                    "source_system": "kafka_taxi_sim",
                    "schema_version": "1.1.0" if "dispatch_channel" in rec else "1.0.0",
                    "payload": rec,
                }
                producer.send(topic, key=rec["trip_id"], value=envelope)
            sent += 1
            if interval > 0 and idx < count - 1:
                time.sleep(interval)
        producer.flush(timeout=30)
    finally:
        producer.close()

    return {"sent": sent, "malformed_injected": malformed_sent}


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce synthetic taxi trip events to Kafka.")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw"))
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--duplicate-rate", type=float, default=0.05)
    parser.add_argument("--malformed-rate", type=float, default=0.03)
    parser.add_argument("--late-rate", type=float, default=0.05)
    args = parser.parse_args()

    stats = produce_taxi_events(
        bootstrap_servers=args.bootstrap,
        topic=args.topic,
        count=args.count,
        rate_per_sec=args.rate,
        seed=args.seed,
        duplicate_rate=args.duplicate_rate,
        malformed_rate=args.malformed_rate,
        late_rate=args.late_rate,
    )
    logger.info(f"Produced Kafka taxi events: {stats}", extra={"stage": "produce"})


if __name__ == "__main__":
    main()
