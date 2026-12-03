"""Deterministic Kafka KRaft taxi trip event producer with anomaly injection."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
from datetime import datetime
from typing import Any

from kafka import KafkaProducer

from ingestion.generators.taxi_generator import generate_taxi_trip_records
from ingestion.logging_utils import get_logger

logger = get_logger(__name__)
MAX_PENDING_SENDS = 256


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
    start_time: datetime | None = None,
) -> dict[str, int]:
    if not math.isfinite(rate_per_sec) or rate_per_sec < 0:
        raise ValueError("rate_per_sec must be a finite non-negative number")
    if start_time is not None and start_time.utcoffset() is None:
        raise ValueError("start_time must include a timezone offset")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
    )

    sent = 0
    malformed_sent = 0
    interval = 1.0 / rate_per_sec if rate_per_sec > 0 else 0.0
    pending = []

    def acknowledge_pending() -> None:
        nonlocal sent, malformed_sent
        for delivery, malformed in pending:
            delivery.get(timeout=30)
            sent += 1
            malformed_sent += malformed
        pending.clear()

    try:
        started_at = time.monotonic()
        for idx, rec in enumerate(
            generate_taxi_trip_records(
                count=count,
                seed=seed,
                start_time=start_time,
                duplicate_rate=duplicate_rate,
                malformed_rate=malformed_rate,
                late_rate=late_rate,
                schema_drift_rate=schema_drift_rate,
            )
        ):
            if interval:
                time.sleep(max(0, started_at + idx * interval - time.monotonic()))
            malformed = rec.get("VendorID") == "INVALID_VENDOR"
            if malformed:
                # Truncated JSON exercises the parser, while the key identifies the fixture.
                value: bytes | dict[str, Any] = f'{{"event_id":{json.dumps(rec["trip_id"])},"payload":'.encode()
            else:
                value = {
                    "event_id": rec["trip_id"],
                    "event_ts": rec["tpep_pickup_datetime"],
                    "source_system": "kafka_taxi_sim",
                    "schema_version": "1.1.0" if "dispatch_channel" in rec else "1.0.0",
                    "payload": rec,
                }
            pending.append((producer.send(topic, key=rec["trip_id"], value=value), malformed))
            if len(pending) == MAX_PENDING_SENDS:
                acknowledge_pending()
        acknowledge_pending()
    finally:
        producer.close(timeout=5)

    return {"sent": sent, "malformed_injected": malformed_sent}


def main() -> None:
    parser = argparse.ArgumentParser(description="Produce synthetic taxi trip events to Kafka.")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw"))
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--start-time", type=datetime.fromisoformat, help="ISO 8601 event start with UTC offset.")
    parser.add_argument("--duplicate-rate", type=float, default=0.05)
    parser.add_argument("--malformed-rate", type=float, default=0.03)
    parser.add_argument("--late-rate", type=float, default=0.05)
    parser.add_argument("--schema-drift-rate", type=float, default=0.05)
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
        schema_drift_rate=args.schema_drift_rate,
        start_time=args.start_time,
    )
    logger.info(f"Produced Kafka taxi events: {stats}", extra={"stage": "produce"})


if __name__ == "__main__":
    main()
