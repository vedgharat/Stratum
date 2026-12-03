"""Deterministic synthetic NYC taxi trip, weather, and malformed/late-event generator."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

# Representative NYC TLC LocationIDs including JFK (132), LaGuardia (138), Newark (1), and Manhattan zones
ZONE_IDS = [1, 4, 12, 13, 43, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 132, 138, 140, 141, 142, 143, 144, 148, 151, 158, 161, 162, 163, 164, 170, 186, 209, 211, 224, 229, 230, 231, 232, 233, 234, 236, 237, 238, 239, 246, 249, 261, 262, 263]
AIRPORT_ZONES = {1, 132, 138}
PAYMENT_TYPES = [1, 1, 1, 1, 2, 2, 3, 4]  # Weighted toward Credit Card (1) and Cash (2)


def generate_taxi_trip_records(
    count: int = 1000,
    seed: int = 42,
    start_time: datetime | None = None,
    duplicate_rate: float = 0.02,
    malformed_rate: float = 0.01,
    late_rate: float = 0.02,
    schema_drift_rate: float = 0.0,
) -> Iterator[dict[str, Any]]:
    """Yield deterministic synthetic NYC TLC-compatible taxi trip records with configurable anomalies."""
    if count < 0:
        raise ValueError("count must be non-negative")
    for name, rate in (
        ("duplicate_rate", duplicate_rate),
        ("malformed_rate", malformed_rate),
        ("late_rate", late_rate),
        ("schema_drift_rate", schema_drift_rate),
    ):
        if not 0.0 <= rate <= 1.0:
            raise ValueError(f"{name} must be between 0 and 1")

    rng = random.Random(seed)
    base_ts = start_time or datetime(2025, 1, 15, 8, 0, 0, tzinfo=timezone.utc)
    recent_valid: list[dict[str, Any]] = []

    for idx in range(count):
        # Inject duplicate event
        if recent_valid and duplicate_rate > 0 and rng.random() < duplicate_rate:
            yield dict(rng.choice(recent_valid))
            continue

        # Inject malformed record (missing required fields or invalid numeric types)
        if malformed_rate > 0 and rng.random() < malformed_rate:
            yield {
                "trip_id": f"bad-{seed}-{idx}",
                "VendorID": "INVALID_VENDOR",
                "tpep_pickup_datetime": "not-a-timestamp",
                "passenger_count": -3,
                "trip_distance": "NaN_DIST",
                "total_amount": None,
            }
            continue

        pickup_offset_sec = idx * 3 + rng.randint(0, 60)
        pickup_dt = base_ts + timedelta(seconds=pickup_offset_sec)

        # Inject late-arriving event (shifted back 2-12 hours)
        if late_rate > 0 and rng.random() < late_rate:
            pickup_dt = pickup_dt - timedelta(hours=rng.randint(2, 12))

        duration_sec = rng.randint(180, 2700)
        dropoff_dt = pickup_dt + timedelta(seconds=duration_sec)
        pu_loc = rng.choice(ZONE_IDS)
        do_loc = rng.choice(ZONE_IDS)
        distance = round(max(0.2, rng.gauss(3.2, 2.5)), 2)
        if pu_loc in AIRPORT_ZONES or do_loc in AIRPORT_ZONES:
            distance = round(rng.uniform(8.5, 22.0), 2)

        fare = round(3.0 + distance * 2.8 + (duration_sec / 60.0) * 0.45, 2)
        payment_type = rng.choice(PAYMENT_TYPES)
        tip = round(fare * rng.uniform(0.12, 0.25), 2) if payment_type == 1 else 0.0
        tolls = 6.94 if (pu_loc in AIRPORT_ZONES or do_loc in AIRPORT_ZONES) and rng.random() < 0.65 else 0.0
        congestion = 2.5 if pu_loc not in AIRPORT_ZONES else 0.0
        airport_fee = 1.75 if pu_loc in AIRPORT_ZONES else 0.0
        total = round(fare + tip + tolls + congestion + airport_fee + 1.0, 2)

        record: dict[str, Any] = {
            "trip_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "VendorID": rng.choice([1, 2]),
            "tpep_pickup_datetime": pickup_dt.isoformat(),
            "tpep_dropoff_datetime": dropoff_dt.isoformat(),
            "passenger_count": rng.choice([1, 1, 1, 2, 2, 3, 4]),
            "trip_distance": distance,
            "RatecodeID": 2 if (pu_loc == 132 or do_loc == 132) else 1,
            "store_and_fwd_flag": "N",
            "PULocationID": pu_loc,
            "DOLocationID": do_loc,
            "payment_type": payment_type,
            "fare_amount": fare,
            "extra": 1.0,
            "mta_tax": 0.5,
            "tip_amount": tip,
            "tolls_amount": tolls,
            "improvement_surcharge": 0.3,
            "total_amount": total,
            "congestion_surcharge": congestion,
            "Airport_fee": airport_fee,
        }

        if schema_drift_rate > 0 and rng.random() < schema_drift_rate:
            record["dispatch_channel"] = rng.choice(["street_hail", "e_hail", "airport_queue"])
            record["surge_multiplier"] = round(rng.uniform(1.0, 1.8), 2)

        if len(recent_valid) < 50:
            recent_valid.append(record)
        yield record
