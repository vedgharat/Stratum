"""In-container fixture and verification driver for the recovery tests."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from contextlib import closing
from threading import Event

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

from ingestion.config import get_settings
from ingestion.connectors.checkpoint import StateStore
from processing.maintenance.iceberg_ops import (
    list_snapshots,
    nessie_create_branch,
    nessie_create_tag,
    nessie_list_references,
    read_time_travel,
)

TOPIC = "stratum-recovery-test"
BRONZE_CHECKPOINT_DIR = "streaming/stratum-recovery-test/bronze_taxi_trips_stream"
WRITE_MARKER = "Test microbatch reached the Iceberg commit before its checkpoint commit"
RESULT_PREFIX = "STRATUM_RECOVERY_RESULT "
BROKEN_EVENT = b'{"payload":\xff'
EVENTS = (
    ("initial", 5.25),
    ("partial-commit", 14.25),
    None,
    ("initial", 99.0),
    ("pending", 8.50),
    ("after-restart", 6.25),
)
BACKUP_TABLE = "nessie.recovery.restore_probe"
BACKUP_BRANCH = "restore-preview"
BACKUP_TAG = "restore-release"
BACKUP_CHECKPOINT = "replay-42"


def event_bytes(event_id: str, total: float) -> bytes:
    timestamp = "2025-01-15T10:01:00+00:00"
    return json.dumps({
        "event_id": event_id,
        "event_ts": timestamp,
        "source_system": "recovery-fixture",
        "schema_version": "1.0.0",
        "payload": {
            "trip_id": event_id,
            "tpep_pickup_datetime": timestamp,
            "tpep_dropoff_datetime": "2025-01-15T10:11:00+00:00",
            "PULocationID": 161,
            "trip_distance": 2.5,
            "fare_amount": 4.5,
            "total_amount": total,
        },
    }).encode()


def produce(phase: str) -> None:
    bootstrap = get_settings().kafka.bootstrap_servers.split(",")
    if phase == "produce-initial":
        with closing(KafkaAdminClient(bootstrap_servers=bootstrap)) as admin:
            admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)])

    batches = {"produce-initial": range(1), "produce-pending": range(1, 5), "produce-restarted": range(5, 6)}
    with closing(KafkaProducer(bootstrap_servers=bootstrap, acks="all")) as producer:
        for offset in batches[phase]:
            event = EVENTS[offset]
            delivery = producer.send(TOPIC, value=event_bytes(*event) if event else BROKEN_EVENT).get(timeout=30)
            assert delivery.partition == 0 and delivery.offset == offset, delivery


def fingerprint(rows) -> dict[str, int | str]:
    canonical = json.dumps([list(row) for row in rows], separators=(",", ":")).encode()
    return {"rows": len(rows), "sha256": hashlib.sha256(canonical).hexdigest()}


def verify_stream(spark, processor, *, recovered: bool) -> dict:
    bronze = spark.sql(f"""
        SELECT event_id, kafka_topic, kafka_partition, kafka_offset, total_amount, is_late,
            sha2(raw_payload_bytes, 256)
        FROM {processor.BRONZE_TABLE} ORDER BY kafka_offset
    """).collect()
    expected_bronze = []
    for offset in ((0, 1, 4, 5) if recovered else (0,)):
        event_id, total = EVENTS[offset]
        checksum = hashlib.sha256(event_bytes(event_id, total)).hexdigest()
        expected_bronze.append((event_id, TOPIC, 0, offset, total, False, checksum))

    quarantine = spark.sql(f"""
        SELECT kafka_topic, kafka_partition, kafka_offset, sha2(raw_payload_bytes, 256)
        FROM {processor.QUARANTINE_TABLE} ORDER BY kafka_offset
    """).collect()
    expected_quarantine = [(TOPIC, 0, 2, hashlib.sha256(BROKEN_EVENT).hexdigest())] if recovered else []

    gold = spark.sql(f"""
        SELECT CAST(window_start AS STRING), CAST(window_end AS STRING), pu_location_id, trip_count,
            total_revenue, avg_fare, avg_distance
        FROM {processor.GOLD_TABLE} ORDER BY window_start, pu_location_id
    """).collect()
    expected_gold = [("2025-01-15 10:00:00", "2025-01-15 10:05:00", 161,
                      len(expected_bronze), sum(row[4] for row in expected_bronze), 4.5, 2.5)]

    result = {"bronze": fingerprint(bronze), "quarantine": fingerprint(quarantine), "gold": fingerprint(gold)}
    assert result == {"bronze": fingerprint(expected_bronze), "quarantine": fingerprint(expected_quarantine),
                      "gold": fingerprint(expected_gold)}, result
    return result


def run_stream(spark, phase: str) -> dict:
    from ingestion.streaming import stream_processor

    if phase == "stream-interrupt":
        process_batch = stream_processor._process_raw_microbatch

        def block_after_iceberg_commit(batch_df, batch_id):
            assert batch_id == 1, f"Expected to interrupt batch 1, got {batch_id}"
            process_batch(batch_df, batch_id)
            for table, offset in ((stream_processor.BRONZE_TABLE, 1), (stream_processor.QUARANTINE_TABLE, 2)):
                assert spark.table(table).where(f"kafka_offset = {offset}").count() == 1, (table, offset)
            # The real Iceberg writes are visible and Spark has yet to commit the offsets.
            print(WRITE_MARKER, flush=True)
            Event().wait(timeout=180)
            raise RuntimeError("The test did not interrupt the driver after the Iceberg commit")

        stream_processor._process_raw_microbatch = block_after_iceberg_commit

    checkpoint = f"{os.environ['STREAM_CHECKPOINT_BASE'].rstrip('/')}/{TOPIC}"
    stream_processor.stream_taxi_events(
        spark, get_settings().kafka.bootstrap_servers, TOPIC, checkpoint,
        available_now=True, max_offsets_per_trigger=2,
    )
    return verify_stream(spark, stream_processor, recovered=phase == "stream-recover")


def on_reference(spark, reference: str):
    session = spark.newSession()
    session.conf.set("spark.sql.catalog.nessie.ref", reference)
    return session


def seed_backup(spark) -> None:
    settings = get_settings()
    StateStore(pg_dsn=settings.postgres.dsn).save_checkpoint("offline-restore", "probe", BACKUP_CHECKPOINT)
    spark.sql("CREATE NAMESPACE nessie.recovery")
    spark.sql(f"CREATE TABLE {BACKUP_TABLE} (id INT, marker STRING) USING iceberg")
    spark.sql(f"INSERT INTO {BACKUP_TABLE} VALUES (1, 'original')")
    nessie_create_branch(BACKUP_BRANCH, settings.nessie.default_ref, settings.nessie.uri)
    nessie_create_tag(BACKUP_TAG, settings.nessie.default_ref, settings.nessie.uri)
    spark.sql(f"INSERT INTO {BACKUP_TABLE} VALUES (2, 'live')")
    on_reference(spark, BACKUP_BRANCH).sql(f"INSERT INTO {BACKUP_TABLE} VALUES (3, 'preview')")


def inspect_backup(spark) -> dict:
    settings = get_settings()
    expected_refs = {settings.nessie.default_ref: "BRANCH", BACKUP_BRANCH: "BRANCH", BACKUP_TAG: "TAG"}
    refs = {ref["name"]: {"type": ref["type"], "hash": ref["hash"]}
            for ref in nessie_list_references(settings.nessie.uri)}
    assert {name: ref["type"] for name, ref in refs.items()} == expected_refs, refs
    assert len({ref["hash"] for ref in refs.values()}) == len(expected_refs), refs

    original = fingerprint([(1, "original")])
    expected = {settings.nessie.default_ref: fingerprint([(1, "original"), (2, "live")]),
                BACKUP_BRANCH: fingerprint([(1, "original"), (3, "preview")]), BACKUP_TAG: original}
    tables = {}
    for ref, latest in expected.items():
        session = on_reference(spark, ref)
        current = fingerprint(session.table(BACKUP_TABLE).orderBy("id").collect())
        assert current == latest, (ref, current)

        snapshots = {}
        for snapshot in list_snapshots(session, BACKUP_TABLE):
            snapshot_id = snapshot["snapshot_id"]
            rows = read_time_travel(session, BACKUP_TABLE, snapshot_id=snapshot_id).orderBy("id").collect()
            snapshots[snapshot_id] = {"parent": snapshot["parent_id"], "data": fingerprint(rows)}
        assert len(snapshots) == (1 if ref == BACKUP_TAG else 2), (ref, snapshots)
        for snapshot in snapshots.values():
            assert snapshot["data"] == (original if snapshot["parent"] is None else latest), (ref, snapshot)
        tables[ref] = {"current": current, "snapshots": snapshots}
    return {"references": refs, "tables": tables}


def main() -> None:
    phase = sys.argv[1]
    if phase.startswith("produce-"):
        produce(phase)
        return

    from processing.spark_session import build_spark_session

    stream = phase.startswith("stream-")
    spark = build_spark_session(
        f"stratum-recovery-{phase}", master=None if stream else "local[1]", shuffle_partitions=2,
        extra_configs={"spark.sql.catalog.nessie.cache-enabled": "false"},
    )
    try:
        if stream:
            result = run_stream(spark, phase)
        else:
            if phase == "backup-seed":
                seed_backup(spark)
            result = inspect_backup(spark)
        print(RESULT_PREFIX + json.dumps(result, sort_keys=True), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
