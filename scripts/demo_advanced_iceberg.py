"""Verify Iceberg table history and Nessie promotion using a fresh demo namespace."""

from __future__ import annotations

import json
import uuid
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import DataFrame, Row, SparkSession

from processing.maintenance.iceberg_ops import (
    compact_data_files,
    evolve_partition_add_field,
    evolve_schema_add_column,
    expire_snapshot_metadata,
    expire_snapshots,
    nessie_create_branch,
    nessie_create_tag,
    nessie_get_reference,
    nessie_merge_branch,
    read_time_travel,
    rewrite_manifests,
    rollback_to_snapshot,
    table_storage_stats,
)
from processing.spark_session import build_spark_session


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _rows(frame: DataFrame) -> list[Row]:
    return frame.orderBy("id").collect()


def _current_snapshot(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()[0][0]


def _configure_catalog(spark: SparkSession, name: str, reference: str) -> None:
    for option in ("", ".catalog-impl", ".uri", ".warehouse", ".authentication.type", ".cache-enabled"):
        value = spark.conf.get(f"spark.sql.catalog.nessie{option}")
        spark.conf.set(f"spark.sql.catalog.{name}{option}", value)
    spark.conf.set(f"spark.sql.catalog.{name}.ref", reference)


def _seed_table(spark: SparkSession, table: str) -> None:
    spark.sql(
        f"""
        CREATE TABLE {table} (id STRING, zone_id INT, event_ts TIMESTAMP, fare DOUBLE)
        USING iceberg
        PARTITIONED BY (days(event_ts))
        TBLPROPERTIES ('format-version' = '2')
        """
    )
    spark.sql(
        f"""
        INSERT INTO {table} VALUES
            ('r1', 132, TIMESTAMP '2025-01-15 09:00:00', 55.0),
            ('r2', 161, TIMESTAMP '2025-01-15 10:00:00', 18.5),
            ('r3', 138, TIMESTAMP '2025-01-15 11:00:00', 42.0)
        """
    )


def _verify_row_changes(spark: SparkSession, table: str, seed_rows: list[Row], seed_snapshot: int) -> None:
    spark.sql(f"UPDATE {table} SET fare = 60.0 WHERE id = 'r1'")
    spark.sql(f"DELETE FROM {table} WHERE id = 'r3'")
    spark.sql(
        f"""
        MERGE INTO {table} AS target
        USING (
          SELECT * FROM VALUES
            ('r2', 161, TIMESTAMP '2025-01-15 10:00:00', CAST(20.5 AS DOUBLE)),
            ('r4', 230, TIMESTAMP '2025-01-15 12:00:00', CAST(22.0 AS DOUBLE))
          AS source_rows(id, zone_id, event_ts, fare)
        ) AS source
        ON target.id = source.id
        WHEN MATCHED THEN UPDATE SET fare = source.fare
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    changes = _rows(spark.table(table).select("id", "fare"))
    _require(changes == [("r1", 60.0), ("r2", 20.5), ("r4", 22.0)], "Unexpected rows after UPDATE, DELETE or MERGE")
    historical = read_time_travel(spark, table, snapshot_id=seed_snapshot)
    _require(_rows(historical) == seed_rows, "Original snapshot changed")

    rollback_to_snapshot(spark, table, seed_snapshot)
    _require(_current_snapshot(spark, table) == seed_snapshot, "Rollback selected an unexpected snapshot")
    _require(_rows(spark.table(table)) == seed_rows, "Rollback failed to restore the original rows")


def _evolve_table(spark: SparkSession, table: str, seed_rows: list[Row], seed_snapshot: int) -> None:
    evolve_schema_add_column(spark, table, "dispatch_channel", "STRING")
    evolve_partition_add_field(spark, table, "bucket(4, zone_id)")

    for index in range(3):
        # Identical day and zone yield separate small files in one partition for compaction.
        spark.sql(
            f"INSERT INTO {table} VALUES "
            f"('batch-{index}', 132, TIMESTAMP '2025-01-16 08:00:00', {15.0 + index}, 'e_hail')"
        )

    specs = spark.sql(f"SELECT DISTINCT spec_id FROM {table}.files").collect()
    _require(len(specs) == 2, "Current files should span the original and evolved partition specs")

    evolved = spark.table(table)
    existing = _rows(evolved.where("dispatch_channel IS NULL").select("id", "zone_id", "event_ts", "fare"))
    _require(existing == seed_rows, "Existing rows should retain their values and a null dispatch channel")
    historical = read_time_travel(spark, table, snapshot_id=seed_snapshot)
    _require(historical.columns == ["id", "zone_id", "event_ts", "fare"], "Historical schema changed")
    _require(_rows(historical) == seed_rows, "Schema evolution changed the historical rows")

    incremental = (
        spark.read.format("iceberg")
        .option("start-snapshot-id", seed_snapshot)
        .option("end-snapshot-id", _current_snapshot(spark, table))
        .load(table)
    )
    appended = _rows(evolved.where("event_ts >= TIMESTAMP '2025-01-16 00:00:00'"))
    _require([row.id for row in appended] == ["batch-0", "batch-1", "batch-2"], "Unexpected appended rows")
    _require(_rows(incremental) == appended, "Incremental scan diverged from the appended data")


def _verify_concurrent_appends(spark: SparkSession, table: str) -> int:
    spark.sql(f"CREATE TABLE {table} (id INT) USING iceberg")
    with ThreadPoolExecutor(max_workers=2) as writers:
        commits = [
            writers.submit(spark.sql, f"INSERT INTO {table} VALUES ({identifier})")
            for identifier in (1, 2)
        ]
        for commit in commits:
            commit.result()
    rows = _rows(spark.table(table))
    _require(rows == [(1,), (2,)], "Concurrent append lost or duplicated rows")
    return len(rows)


def _run_demo(spark: SparkSession) -> None:
    run_id = uuid.uuid4().hex[:12]
    namespace = f"iceberg_demo_{run_id}"
    main_table = f"nessie.{namespace}.trips"
    staged_table = f"nessie_stage.{namespace}.trips"
    release_table = f"nessie_release.{namespace}.trips"
    staging_ref = f"etl-promo-{run_id}"
    tag_name = f"release-{run_id}"
    target_ref = spark.conf.get("spark.sql.catalog.nessie.ref")
    nessie_uri = spark.conf.get("spark.sql.catalog.nessie.uri")
    target = nessie_get_reference(target_ref, nessie_uri)
    _require(target["type"] == "BRANCH", "Set NESSIE_DEFAULT_REF to a branch")

    spark.sql(f"CREATE NAMESPACE nessie.{namespace}")
    _seed_table(spark, main_table)
    seed_rows = _rows(spark.table(main_table))
    seed_snapshot = _current_snapshot(spark, main_table)
    fork_hash = nessie_get_reference(target_ref, nessie_uri)["hash"]
    branch = nessie_create_branch(staging_ref, target_ref, nessie_uri, from_hash=fork_hash)
    _require(branch["hash"] == fork_hash, "Staging branch did not start at the expected catalog commit")
    _configure_catalog(spark, "nessie_stage", staging_ref)
    _require(_current_snapshot(spark, staged_table) == seed_snapshot, "Branch should share the seed snapshot")

    _verify_row_changes(spark, staged_table, seed_rows, seed_snapshot)
    _evolve_table(spark, staged_table, seed_rows, seed_snapshot)
    concurrent_rows = _verify_concurrent_appends(spark, f"nessie_stage.{namespace}.concurrent_appends")

    before_rows = _rows(spark.table(staged_table))
    before_stats = table_storage_stats(spark, staged_table)
    manifest_rewrite = rewrite_manifests(spark, staged_table)
    _require(manifest_rewrite["rewritten_manifests_count"] > 0, "Manifest rewrite found no fixture manifests")
    compaction = compact_data_files(spark, staged_table)
    _require(compaction["rewritten_data_files_count"] >= 2, "Expected multiple compacted files")
    expiry = expire_snapshots(spark, staged_table, older_than_hours=0, retain_last=2)
    _require(expiry.get("status") == "skipped", "Snapshot expiry must preserve shared Nessie files")

    stage_hash = nessie_get_reference(staging_ref, nessie_uri)["hash"]
    compacted_snapshot = _current_snapshot(spark, staged_table)
    after_stats = table_storage_stats(spark, staged_table)
    _require(after_stats["file_count"] < before_stats["file_count"], "Expected fewer files after compaction")
    _require(_rows(spark.table(staged_table)) == before_rows, "Maintenance changed table contents")
    historical = read_time_travel(spark, staged_table, snapshot_id=seed_snapshot)
    _require(_rows(historical) == seed_rows, "Historical data changed")
    validated_head = nessie_get_reference(staging_ref, nessie_uri)["hash"]
    _require(validated_head == stage_hash, "Staging changed during validation")

    _require(_rows(spark.table(main_table)) == seed_rows, "Staged rows became visible before promotion")
    _require(_current_snapshot(spark, main_table) == seed_snapshot, "Target snapshot changed before the merge")
    promotion = nessie_merge_branch(staging_ref, target_ref, nessie_uri, source_hash=stage_hash)
    _require(promotion["wasApplied"] and promotion["wasSuccessful"], "Nessie did not apply the promotion")
    _require(_rows(spark.table(main_table)) == before_rows, "Promoted rows differ from the validated rows")
    _require(_current_snapshot(spark, main_table) == compacted_snapshot, "Promoted snapshot differs from stage")

    release_hash = promotion["resultantTargetHash"]
    tag = nessie_create_tag(tag_name, target_ref, nessie_uri, from_hash=release_hash)
    _require(tag["hash"] == release_hash, "Release tag points at an unexpected catalog commit")
    _configure_catalog(spark, "nessie_release", tag_name)
    _require(_rows(spark.table(release_table)) == before_rows, "Release tag rows differ from the target")
    metadata_expiry = expire_snapshot_metadata(spark, staged_table, older_than_hours=0, retain_last=2)
    _require(metadata_expiry["expired_snapshots"] > 0, "Expected older snapshot metadata to expire on staging")
    _require(metadata_expiry["retained_snapshots"] >= 2, "Expected retained snapshots on staging")
    _require(_rows(spark.table(staged_table)) == before_rows, "Metadata expiration changed current rows")
    historical_release = read_time_travel(spark, release_table, snapshot_id=seed_snapshot)
    _require(_rows(historical_release) == seed_rows, "Metadata expiry affected history pinned by the release tag")

    print(
        json.dumps(
            {
                "table": main_table,
                "target_ref": target_ref,
                "staging_ref": staging_ref,
                "release_tag": tag_name,
                "release_commit": release_hash,
                "initial_snapshot": seed_snapshot,
                "compacted_snapshot": compacted_snapshot,
                "manifest_rewrite": manifest_rewrite,
                "compaction": compaction,
                "before_compaction": before_stats,
                "after_compaction": after_stats,
                "snapshot_expiration": metadata_expiry,
                "concurrent_append_rows": concurrent_rows,
            },
            sort_keys=True,
        )
    )
    print("=== Phase 3 Advanced Iceberg & Nessie Verification PASSED ===")


def main() -> None:
    spark = build_spark_session(
        "stratum-phase3-advanced-iceberg", extra_configs={"spark.sql.catalog.nessie.cache-enabled": "false"}
    )
    try:
        _run_demo(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
