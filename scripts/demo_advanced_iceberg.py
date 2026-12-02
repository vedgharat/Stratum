"""Phase 3 Advanced Iceberg & Project Nessie verification script."""

from __future__ import annotations

import uuid

from pyspark.sql import functions as F

from processing.maintenance.iceberg_ops import (
    compact_data_files,
    evolve_partition_add_field,
    evolve_schema_add_column,
    expire_snapshots,
    list_snapshots,
    nessie_create_branch,
    nessie_create_tag,
    nessie_merge_branch,
    read_time_travel,
    rewrite_manifests,
    rollback_to_snapshot,
    table_storage_stats,
)
from processing.spark_session import build_spark_session


def main() -> None:
    spark = build_spark_session("stratum-phase3-advanced-iceberg")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.lab")
    tbl = "nessie.lab.iceberg_feature_demo"
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")

    # 1. Hidden partitioning + format-version=2
    spark.sql(
        f"""
        CREATE TABLE {tbl} (
            id STRING,
            zone_id INT,
            event_ts TIMESTAMP,
            fare DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(event_ts))
        TBLPROPERTIES ('format-version'='2')
        """
    )

    # Snapshot 1: initial insert
    spark.sql(
        f"""
        INSERT INTO {tbl} VALUES
            ('r1', 132, TIMESTAMP '2025-01-15 09:00:00', 55.0),
            ('r2', 161, TIMESTAMP '2025-01-15 10:00:00', 18.5),
            ('r3', 138, TIMESTAMP '2025-01-15 11:00:00', 42.0)
        """
    )
    snap1 = list_snapshots(spark, tbl)[0]["snapshot_id"]

    # Snapshot 2: Row-level UPDATE + DELETE + MERGE
    spark.sql(f"UPDATE {tbl} SET fare = 60.0 WHERE id = 'r1'")
    spark.sql(f"DELETE FROM {tbl} WHERE id = 'r3'")
    spark.sql(
        f"""
        MERGE INTO {tbl} t
        USING (SELECT 'r4' AS id, 230 AS zone_id, TIMESTAMP '2025-01-15 12:00:00' AS event_ts, 22.0 AS fare) s
        ON t.id = s.id
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    snap2 = list_snapshots(spark, tbl)[0]["snapshot_id"]
    assert snap1 != snap2

    # 2. Time-travel query verifies Snapshot 1 still has 3 rows & fare=55.0
    hist_df = read_time_travel(spark, tbl, snapshot_id=snap1)
    assert hist_df.count() == 3, f"Expected 3 rows at snap1, got {hist_df.count()}"
    r1_hist = hist_df.filter(F.col("id") == "r1").collect()[0]["fare"]
    assert r1_hist == 55.0

    # 3. Rollback to snap1, verify, then move forward again
    rollback_to_snapshot(spark, tbl, snap1)
    assert spark.table(tbl).count() == 3

    # 4. Schema evolution + Partition evolution
    evolve_schema_add_column(spark, tbl, "dispatch_channel", "STRING", "Added in schema evolution demo")
    evolve_partition_add_field(spark, tbl, "bucket(4, zone_id)")

    # Write multiple small commits to exercise compaction & manifest rewrite
    for i in range(4):
        spark.sql(
            f"INSERT INTO {tbl} VALUES ('batch-{i}', {100 + i}, TIMESTAMP '2025-01-16 08:00:00', {15.0 + i}, 'e_hail')"
        )
    before_stats = table_storage_stats(spark, tbl)
    compact_res = compact_data_files(spark, tbl, target_file_size_bytes=67_108_864)
    manifest_res = rewrite_manifests(spark, tbl)
    expire_res = expire_snapshots(spark, tbl, older_than_hours=0, retain_last=2)
    after_stats = table_storage_stats(spark, tbl)

    print("Before compaction:", before_stats)
    print("Compact result:", compact_res)
    print("Manifest rewrite:", manifest_res)
    print("Expire snapshots:", expire_res)
    print("After compaction:", after_stats)
    assert after_stats["total_records"] == before_stats["total_records"]

    # 5. Nessie catalog-level branching, isolated write, validation, and promotion to main
    branch = f"etl-promo-{uuid.uuid4().hex[:6]}"
    nessie_create_branch(branch, from_ref="main")
    branch_spark = build_spark_session("stratum-phase3-branch", nessie_ref=branch)
    # Create an isolated table or modify on the branch
    branch_tbl = f"nessie.lab.branch_promo_{uuid.uuid4().hex[:6]}"
    branch_spark.sql(f"CREATE TABLE {branch_tbl} (id INT, val STRING) USING iceberg")
    branch_spark.sql(f"INSERT INTO {branch_tbl} VALUES (1, 'validated-on-branch')")
    assert branch_spark.table(branch_tbl).count() == 1

    # Verify main does NOT yet see the table committed on branch
    main_tables = [r["tableName"] for r in spark.sql("SHOW TABLES IN nessie.lab").collect()]
    short_name = branch_tbl.split(".")[-1]
    assert short_name not in main_tables, "Branch isolation violated!"

    # Merge branch into main and create release tag
    nessie_merge_branch(branch, into_branch="main")
    spark.catalog.refreshTable(branch_tbl) if spark.catalog.tableExists(branch_tbl) else None
    assert spark.sql(f"SELECT COUNT(*) FROM {branch_tbl}").collect()[0][0] == 1
    nessie_create_tag(f"release-{uuid.uuid4().hex[:6]}", from_ref="main")

    print("=== Phase 3 Advanced Iceberg & Nessie Verification PASSED ===")
    spark.stop()


if __name__ == "__main__":
    main()
