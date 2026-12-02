"""Advanced Apache Iceberg & Project Nessie operations: time travel, evolution, maintenance, branching."""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from pyspark.sql import DataFrame, SparkSession

from ingestion.logging_utils import get_logger
from processing.spark_session import build_spark_session

logger = get_logger(__name__)

DEFAULT_MANAGED_TABLES = [
    "nessie.bronze.taxi_trips_raw",
    "nessie.silver.taxi_trips_clean",
    "nessie.gold.fact_trips",
    "nessie.gold.agg_hourly_demand",
    "nessie.gold.agg_daily_revenue",
]


def _split_table_ref(full_name: str) -> tuple[str, str]:
    """Return (catalog, namespace.table) from e.g. 'nessie.silver.taxi_trips_clean'."""
    parts = full_name.split(".")
    if len(parts) == 3:
        return parts[0], f"{parts[1]}.{parts[2]}"
    if len(parts) == 2:
        return "nessie", full_name
    raise ValueError(f"Expected catalog.namespace.table or namespace.table, got {full_name!r}")


def list_snapshots(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    rows = spark.sql(
        f"SELECT committed_at, snapshot_id, parent_id, operation, summary FROM {table}.snapshots ORDER BY committed_at DESC"
    ).collect()
    return [r.asDict(recursive=True) for r in rows]


def read_time_travel(
    spark: SparkSession,
    table: str,
    snapshot_id: int | None = None,
    as_of_timestamp: str | None = None,
) -> DataFrame:
    if snapshot_id is not None:
        return spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(snapshot_id)}")
    if as_of_timestamp is not None:
        return spark.sql(f"SELECT * FROM {table} TIMESTAMP AS OF '{as_of_timestamp}'")
    raise ValueError("Provide either snapshot_id or as_of_timestamp")


def rollback_to_snapshot(spark: SparkSession, table: str, snapshot_id: int) -> dict[str, Any]:
    catalog, tbl = _split_table_ref(table)
    res = spark.sql(
        f"CALL {catalog}.system.rollback_to_snapshot(table => '{tbl}', snapshot_id => {int(snapshot_id)})"
    ).collect()
    return res[0].asDict() if res else {"status": "ok", "snapshot_id": snapshot_id}


def evolve_schema_add_column(
    spark: SparkSession,
    table: str,
    column_name: str,
    data_type: str,
    comment: str | None = None,
) -> None:
    comment_clause = f" COMMENT '{comment}'" if comment else ""
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({column_name} {data_type}{comment_clause})")


def evolve_partition_add_field(spark: SparkSession, table: str, partition_expr: str) -> None:
    """Iceberg partition evolution without rewriting existing data files."""
    spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD {partition_expr}")


def compact_data_files(
    spark: SparkSession,
    table: str,
    target_file_size_bytes: int = 134_217_728,
) -> dict[str, Any]:
    catalog, tbl = _split_table_ref(table)
    res = spark.sql(
        f"""
        CALL {catalog}.system.rewrite_data_files(
            table => '{tbl}',
            strategy => 'binpack',
            options => map('target-file-size-bytes', '{int(target_file_size_bytes)}', 'min-input-files', '2')
        )
        """
    ).collect()
    return res[0].asDict() if res else {}


def rewrite_manifests(spark: SparkSession, table: str) -> dict[str, Any]:
    catalog, tbl = _split_table_ref(table)
    res = spark.sql(f"CALL {catalog}.system.rewrite_manifests(table => '{tbl}')").collect()
    return res[0].asDict() if res else {}


def expire_snapshots(
    spark: SparkSession,
    table: str,
    older_than_hours: int = 168,
    retain_last: int = 5,
) -> dict[str, Any]:
    catalog, tbl = _split_table_ref(table)
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=older_than_hours)).strftime("%Y-%m-%d %H:%M:%S")
    res = spark.sql(
        f"""
        CALL {catalog}.system.expire_snapshots(
            table => '{tbl}',
            older_than => TIMESTAMP '{cutoff}',
            retain_last => {int(retain_last)}
        )
        """
    ).collect()
    return res[0].asDict() if res else {}


def remove_orphan_files(
    spark: SparkSession,
    table: str,
    older_than_hours: int = 72,
) -> list[str]:
    catalog, tbl = _split_table_ref(table)
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=older_than_hours)).strftime("%Y-%m-%d %H:%M:%S")
    rows = spark.sql(
        f"""
        CALL {catalog}.system.remove_orphan_files(
            table => '{tbl}',
            older_than => TIMESTAMP '{cutoff}'
        )
        """
    ).collect()
    return [r[0] for r in rows]


def table_storage_stats(spark: SparkSession, table: str) -> dict[str, Any]:
    files_df = spark.sql(
        f"SELECT COUNT(*) AS file_count, COALESCE(SUM(file_size_in_bytes), 0) AS total_bytes, COALESCE(SUM(record_count), 0) AS total_records FROM {table}.files"
    ).collect()[0]
    snaps = spark.sql(f"SELECT COUNT(*) AS snapshot_count FROM {table}.snapshots").collect()[0]
    manifests = spark.sql(f"SELECT COUNT(*) AS manifest_count FROM {table}.manifests").collect()[0]
    return {
        "table": table,
        "file_count": int(files_df["file_count"]),
        "total_bytes": int(files_df["total_bytes"]),
        "total_records": int(files_df["total_records"]),
        "snapshot_count": int(snaps["snapshot_count"]),
        "manifest_count": int(manifests["manifest_count"]),
    }


# --- Nessie Catalog-Level Branching & Promotion (REST v2 + Spark SQL) ---

def nessie_list_references(nessie_uri: str | None = None) -> list[dict[str, Any]]:
    base = (nessie_uri or os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")).rstrip("/")
    resp = requests.get(f"{base}/trees", timeout=15)
    resp.raise_for_status()
    return resp.json().get("references", [])


def nessie_create_branch(branch_name: str, from_ref: str = "main", nessie_uri: str | None = None) -> dict[str, Any]:
    base = (nessie_uri or os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")).rstrip("/")
    ref_resp = requests.get(f"{base}/trees/{from_ref}", timeout=15)
    ref_resp.raise_for_status()
    from_hash = ref_resp.json()["reference"]["hash"]
    create_resp = requests.post(
        f"{base}/trees",
        params={"name": branch_name, "type": "BRANCH"},
        json={"type": "BRANCH", "name": branch_name, "hash": from_hash},
        timeout=15,
    )
    if create_resp.status_code == 409:
        # Already exists; fetch current ref
        return requests.get(f"{base}/trees/{branch_name}", timeout=15).json()["reference"]
    create_resp.raise_for_status()
    return create_resp.json().get("reference", {})


def nessie_create_tag(tag_name: str, from_ref: str = "main", nessie_uri: str | None = None) -> dict[str, Any]:
    base = (nessie_uri or os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")).rstrip("/")
    ref_resp = requests.get(f"{base}/trees/{from_ref}", timeout=15)
    ref_resp.raise_for_status()
    from_hash = ref_resp.json()["reference"]["hash"]
    create_resp = requests.post(
        f"{base}/trees",
        params={"name": tag_name, "type": "TAG"},
        json={"type": "TAG", "name": tag_name, "hash": from_hash},
        timeout=15,
    )
    create_resp.raise_for_status()
    return create_resp.json().get("reference", {})


def nessie_merge_branch(
    from_branch: str,
    into_branch: str = "main",
    nessie_uri: str | None = None,
) -> dict[str, Any]:
    base = (nessie_uri or os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")).rstrip("/")
    src = requests.get(f"{base}/trees/{from_branch}", timeout=15).json()["reference"]
    dst = requests.get(f"{base}/trees/{into_branch}", timeout=15).json()["reference"]
    merge_resp = requests.post(
        f"{base}/trees/{into_branch}@{dst['hash']}/history/merge",
        json={"fromRefName": from_branch, "fromHash": src["hash"]},
        timeout=15,
    )
    merge_resp.raise_for_status()
    return merge_resp.json()


def run_maintenance(
    spark: SparkSession,
    tables: list[str],
    expire_hours: int = 168,
    retain_last: int = 5,
    orphan_hours: int = 72,
    run_orphan_cleanup: bool = False,
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for tbl in tables:
        before = table_storage_stats(spark, tbl)
        compact_res = compact_data_files(spark, tbl)
        manifest_res = rewrite_manifests(spark, tbl)
        expire_res = expire_snapshots(spark, tbl, older_than_hours=expire_hours, retain_last=retain_last)
        orphans = remove_orphan_files(spark, tbl, older_than_hours=orphan_hours) if run_orphan_cleanup else []
        after = table_storage_stats(spark, tbl)
        results.append(
            {
                "table": tbl,
                "before": before,
                "compact": compact_res,
                "rewrite_manifests": manifest_res,
                "expire_snapshots": expire_res,
                "orphan_files_removed": len(orphans),
                "after": after,
            }
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Iceberg table maintenance.")
    parser.add_argument("--tables", nargs="*", default=DEFAULT_MANAGED_TABLES)
    parser.add_argument("--expire-hours", type=int, default=168)
    parser.add_argument("--retain-last", type=int, default=5)
    parser.add_argument("--orphan-cleanup", action="store_true")
    args = parser.parse_args()

    spark = build_spark_session("stratum-iceberg-maintenance")
    report = run_maintenance(
        spark,
        tables=args.tables,
        expire_hours=args.expire_hours,
        retain_last=args.retain_last,
        run_orphan_cleanup=args.orphan_cleanup,
    )
    for item in report:
        logger.info(f"Maintenance report for {item['table']}: {item}")
    spark.stop()


if __name__ == "__main__":
    main()
