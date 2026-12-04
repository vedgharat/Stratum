"""Advanced Apache Iceberg & Project Nessie operations: time travel, evolution, maintenance, branching."""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import requests

from ingestion.logging_utils import get_logger, new_run_id

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = get_logger(__name__)

DEFAULT_MANAGED_TABLES = [
    "nessie.bronze.taxi_trips_raw",
    "nessie.silver.taxi_trips_clean",
    "nessie.gold.fact_trips",
    "nessie.gold.agg_hourly_demand",
    "nessie.gold.agg_daily_revenue",
]
NESSIE_GC_REASON = "Use reference-aware Nessie GC to preserve files shared across branches and tags."
DEFAULT_EXPIRE_HOURS = 168
DEFAULT_RETAIN_LAST = 5
DEFAULT_ORPHAN_HOURS = 72


def _split_table_ref(full_name: str) -> tuple[str, str]:
    """Return (catalog, namespace.table) from e.g. 'nessie.silver.taxi_trips_clean'."""
    parts = full_name.split(".")
    if len(parts) == 3:
        return parts[0], f"{parts[1]}.{parts[2]}"
    if len(parts) == 2:
        return "nessie", full_name
    raise ValueError(f"Expected catalog.namespace.table or namespace.table, got {full_name!r}")


def _is_nessie_catalog(spark: SparkSession, catalog: str) -> bool:
    return catalog.lower() == "nessie" or spark.conf.get(
        f"spark.sql.catalog.{catalog}.catalog-impl", ""
    ) == "org.apache.iceberg.nessie.NessieCatalog"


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
    older_than_hours: int = DEFAULT_EXPIRE_HOURS,
    retain_last: int = DEFAULT_RETAIN_LAST,
) -> dict[str, Any]:
    """Expire snapshots for a standalone Iceberg catalog or report Nessie GC delegation."""
    catalog, tbl = _split_table_ref(table)
    if _is_nessie_catalog(spark, catalog):
        return {"status": "skipped", "reason": NESSIE_GC_REASON}
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=older_than_hours)).isoformat(sep=" ")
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


def expire_snapshot_metadata(
    spark: SparkSession, table: str, older_than_hours: int = DEFAULT_EXPIRE_HOURS,
    retain_last: int = DEFAULT_RETAIN_LAST,
) -> dict[str, Any]:
    """Commit retention on one Nessie branch while leaving shared files in object storage."""
    if older_than_hours < 0 or retain_last < 1:
        raise ValueError("Expire hours must be non-negative and retain_last must be at least 1")
    catalog, _ = _split_table_ref(table)
    if not _is_nessie_catalog(spark, catalog):
        raise ValueError("Metadata-only expiration requires a Nessie catalog")
    iceberg = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, table)
    iceberg.refresh()
    initial = {item.snapshotId() for item in iceberg.snapshots()}
    original_gc = iceberg.properties().get("gc.enabled")
    if (iceberg.properties().get("write.metadata.delete-after-commit.enabled") or "false").lower() == "true":
        raise ValueError("Disable write.metadata.delete-after-commit.enabled before expiring snapshot metadata")

    cutoff = datetime.now(timezone.utc) - timedelta(hours=older_than_hours)
    transaction = iceberg.newTransaction()
    # Iceberg 1.7 validates gc.enabled before returning an expiration builder.
    # Only the outer transaction publishes metadata, after restoring the original property.
    transaction.updateProperties().set("gc.enabled", "true").commit()
    transaction.expireSnapshots().cleanExpiredFiles(False).expireOlderThan(
        int(cutoff.timestamp() * 1000)
    ).retainLast(retain_last).commit()
    properties = transaction.updateProperties()
    if original_gc is None:
        properties.remove("gc.enabled")
    else:
        properties.set("gc.enabled", original_gc)
    properties.commit()
    transaction.commitTransaction()
    iceberg.refresh()
    retained = {item.snapshotId() for item in iceberg.snapshots()}
    return {"expired_snapshots": len(initial - retained), "retained_snapshots": len(retained)}


def remove_orphan_files(
    spark: SparkSession,
    table: str,
    older_than_hours: int = DEFAULT_ORPHAN_HOURS,
) -> list[str]:
    """Remove orphan files for a standalone Iceberg catalog."""
    catalog, tbl = _split_table_ref(table)
    if _is_nessie_catalog(spark, catalog):
        raise ValueError(NESSIE_GC_REASON)
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=older_than_hours)).isoformat(sep=" ")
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

def _nessie_trees_uri(nessie_uri: str | None) -> str:
    base = (nessie_uri or os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")).rstrip("/")
    return f"{base}/trees"


def nessie_list_references(nessie_uri: str | None = None) -> list[dict[str, Any]]:
    resp = requests.get(_nessie_trees_uri(nessie_uri), timeout=15)
    resp.raise_for_status()
    return resp.json().get("references", [])


def nessie_get_reference(reference: str, nessie_uri: str | None = None) -> dict[str, Any]:
    resp = requests.get(f"{_nessie_trees_uri(nessie_uri)}/{quote(reference, safe='')}", timeout=15)
    resp.raise_for_status()
    return resp.json()["reference"]


def _create_nessie_reference(
    name: str,
    reference_type: str,
    from_ref: str,
    nessie_uri: str | None,
    from_hash: str | None,
    *,
    exist_ok: bool = False,
) -> dict[str, Any]:
    source = nessie_get_reference(from_ref, nessie_uri)
    response = requests.post(
        _nessie_trees_uri(nessie_uri),
        params={"name": name, "type": reference_type},
        json={"type": source["type"], "name": source["name"], "hash": from_hash or source["hash"]},
        timeout=15,
    )
    if response.status_code == 409 and exist_ok:
        existing = nessie_get_reference(name, nessie_uri)
        if existing["type"] == "BRANCH" and (from_hash is None or existing["hash"] == from_hash):
            return existing
    response.raise_for_status()
    return response.json()["reference"]


def nessie_create_branch(
    branch_name: str,
    from_ref: str = "main",
    nessie_uri: str | None = None,
    *,
    from_hash: str | None = None,
    exist_ok: bool = True,
) -> dict[str, Any]:
    return _create_nessie_reference(branch_name, "BRANCH", from_ref, nessie_uri, from_hash, exist_ok=exist_ok)


def nessie_create_tag(
    tag_name: str,
    from_ref: str = "main",
    nessie_uri: str | None = None,
    *,
    from_hash: str | None = None,
) -> dict[str, Any]:
    return _create_nessie_reference(tag_name, "TAG", from_ref, nessie_uri, from_hash)


def nessie_merge_branch(
    from_branch: str,
    into_branch: str = "main",
    nessie_uri: str | None = None,
    *,
    source_hash: str | None = None,
) -> dict[str, Any]:
    """Promote a validated source commit onto the current target branch."""
    source_hash = source_hash or nessie_get_reference(from_branch, nessie_uri)["hash"]
    target_hash = nessie_get_reference(into_branch, nessie_uri)["hash"]
    merge_resp = requests.post(
        f"{_nessie_trees_uri(nessie_uri)}/{quote(into_branch, safe='')}@{target_hash}/history/merge",
        json={"fromRefName": from_branch, "fromHash": source_hash},
        timeout=15,
    )
    merge_resp.raise_for_status()
    return merge_resp.json()


def nessie_assign_branch(
    branch: str,
    source_branch: str,
    nessie_uri: str | None = None,
    *,
    expected_hash: str,
    source_hash: str,
) -> dict[str, Any]:
    """Move a branch to an exact commit if its head still matches the expected hash."""
    response = requests.put(
        f"{_nessie_trees_uri(nessie_uri)}/{quote(branch, safe='')}@{expected_hash}",
        params={"type": "BRANCH"},
        json={"type": "BRANCH", "name": source_branch, "hash": source_hash},
        timeout=15,
    )
    response.raise_for_status()
    return response.json()["reference"]


def nessie_delete_branch(branch: str, nessie_uri: str | None = None, *, expected_hash: str) -> None:
    """Delete a temporary branch only while it still points to the expected commit."""
    response = requests.delete(
        f"{_nessie_trees_uri(nessie_uri)}/{quote(branch, safe='')}@{expected_hash}",
        params={"type": "BRANCH"},
        timeout=15,
    )
    response.raise_for_status()


def run_maintenance(
    spark: SparkSession,
    tables: list[str],
    expire_hours: int = DEFAULT_EXPIRE_HOURS,
    retain_last: int = DEFAULT_RETAIN_LAST,
    orphan_hours: int = DEFAULT_ORPHAN_HOURS,
    run_orphan_cleanup: bool = False,
    expire_nessie_metadata: bool = False,
) -> list[dict[str, Any]]:
    """Run retryable Iceberg maintenance and report changes for each configured table."""
    if expire_hours < 0 or retain_last < 1 or orphan_hours < 0:
        raise ValueError("Maintenance ages must be non-negative and retain_last must be at least 1")

    results: list[dict[str, Any]] = []
    for tbl in tables:
        before = table_storage_stats(spark, tbl)
        compact_res = compact_data_files(spark, tbl)
        manifest_res = rewrite_manifests(spark, tbl)
        catalog, _ = _split_table_ref(tbl)
        uses_nessie = _is_nessie_catalog(spark, catalog)
        expire = expire_snapshot_metadata if uses_nessie and expire_nessie_metadata else expire_snapshots
        expire_res = expire(spark, tbl, older_than_hours=expire_hours, retain_last=retain_last)
        result = {
            "table": tbl,
            "before": before,
            "compact": compact_res,
            "rewrite_manifests": manifest_res,
            "expire_snapshots": expire_res,
            "orphan_files_removed": 0,
        }
        if run_orphan_cleanup:
            if uses_nessie:
                result["orphan_cleanup"] = {"status": "skipped", "reason": NESSIE_GC_REASON}
            else:
                result["orphan_files_removed"] = len(
                    remove_orphan_files(spark, tbl, older_than_hours=orphan_hours)
                )
        result["after"] = table_storage_stats(spark, tbl)
        results.append(result)
    return results


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Iceberg table maintenance.")
    parser.add_argument("--action", choices=("maintain", "compact", "rollback", "expire_metadata"), default="maintain")
    parser.add_argument("--tables", nargs="+", help="Qualified Iceberg table names.")
    parser.add_argument("--snapshot-id", type=int, help="Target snapshot for a rollback.")
    parser.add_argument(
        "--expire-hours",
        type=int,
        default=os.getenv("ICEBERG_MAINTENANCE_EXPIRE_HOURS", DEFAULT_EXPIRE_HOURS),
    )
    parser.add_argument(
        "--retain-last", type=int, default=os.getenv("ICEBERG_MAINTENANCE_RETAIN_LAST", DEFAULT_RETAIN_LAST)
    )
    parser.add_argument(
        "--orphan-hours",
        type=int,
        default=os.getenv("ICEBERG_MAINTENANCE_ORPHAN_HOURS", DEFAULT_ORPHAN_HOURS),
    )
    parser.add_argument(
        "--orphan-cleanup", action="store_true", help="Remove orphan files from standalone Iceberg catalogs."
    )
    parser.add_argument("--run-id", help="Identifier shared with the caller's logs.")
    args = parser.parse_args()
    if args.action == "rollback":
        if args.tables is None or len(args.tables) != 1:
            parser.error("rollback requires exactly one explicit table in --tables")
        if args.snapshot_id is None:
            parser.error("rollback requires --snapshot-id")
        if not 0 < args.snapshot_id < 2**63:
            parser.error("rollback requires a positive snapshot ID in the signed 64-bit range")
    elif args.snapshot_id is not None:
        parser.error("--snapshot-id requires --action rollback")
    if args.action == "expire_metadata" and (args.tables is None or len(args.tables) != 1):
        parser.error("expire_metadata requires exactly one explicit table in --tables")
    return args


def main() -> None:
    args = _parse_args()
    configured_tables = os.getenv("ICEBERG_MAINTENANCE_TABLES", "")
    default_tables = [table.strip() for table in configured_tables.split(",") if table.strip()]
    tables = args.tables or default_tables or DEFAULT_MANAGED_TABLES

    from processing.spark_session import build_spark_session

    spark = build_spark_session("stratum-iceberg-maintenance")
    run_id = args.run_id or new_run_id("maintenance")
    try:
        if args.action == "rollback":
            (table,) = tables
            report = [{"table": table, "rollback": rollback_to_snapshot(spark, table, args.snapshot_id)}]
        elif args.action == "compact":
            report = [{"table": table, "compact": compact_data_files(spark, table)} for table in tables]
        elif args.action == "expire_metadata":
            (table,) = tables
            report = [{"table": table, **expire_snapshot_metadata(spark, table, args.expire_hours, args.retain_last)}]
        else:
            report = run_maintenance(
                spark,
                tables=tables,
                expire_hours=args.expire_hours,
                retain_last=args.retain_last,
                orphan_hours=args.orphan_hours,
                run_orphan_cleanup=args.orphan_cleanup,
                expire_nessie_metadata=os.getenv("ICEBERG_MAINTENANCE_EXPIRE_METADATA", "false").lower() == "true",
            )
        for item in report:
            logger.info(
                "Iceberg maintenance completed",
                extra={"run_id": run_id, "extra_fields": {"action": args.action, **item}},
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
