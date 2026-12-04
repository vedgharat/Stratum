"""Regression coverage for Nessie reference operations and maintenance guards."""

import sys
from collections.abc import Callable
from types import ModuleType
from typing import Any
from unittest.mock import Mock

import pytest

from processing.maintenance import iceberg_ops


NESSIE_URI = "http://nessie.test/api/v2"


@pytest.mark.parametrize(
    ("create_reference", "reference_type"),
    [(iceberg_ops.nessie_create_branch, "BRANCH"), (iceberg_ops.nessie_create_tag, "TAG")],
)
def test_create_reference_sends_its_source_in_request_body(
    monkeypatch: pytest.MonkeyPatch, create_reference: Callable[..., dict[str, Any]], reference_type: str
) -> None:
    source = {"type": "BRANCH", "name": "main", "hash": "original"}
    created = {"type": reference_type, "name": "publication", "hash": "original"}
    get = Mock(return_value=Mock(**{"json.return_value": {"reference": source}}))
    post = Mock(return_value=Mock(**{"status_code": 200, "json.return_value": {"reference": created}}))
    monkeypatch.setattr(iceberg_ops.requests, "get", get)
    monkeypatch.setattr(iceberg_ops.requests, "post", post)

    assert create_reference("publication", nessie_uri=NESSIE_URI) == created

    get.assert_called_once_with(f"{NESSIE_URI}/trees/main", timeout=15)
    post.assert_called_once_with(
        f"{NESSIE_URI}/trees",
        params={"type": reference_type, "name": "publication"},
        json=source,
        timeout=15,
    )


def test_merge_uses_validated_commit_without_resolving_source_again(monkeypatch: pytest.MonkeyPatch) -> None:
    target = {"type": "BRANCH", "name": "main", "hash": "target-head"}
    merge = {"wasApplied": True, "wasSuccessful": True, "resultantTargetHash": "merge-head"}
    get = Mock(return_value=Mock(**{"json.return_value": {"reference": target}}))
    post = Mock(return_value=Mock(**{"json.return_value": merge}))
    monkeypatch.setattr(iceberg_ops.requests, "get", get)
    monkeypatch.setattr(iceberg_ops.requests, "post", post)

    assert iceberg_ops.nessie_merge_branch("stage", nessie_uri=NESSIE_URI, source_hash="validated") == merge

    get.assert_called_once_with(f"{NESSIE_URI}/trees/main", timeout=15)
    post.assert_called_once_with(
        f"{NESSIE_URI}/trees/main@target-head/history/merge",
        json={"fromRefName": "stage", "fromHash": "validated"},
        timeout=15,
    )


def test_create_branch_can_require_an_unclaimed_name(monkeypatch: pytest.MonkeyPatch) -> None:
    source = {"type": "BRANCH", "name": "main", "hash": "original"}
    get = Mock(return_value=Mock(**{"json.return_value": {"reference": source}}))
    response = Mock(status_code=409)
    response.raise_for_status.side_effect = iceberg_ops.requests.HTTPError("branch exists")
    monkeypatch.setattr(iceberg_ops.requests, "get", get)
    monkeypatch.setattr(iceberg_ops.requests, "post", Mock(return_value=response))

    with pytest.raises(iceberg_ops.requests.HTTPError, match="branch exists"):
        iceberg_ops.nessie_create_branch("publication", nessie_uri=NESSIE_URI, exist_ok=False)

    get.assert_called_once_with(f"{NESSIE_URI}/trees/main", timeout=15)


def test_assign_branch_sends_exact_target_and_source_hashes(monkeypatch: pytest.MonkeyPatch) -> None:
    target = {"type": "BRANCH", "name": "reporting/release", "hash": "validated"}
    put = Mock(return_value=Mock(**{"json.return_value": {"reference": target}}))
    monkeypatch.setattr(iceberg_ops.requests, "put", put)

    assert iceberg_ops.nessie_assign_branch(
        "reporting/release", "stage", NESSIE_URI, expected_hash="base", source_hash="validated"
    ) == target

    put.assert_called_once_with(
        f"{NESSIE_URI}/trees/reporting%2Frelease@base",
        params={"type": "BRANCH"},
        json={"type": "BRANCH", "name": "stage", "hash": "validated"},
        timeout=15,
    )
    put.return_value.raise_for_status.assert_called_once_with()


def test_delete_branch_uses_its_expected_hash(monkeypatch: pytest.MonkeyPatch) -> None:
    delete = Mock()
    monkeypatch.setattr(iceberg_ops.requests, "delete", delete)

    iceberg_ops.nessie_delete_branch("stage", NESSIE_URI, expected_hash="candidate")

    delete.assert_called_once_with(
        f"{NESSIE_URI}/trees/stage@candidate", params={"type": "BRANCH"}, timeout=15,
    )
    delete.return_value.raise_for_status.assert_called_once_with()


def test_nessie_snapshot_expiration_is_skipped() -> None:
    spark = Mock()

    result = iceberg_ops.expire_snapshots(spark, "silver.trips")

    assert result["status"] == "skipped"
    assert "Nessie GC" in result["reason"]
    spark.sql.assert_not_called()


def test_nessie_orphan_cleanup_is_blocked_through_catalog_alias() -> None:
    spark = Mock()
    spark.conf.get.return_value = "org.apache.iceberg.nessie.NessieCatalog"

    with pytest.raises(ValueError, match="Nessie GC"):
        iceberg_ops.remove_orphan_files(spark, "staging.silver.trips")

    spark.conf.get.assert_called_once_with("spark.sql.catalog.staging.catalog-impl", "")
    spark.sql.assert_not_called()


def test_scheduled_maintenance_reports_skipped_nessie_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = Mock()
    spark.conf.get.return_value = "org.apache.iceberg.nessie.NessieCatalog"
    table = "staging.silver.trips"
    compact = Mock(return_value={"rewritten_data_files_count": 2})
    manifests = Mock(return_value={"rewritten_manifests_count": 2})
    stats = Mock(side_effect=[{"file_count": 2}, {"file_count": 1}])
    monkeypatch.setattr(iceberg_ops, "compact_data_files", compact)
    monkeypatch.setattr(iceberg_ops, "rewrite_manifests", manifests)
    monkeypatch.setattr(iceberg_ops, "table_storage_stats", stats)

    results = iceberg_ops.run_maintenance(spark, [table], run_orphan_cleanup=True)

    compact.assert_called_once_with(spark, table)
    manifests.assert_called_once_with(spark, table)
    assert results[0]["expire_snapshots"]["status"] == "skipped"
    assert results[0]["orphan_cleanup"]["status"] == "skipped"
    assert results[0]["orphan_files_removed"] == 0
    assert results[0]["after"]["file_count"] == 1
    spark.sql.assert_not_called()


@pytest.mark.parametrize(
    ("arguments", "operation", "operation_arguments"),
    [
        (["--action", "compact"], "compact_data_files", ()),
        (["--action", "rollback", "--snapshot-id", "101"], "rollback_to_snapshot", (101,)),
    ],
)
def test_cli_dispatches_requested_iceberg_action(
    monkeypatch: pytest.MonkeyPatch, arguments: list[str], operation: str, operation_arguments: tuple[int, ...]
) -> None:
    spark = Mock()
    spark_session = ModuleType("processing.spark_session")
    spark_session.build_spark_session = Mock(return_value=spark)
    monkeypatch.setitem(sys.modules, "processing.spark_session", spark_session)
    table = "nessie.silver.trips"
    monkeypatch.setattr(sys, "argv", ["iceberg_ops.py", "--tables", table, *arguments])
    selected = Mock(return_value={})
    scheduled = Mock()
    monkeypatch.setattr(iceberg_ops, operation, selected)
    monkeypatch.setattr(iceberg_ops, "run_maintenance", scheduled)

    iceberg_ops.main()

    selected.assert_called_once_with(spark, table, *operation_arguments)
    scheduled.assert_not_called()
    spark.stop.assert_called_once()


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--snapshot-id", "101"], "requires exactly one explicit table"),
        (["--tables", "nessie.silver.trips"], "requires --snapshot-id"),
        (["--tables", "nessie.silver.trips", "--snapshot-id", "-1"], "requires a positive snapshot ID"),
    ],
)
def test_cli_rejects_incomplete_rollback_parameters(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], arguments: list[str], message: str
) -> None:
    monkeypatch.setattr(sys, "argv", ["iceberg_ops.py", "--action", "rollback", *arguments])

    with pytest.raises(SystemExit) as error:
        iceberg_ops.main()

    assert error.value.code == 2
    assert message in capsys.readouterr().err
