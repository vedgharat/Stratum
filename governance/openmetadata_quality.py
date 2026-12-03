"""Publish Stratum's recorded rule results as native OpenMetadata test history."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from itertools import groupby
from typing import Any
from urllib.parse import quote

from requests import Response

TEST_DEFINITION = "stratumExternalQualityRule"
TEST_SUITES = "dataQuality/testSuites"
TEST_CASES = "dataQuality/testCases"


def _case_name(rule_id: str) -> str:
    label = re.sub(r"[^A-Za-z0-9_]", "_", rule_id)[:50]
    suffix = hashlib.sha256(rule_id.encode()).hexdigest()[:12]
    return f"stratum_{label}_{suffix}"


def _identity(timestamp: int, result_values: list[dict[str, str]]) -> tuple[int, str]:
    run_id = next((value["value"] for value in result_values if value["name"] == "stratumRunId"), "")
    return timestamp, run_id


def sync_quality_history(
    request: Callable[..., Response],
    tables: dict[str, str],
    rows: list[dict[str, Any]],
) -> dict[str, int]:
    counts = {"quality_cases_synced": 0, "quality_results_created": 0}
    synced_rows = (row for row in rows if row["dataset"] in tables)
    suites: dict[str, str] = {}
    for (dataset, rule_id), items in groupby(synced_rows, key=lambda row: (row["dataset"], row["rule_id"])):
        history = list(items)
        table = tables[dataset]
        latest = history[-1]
        if not suites:
            request("PUT", "dataQuality/testDefinitions", json={
                "name": TEST_DEFINITION,
                "displayName": "Stratum quality rule",
                "description": "A validation rule executed and recorded by Stratum.",
                "entityType": "TABLE",
                "testPlatforms": ["Other"],
            })
        if dataset not in suites:
            suite = request("PUT", f"{TEST_SUITES}/basic", json={
                "name": table,
                "basicEntityReference": table,
            }).json()
            suites[dataset] = suite["fullyQualifiedName"]

        test_case = request("PUT", TEST_CASES, json={
            "name": _case_name(rule_id),
            "displayName": latest["rule_name"],
            "description": f"Stratum {latest['rule_type']} rule with {latest['severity']} severity.",
            "entityLink": f"<#E::table::{table}>",
            "testDefinition": TEST_DEFINITION,
            "testSuite": suites[dataset],
        }).json()
        counts["quality_cases_synced"] += 1

        result_path = f"{TEST_CASES}/{quote(test_case['fullyQualifiedName'], safe='')}/testCaseResult"
        timestamps = [int(row["executed_at"].timestamp() * 1000) for row in history]
        existing = request("GET", result_path, params={
            "startTs": timestamps[0] - 1,
            "endTs": timestamps[-1] + 1,
        }).json()["data"]
        known = {_identity(item["timestamp"], item.get("testResultValue") or []) for item in existing}
        for row, timestamp in zip(history, timestamps, strict=True):
            identity = (timestamp, row["run_id"])
            if identity in known:
                continue
            request("PUT", result_path, json={
                "timestamp": timestamp,
                "testCaseStatus": "Success" if row["passed"] else "Failed",
                "result": f"Stratum {row['severity']} rule. Expected {row['expected_value'] or 'unspecified'}.",
                "testResultValue": [
                    {"name": "stratumRunId", "value": row["run_id"]},
                    {"name": "observedValue", "value": row["observed_value"] or ""},
                    {"name": "failedRecords", "value": str(row["failed_records_count"])},
                ],
            })
            known.add(identity)
            counts["quality_results_created"] += 1
    return counts
