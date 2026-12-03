"""Run the Great Expectations contract against a bounded live Silver sample."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

import pandas as pd

from ingestion.config import get_settings
from ingestion.logging_utils import new_run_id
from processing.trino import TrinoClient
from quality.validator import QualityGateBlockedError, QualityStore, QualitySuiteReport, RuleExecutionResult
from quality.validator import evaluate_gx_dataframe

DATASET = "nessie.silver.taxi_trips_clean"
COLUMNS = ["event_id", "pickup_ts", "total_amount"]


def check(run_id: str) -> None:
    columns = ", ".join(COLUMNS)
    rows = TrinoClient("data_engineer").run(f"SELECT {columns} FROM {DATASET} LIMIT 250")
    frame = pd.DataFrame.from_records(rows, columns=COLUMNS)
    evaluation = evaluate_gx_dataframe(frame, COLUMNS, COLUMNS)
    statistics = evaluation["statistics"]
    passed = bool(rows) and evaluation["success"]
    result = RuleExecutionResult(
        rule_id="gx_silver_sample_contract", rule_name="Great Expectations Silver contract",
        dataset=DATASET, rule_type="schema", severity="block", passed=passed,
        observed_value=f"{statistics['passed']} expectations passed across {len(rows)} sampled rows",
        expected_value="All expectations pass and the sample is nonempty",
        failed_records_count=0,
        details={"sample_rows": len(rows), **statistics},
    )
    QualityStore(get_settings().postgres.dsn).save_report(QualitySuiteReport(
        run_id=f"{run_id}-gx", dataset=DATASET, executed_at=datetime.now(timezone.utc).isoformat(),
        total_rules=1, passed_rules=int(passed), failed_rules=int(not passed), blocked=not passed,
        score_pct=100.0 if passed else 0.0, results=[result],
    ))
    if not passed:
        raise QualityGateBlockedError("Great Expectations blocked Gold publication.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    check(args.run_id or new_run_id("gx"))


if __name__ == "__main__":
    main()
