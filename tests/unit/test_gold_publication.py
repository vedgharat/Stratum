"""Regression coverage for staging and atomically promoting a Gold release."""

from unittest.mock import Mock

import pytest
import requests

from processing.gold import publication
from quality.rules_config import GateSeverity, QualityRule, RuleType
from quality.validator import DataQualityValidator, QualityGateBlockedError

NESSIE_URI = "http://nessie.test/api/v2"
SQL = "SELECT COUNT(*) FROM nessie.gold.fact_trips WHERE total_amount < 0"
GOLD_RULE = QualityRule(
    rule_id="negative_revenue", name="No negative revenue", rule_type=RuleType.CUSTOM_SQL,
    dataset="nessie.gold.fact_trips", severity=GateSeverity.BLOCK, params={"sql": SQL},
)


@pytest.fixture
def release(monkeypatch):
    ops = Mock()
    ops.create.return_value = {"hash": "base"}
    ops.get.return_value = {"hash": "candidate"}
    ops.build.return_value = {"fact_trips": 4}
    ops.validate.sql.return_value.collect.return_value = [(0,)]
    ops.spark.conf.get.return_value = NESSIE_URI
    ops.spark.newSession.side_effect = [ops.stage, ops.validate]
    monkeypatch.setattr(publication, "nessie_create_branch", ops.create)
    monkeypatch.setattr(publication, "nessie_get_reference", ops.get)
    monkeypatch.setattr(publication, "build_gold", ops.build)
    monkeypatch.setattr(publication, "nessie_assign_branch", ops.promote)
    monkeypatch.setattr(publication, "nessie_delete_branch", ops.delete)
    return ops


def publish(ops, rules=None):
    return publication.publish_gold(
        ops.spark, "original-run", target_ref="analytics", expected_hash="base",
        rules=[GOLD_RULE] if rules is None else rules, store=ops.store,
    )


def test_gold_validates_the_staged_commit_then_assigns_it_as_one_group(release):
    assert publish(release) == {"fact_trips": 4}

    stage = release.create.call_args.args[0]
    assert stage.startswith("stratum-gold-")
    release.create.assert_called_once_with(stage, "analytics", NESSIE_URI, from_hash="base", exist_ok=False)
    release.stage.conf.set.assert_called_once_with("spark.sql.catalog.nessie.ref", stage)
    release.stage.conf.unset.assert_called_once_with("spark.sql.catalog.nessie.ref.hash")
    release.build.assert_called_once_with(release.stage, "original-run")
    release.validate.conf.set.assert_any_call("spark.sql.catalog.nessie.ref", stage)
    release.validate.conf.set.assert_any_call("spark.sql.catalog.nessie.ref.hash", "candidate")
    release.validate.sql.assert_called_once_with(SQL)
    report = release.store.save_report.call_args.args[0]
    assert report.run_id == "original-run-gold"
    assert report.results[0].dataset == GOLD_RULE.dataset and not report.blocked
    release.promote.assert_called_once_with(
        "analytics", stage, NESSIE_URI, expected_hash="base", source_hash="candidate",
    )
    release.delete.assert_called_once_with(stage, NESSIE_URI, expected_hash="candidate")
    calls = [call[0] for call in release.mock_calls]
    assert calls.index("build") < calls.index("validate.sql") < calls.index("promote") < calls.index("delete")
    release.spark.sql.assert_not_called()
    release.stage.stop.assert_not_called()


def test_gold_block_records_real_candidate_result_and_skips_assignment(release):
    release.validate.sql.return_value.collect.return_value = [(2,)]

    with pytest.raises(QualityGateBlockedError, match="negative_revenue"):
        publish(release)

    report = release.store.save_report.call_args.args[0]
    assert report.blocked and report.results[0].observed_value == "violations=2"
    release.promote.assert_not_called()
    release.delete.assert_called_once_with(
        release.create.call_args.args[0], NESSIE_URI, expected_hash="candidate",
    )


def test_gold_checks_candidate_even_when_the_override_has_only_silver_rules(release, monkeypatch):
    silver_rule = GOLD_RULE.model_copy(update={"dataset": "nessie.silver.taxi_trips_clean"})
    monkeypatch.setattr(publication, "default_lakehouse_rules", lambda: [silver_rule, GOLD_RULE])
    release.validate.sql.return_value.collect.return_value = [(2,)]

    with pytest.raises(QualityGateBlockedError, match="negative_revenue"):
        publish(release, rules=[silver_rule])

    release.validate.sql.assert_called_once_with(SQL)
    release.promote.assert_not_called()


def test_gold_build_failure_cleans_partial_branch_and_skips_assignment(release):
    release.build.side_effect = RuntimeError("write failed after first Gold commit")
    release.get.return_value = {"hash": "partial"}

    with pytest.raises(RuntimeError, match="write failed after first Gold commit"):
        publish(release)

    release.validate.sql.assert_not_called()
    release.promote.assert_not_called()
    release.delete.assert_called_once_with(release.create.call_args.args[0], NESSIE_URI, expected_hash="partial")


def test_gold_never_retries_an_assignment_with_a_newer_target_head(release):
    response = requests.Response()
    response.status_code = 409
    release.promote.side_effect = requests.HTTPError(response=response)

    with pytest.raises(RuntimeError, match="changed before Gold publication"):
        publish(release)

    release.promote.assert_called_once()
    assert release.promote.call_args.kwargs["expected_hash"] == "base"
    release.get.assert_called_once_with(release.create.call_args.args[0], NESSIE_URI)
    release.delete.assert_called_once()


def test_gold_cleanup_failure_preserves_publication_result(release):
    release.delete.side_effect = requests.HTTPError("staging branch changed")

    assert publish(release) == {"fact_trips": 4}
    release.promote.assert_called_once()


def test_gold_freshness_is_evaluated_in_spark_sql():
    rule = GOLD_RULE.model_copy(update={"rule_type": RuleType.FRESHNESS, "column": "pickup_ts", "params": {}})
    query = Mock(return_value=[(1,)])

    assert DataQualityValidator(query, dialect="spark").evaluate_rule(rule).passed
    query.assert_called_once_with(
        "SELECT TIMESTAMPDIFF(HOUR, MAX(pickup_ts), CURRENT_TIMESTAMP) AS age_hours FROM nessie.gold.fact_trips"
    )
