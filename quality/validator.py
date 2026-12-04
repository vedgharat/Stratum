"""Data Quality execution engine supporting Trino SQL checks, Great Expectations, quality gates, and PG history."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Literal, Optional

from ingestion.logging_utils import get_logger
from quality.rules_config import GateSeverity, QualityRule, RuleType, default_lakehouse_rules

logger = get_logger(__name__)


class QualityGateBlockedError(RuntimeError):
    """Raised when one or more BLOCK-severity quality rules fail."""


@dataclass
class RuleExecutionResult:
    rule_id: str
    rule_name: str
    dataset: str
    rule_type: str
    severity: str
    passed: bool
    observed_value: str
    expected_value: str
    failed_records_count: int = 0
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class QualitySuiteReport:
    run_id: str
    dataset: str
    executed_at: str
    total_rules: int
    passed_rules: int
    failed_rules: int
    blocked: bool
    score_pct: float
    results: List[RuleExecutionResult]


SqlQueryFn = Callable[[str], List[tuple[Any, ...]]]


class QualityStore:
    """Persists quality validation runs and historical metrics in PostgreSQL."""

    def __init__(self, pg_dsn: str | None = None) -> None:
        self.pg_dsn = pg_dsn
        if self.pg_dsn:
            self._ensure_tables()

    def _connect(self) -> Any:
        import psycopg2

        return psycopg2.connect(self.pg_dsn)

    def _ensure_tables(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS quality_runs (
                    run_id TEXT PRIMARY KEY,
                    dataset TEXT NOT NULL,
                    executed_at TIMESTAMPTZ NOT NULL,
                    total_rules INT NOT NULL,
                    passed_rules INT NOT NULL,
                    failed_rules INT NOT NULL,
                    blocked BOOLEAN NOT NULL,
                    score_pct DOUBLE PRECISION NOT NULL
                );
                CREATE TABLE IF NOT EXISTS quality_rule_results (
                    id BIGSERIAL PRIMARY KEY,
                    run_id TEXT NOT NULL REFERENCES quality_runs(run_id) ON DELETE CASCADE,
                    rule_id TEXT NOT NULL,
                    rule_name TEXT NOT NULL,
                    dataset TEXT NOT NULL,
                    rule_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    passed BOOLEAN NOT NULL,
                    observed_value TEXT,
                    expected_value TEXT,
                    failed_records_count BIGINT NOT NULL DEFAULT 0,
                    details JSONB NOT NULL DEFAULT '{}'::jsonb,
                    evaluated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            conn.commit()

    def save_report(self, report: QualitySuiteReport) -> None:
        if not self.pg_dsn:
            return
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO quality_runs (
                    run_id, dataset, executed_at, total_rules, passed_rules, failed_rules, blocked, score_pct
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id) DO UPDATE SET
                    dataset = EXCLUDED.dataset,
                    executed_at = EXCLUDED.executed_at,
                    total_rules = EXCLUDED.total_rules,
                    passed_rules = EXCLUDED.passed_rules,
                    failed_rules = EXCLUDED.failed_rules,
                    blocked = EXCLUDED.blocked,
                    score_pct = EXCLUDED.score_pct
                """,
                (
                    report.run_id,
                    report.dataset,
                    report.executed_at,
                    report.total_rules,
                    report.passed_rules,
                    report.failed_rules,
                    report.blocked,
                    report.score_pct,
                ),
            )
            cur.execute("DELETE FROM quality_rule_results WHERE run_id = %s", (report.run_id,))
            for item in report.results:
                cur.execute(
                    """
                    INSERT INTO quality_rule_results (
                        run_id, rule_id, rule_name, dataset, rule_type, severity,
                        passed, observed_value, expected_value, failed_records_count, details
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    """,
                    (
                        report.run_id,
                        item.rule_id,
                        item.rule_name,
                        item.dataset,
                        item.rule_type,
                        item.severity,
                        item.passed,
                        item.observed_value,
                        item.expected_value,
                        item.failed_records_count,
                        json.dumps(item.details, default=str),
                    ),
                )
            conn.commit()

    def recent_rule_results(self, lookback_days: int) -> list[dict[str, Any]]:
        """Read the publication history in dataset, rule, and execution order."""
        if not self.pg_dsn:
            return []
        from psycopg2.extras import RealDictCursor

        with self._connect() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT r.dataset, r.rule_id, r.rule_name, r.rule_type, r.severity, r.passed,
                       r.observed_value, r.expected_value, r.failed_records_count,
                       q.run_id, q.executed_at
                FROM quality_runs q JOIN quality_rule_results r USING (run_id)
                WHERE q.executed_at >= now() - make_interval(days => %s)
                ORDER BY r.dataset, r.rule_id, q.executed_at, q.run_id
                """,
                (lookback_days,),
            )
            return cur.fetchall()


def evaluate_gx_dataframe(df: Any, required_columns: List[str], non_null_columns: List[str]) -> Dict[str, Any]:
    """Run real GX Core expectations against an in-memory DataFrame."""
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas("stratum_pandas")
    asset = source.add_dataframe_asset("batch")
    definition = asset.add_batch_definition_whole_dataframe("whole")
    batch = definition.get_batch(batch_parameters={"dataframe": df})
    expectations = [
        *(gx.expectations.ExpectColumnToExist(column=column) for column in required_columns),
        *(gx.expectations.ExpectColumnValuesToNotBeNull(column=column) for column in non_null_columns),
    ]
    outcomes = [bool(batch.validate(expectation).success) for expectation in expectations]
    return {
        "engine": "great_expectations",
        "success": all(outcomes),
        "statistics": {"evaluated": len(outcomes), "passed": sum(outcomes), "failed": outcomes.count(False)},
    }


class DataQualityValidator:
    """Evaluates QualityRule suites over Trino SQL (or any SQL executor callable)."""

    def __init__(
        self, query_fn: SqlQueryFn, store: Optional[QualityStore] = None, *,
        dialect: Literal["trino", "spark"] = "trino",
    ) -> None:
        self.query_fn = query_fn
        self.store = store
        self.dialect = dialect

    def evaluate_rule(self, rule: QualityRule) -> RuleExecutionResult:
        t = rule.rule_type
        ds = rule.dataset
        col = rule.column
        p = rule.params

        if t == RuleType.SCHEMA:
            rows = self.query_fn(f"DESCRIBE {ds}")
            present = {str(r[0]).lower() for r in rows}
            expected = [c.lower() for c in p.get("expected_columns", [])]
            missing = [c for c in expected if c not in present]
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=len(missing) == 0,
                observed_value=f"missing={missing}",
                expected_value=f"all {len(expected)} columns present",
                failed_records_count=len(missing),
            )

        if t in (RuleType.UNIQUENESS, RuleType.DUPLICATE_CHECK):
            row = self.query_fn(
                f"SELECT COUNT(*) - COUNT(DISTINCT {col}) AS dups, COUNT(*) AS total FROM {ds}"
            )[0]
            dups = int(row[0] or 0)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=dups == 0,
                observed_value=f"duplicates={dups}",
                expected_value="duplicates=0",
                failed_records_count=dups,
            )

        if t == RuleType.NULL_THRESHOLD:
            row = self.query_fn(
                f"SELECT SUM(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END) AS nulls, COUNT(*) AS total FROM {ds}"
            )[0]
            nulls = int(row[0] or 0)
            total = max(int(row[1] or 0), 1)
            pct = (nulls / total) * 100.0
            max_pct = float(p.get("max_null_pct", 0.0))
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=pct <= max_pct,
                observed_value=f"{pct:.4f}%",
                expected_value=f"<= {max_pct}%",
                failed_records_count=nulls,
            )

        if t == RuleType.RANGE:
            min_v = p.get("min_value")
            max_v = p.get("max_value")
            conds = []
            if min_v is not None:
                conds.append(f"{col} < {float(min_v)}")
            if max_v is not None:
                conds.append(f"{col} > {float(max_v)}")
            bad = int(self.query_fn(f"SELECT COUNT(*) FROM {ds} WHERE {' OR '.join(conds)}")[0][0] or 0)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=bad == 0,
                observed_value=f"out_of_range={bad}",
                expected_value=f"[{min_v}, {max_v}]",
                failed_records_count=bad,
            )

        if t == RuleType.ACCEPTED_VALUES:
            vals = ", ".join(repr(v) if isinstance(v, str) else str(v) for v in p.get("accepted_values", []))
            bad = int(
                self.query_fn(f"SELECT COUNT(*) FROM {ds} WHERE {col} IS NOT NULL AND {col} NOT IN ({vals})")[0][0]
                or 0
            )
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=bad == 0,
                observed_value=f"invalid_values={bad}",
                expected_value=f"in ({vals})",
                failed_records_count=bad,
            )

        if t == RuleType.REFERENTIAL_INTEGRITY:
            ref_ds = p["ref_dataset"]
            ref_col = p["ref_column"]
            bad = int(
                self.query_fn(
                    f"SELECT COUNT(*) FROM {ds} s LEFT JOIN {ref_ds} r ON s.{col} = r.{ref_col} WHERE r.{ref_col} IS NULL"
                )[0][0]
                or 0
            )
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=bad == 0,
                observed_value=f"orphan_fk_rows={bad}",
                expected_value="orphan_fk_rows=0",
                failed_records_count=bad,
            )

        if t == RuleType.VOLUME_ANOMALY:
            min_rows = int(p.get("min_rows", 1))
            count = int(self.query_fn(f"SELECT COUNT(*) FROM {ds}")[0][0] or 0)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=count >= min_rows,
                observed_value=f"row_count={count}",
                expected_value=f">= {min_rows}",
                failed_records_count=0 if count >= min_rows else 1,
            )

        if t == RuleType.FRESHNESS:
            max_age = int(p.get("max_age_hours", 24))
            age_sql = (
                f"TIMESTAMPDIFF(HOUR, MAX({col}), CURRENT_TIMESTAMP)" if self.dialect == "spark"
                else f"DATE_DIFF('hour', MAX({col}), CURRENT_TIMESTAMP)"
            )
            row = self.query_fn(f"SELECT {age_sql} AS age_hours FROM {ds}")[0]
            age = int(row[0]) if row[0] is not None else 999999
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=age <= max_age,
                observed_value=f"{age}h",
                expected_value=f"<= {max_age}h",
                failed_records_count=0 if age <= max_age else 1,
            )

        if t == RuleType.DISTRIBUTION_DRIFT:
            baseline = float(p.get("baseline_mean", 0.0))
            max_shift = float(p.get("max_relative_shift", 0.5))
            obs = self.query_fn(f"SELECT AVG({col}) FROM {ds}")[0][0]
            obs_mean = float(obs) if obs is not None else 0.0
            rel_shift = abs(obs_mean - baseline) / max(abs(baseline), 1e-6)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=rel_shift <= max_shift,
                observed_value=f"mean={obs_mean:.2f} (shift={rel_shift:.2%})",
                expected_value=f"baseline={baseline:.2f} +/- {max_shift:.0%}",
                failed_records_count=0 if rel_shift <= max_shift else 1,
            )

        if t == RuleType.RECONCILIATION:
            src = p["source_dataset"]
            mcol = p["metric_column"]
            max_diff_pct = float(p.get("max_diff_pct", 0.01))
            src_row = self.query_fn(f"SELECT COUNT(*), COALESCE(SUM({mcol}), 0) FROM {src}")[0]
            dst_row = self.query_fn(f"SELECT COUNT(*), COALESCE(SUM({mcol}), 0) FROM {ds}")[0]
            s_cnt, s_sum = int(src_row[0] or 0), float(src_row[1] or 0.0)
            d_cnt, d_sum = int(dst_row[0] or 0), float(dst_row[1] or 0.0)
            sum_diff = abs(s_sum - d_sum) / max(abs(s_sum), 1.0) * 100.0
            ok = (s_cnt == d_cnt) and (sum_diff <= max_diff_pct)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=ok,
                observed_value=f"src=({s_cnt}, {s_sum:.2f}) dst=({d_cnt}, {d_sum:.2f})",
                expected_value=f"exact count & sum diff <= {max_diff_pct}%",
                failed_records_count=abs(s_cnt - d_cnt),
            )

        if t == RuleType.CUSTOM_SQL:
            bad = int(self.query_fn(p["sql"])[0][0] or 0)
            return RuleExecutionResult(
                rule_id=rule.rule_id,
                rule_name=rule.name,
                dataset=ds,
                rule_type=t.value,
                severity=rule.severity.value,
                passed=bad == 0,
                observed_value=f"violations={bad}",
                expected_value="violations=0",
                failed_records_count=bad,
            )

        raise ValueError(f"Unsupported rule type: {t}")

    def run_suite(
        self,
        rules: Optional[List[QualityRule]] = None,
        dataset_filter: Optional[str] = None,
        run_id: Optional[str] = None,
        enforce_gate: bool = True,
    ) -> QualitySuiteReport:
        rid = run_id or f"dq-{uuid.uuid4().hex[:12]}"
        selected = default_lakehouse_rules() if rules is None else rules
        if dataset_filter:
            selected = [r for r in selected if r.dataset == dataset_filter]

        results: List[RuleExecutionResult] = []
        for rule in selected:
            try:
                results.append(self.evaluate_rule(rule))
            except Exception as exc:
                logger.warning(
                    "Quality rule %s could not evaluate %s: %s", rule.rule_id, rule.dataset, exc,
                    extra={"run_id": rid},
                )
                results.append(
                    RuleExecutionResult(
                        rule_id=rule.rule_id,
                        rule_name=rule.name,
                        dataset=rule.dataset,
                        rule_type=rule.rule_type.value,
                        severity=rule.severity.value,
                        passed=False,
                        observed_value=f"error: {exc}",
                        expected_value="rule execution without error",
                        failed_records_count=1,
                    )
                )

        passed = sum(1 for r in results if r.passed)
        total = len(results)
        failed = total - passed
        blocked = any((not r.passed) and r.severity == GateSeverity.BLOCK.value for r in results)
        score = round((passed / total) * 100.0, 2) if total > 0 else 100.0

        report = QualitySuiteReport(
            run_id=rid,
            dataset=dataset_filter or "all",
            executed_at=datetime.now(timezone.utc).isoformat(),
            total_rules=total,
            passed_rules=passed,
            failed_rules=failed,
            blocked=blocked,
            score_pct=score,
            results=results,
        )
        if self.store:
            self.store.save_report(report)

        if enforce_gate and blocked:
            blocking_ids = [r.rule_id for r in results if (not r.passed) and r.severity == GateSeverity.BLOCK.value]
            raise QualityGateBlockedError(f"Quality gate BLOCKED downstream publication: failed={blocking_ids}")
        return report
