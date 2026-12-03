"""Expose measured ingestion and data-quality history to Prometheus."""

import psycopg2
from prometheus_client.core import GaugeMetricFamily

from backend.database import transaction
from ingestion.logging_utils import get_logger

logger = get_logger(__name__)


def collect_metrics(registry) -> None:
    """Register the live collector on the application's Prometheus registry."""
    registry.register(PlatformHistory())


class PlatformHistory:
    def describe(self):
        return []

    def collect(self):
        try:
            with transaction() as cursor:
                cursor.execute(
                    "SELECT to_regclass('ingestion_audit_log') AS ingestion, to_regclass('quality_runs') AS quality"
                )
                tables = cursor.fetchone()
                if tables["ingestion"]:
                    yield from self._ingestion(cursor)
                if tables["quality"]:
                    yield from self._quality(cursor)
        except psycopg2.Error:
            logger.warning("Platform history is unavailable for this scrape")

    def _ingestion(self, cursor):
        duration = GaugeMetricFamily("stratum_last_ingestion_seconds", "Most recent completed ingestion duration",
                                     labels=["connector"])
        rate = GaugeMetricFamily("stratum_last_ingestion_records_per_second", "Observed row rate for the last run",
                                 labels=["connector"])
        counts = GaugeMetricFamily("stratum_ingestion_runs_24h", "Ingestion runs in the last 24 hours",
                                   labels=["connector", "status"])
        cursor.execute(
            """
            SELECT DISTINCT ON (connector_name) connector_name, duration_seconds, records_read
            FROM ingestion_audit_log WHERE status IN ('success', 'partial')
            ORDER BY connector_name, finished_at DESC
            """
        )
        for row in cursor:
            labels = [row["connector_name"]]
            duration.add_metric(labels, row["duration_seconds"])
            if row["duration_seconds"] > 0:
                rate.add_metric(labels, row["records_read"] / row["duration_seconds"])
        cursor.execute(
            """
            SELECT connector_name, status, count(*) AS runs FROM ingestion_audit_log
            WHERE started_at > now() - interval '24 hours' GROUP BY connector_name, status
            """
        )
        for row in cursor:
            counts.add_metric([row["connector_name"], row["status"]], row["runs"])
        yield duration
        yield rate
        yield counts

    def _quality(self, cursor):
        score = GaugeMetricFamily("stratum_last_quality_score_percent", "Latest quality score", labels=["dataset"])
        blocked = GaugeMetricFamily("stratum_last_quality_run_blocked", "Latest blocking quality outcome", labels=["dataset"])
        failed = GaugeMetricFamily("stratum_last_quality_failed_rules", "Failed rules at latest validation", labels=["dataset"])
        cursor.execute(
            """
            SELECT DISTINCT ON (dataset) dataset, score_pct, blocked, failed_rules
            FROM quality_runs ORDER BY dataset, executed_at DESC
            """
        )
        for row in cursor:
            labels = [row["dataset"]]
            score.add_metric(labels, row["score_pct"])
            blocked.add_metric(labels, int(row["blocked"]))
            failed.add_metric(labels, row["failed_rules"])
        yield score
        yield blocked
        yield failed
