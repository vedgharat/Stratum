"""Checkpoint and ingestion audit persistence (PostgreSQL + local JSON fallback)."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from fcntl import LOCK_EX, flock
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ingestion.connectors.base import IngestionMetrics


class StateStore:
    """Stores ingestion checkpoints and execution audit logs."""

    def __init__(self, pg_dsn: str | None = None, local_state_dir: str | Path | None = None) -> None:
        self.pg_dsn = pg_dsn
        self.local_state_dir = Path(local_state_dir) if local_state_dir else None
        if self.local_state_dir:
            self.local_state_dir.mkdir(parents=True, exist_ok=True)
        if self.pg_dsn:
            self._ensure_pg_tables()

    def _connect(self) -> Any:
        import psycopg2

        return psycopg2.connect(self.pg_dsn)

    def _ensure_pg_tables(self) -> None:
        with closing(self._connect()) as conn, conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
                    connector_name TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    checkpoint_value TEXT,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (connector_name, dataset_name)
                );
                CREATE TABLE IF NOT EXISTS ingestion_audit_log (
                    run_id TEXT PRIMARY KEY,
                    connector_name TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    source_type TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    status TEXT NOT NULL,
                    records_read BIGINT NOT NULL DEFAULT 0,
                    records_valid BIGINT NOT NULL DEFAULT 0,
                    records_quarantined BIGINT NOT NULL DEFAULT 0,
                    records_written BIGINT NOT NULL DEFAULT 0,
                    batches_processed INT NOT NULL DEFAULT 0,
                    duration_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
                    checkpoint_before TEXT,
                    checkpoint_after TEXT,
                    error_message TEXT,
                    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )

    def get_checkpoint(self, connector_name: str, dataset_name: str) -> str | None:
        if self.pg_dsn:
            with closing(self._connect()) as conn, conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT checkpoint_value FROM ingestion_checkpoints WHERE connector_name = %s AND dataset_name = %s",
                    (connector_name, dataset_name),
                )
                row = cur.fetchone()
                return row[0] if row else None
        if self.local_state_dir:
            cp_file = self.local_state_dir / f"{connector_name}__{dataset_name}.checkpoint.json"
            if cp_file.exists():
                return json.loads(cp_file.read_text(encoding="utf-8")).get("checkpoint_value")
        return None

    def save_checkpoint(self, connector_name: str, dataset_name: str, value: str) -> None:
        if self.pg_dsn:
            with closing(self._connect()) as conn, conn, conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ingestion_checkpoints (connector_name, dataset_name, checkpoint_value, updated_at)
                    VALUES (%s, %s, %s, NOW())
                    ON CONFLICT (connector_name, dataset_name)
                    DO UPDATE SET checkpoint_value = EXCLUDED.checkpoint_value, updated_at = NOW()
                    """,
                    (connector_name, dataset_name, value),
                )
            return
        if self.local_state_dir:
            cp_file = self.local_state_dir / f"{connector_name}__{dataset_name}.checkpoint.json"
            entry = {
                "connector_name": connector_name,
                "dataset_name": dataset_name,
                "checkpoint_value": value,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            with TemporaryDirectory(dir=self.local_state_dir, prefix=".checkpoint-") as staging:
                pending = Path(staging) / "checkpoint.json"
                with pending.open("w", encoding="utf-8") as output:
                    json.dump(entry, output, indent=2)
                    output.flush()
                    os.fsync(output.fileno())
                pending.replace(cp_file)

    @contextmanager
    def _checkpoint_lock(self, connector_name: str, dataset_name: str) -> Iterator[None]:
        if self.pg_dsn:
            with closing(self._connect()) as conn, conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_lock(hashtext(%s), hashtext(%s))", (connector_name, dataset_name))
                yield
        elif self.local_state_dir:
            lock_path = self.local_state_dir / f"{connector_name}__{dataset_name}.checkpoint.lock"
            with lock_path.open("a") as lock:
                flock(lock.fileno(), LOCK_EX)
                yield
        else:
            yield

    def advance_checkpoint(
        self,
        connector_name: str,
        dataset_name: str,
        candidate: str,
        latest: Callable[[str | None, str | None], str | None],
    ) -> str | None:
        """Compare and update the cursor under a source-specific lock."""
        with self._checkpoint_lock(connector_name, dataset_name):
            current = self.get_checkpoint(connector_name, dataset_name)
            next_value = latest(current, candidate)
            if next_value is not None and next_value != current:
                self.save_checkpoint(connector_name, dataset_name, next_value)
            return next_value

    def record_audit(self, metrics: IngestionMetrics, connector_name: str, mode: str) -> None:
        if self.pg_dsn:
            with closing(self._connect()) as conn, conn, conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ingestion_audit_log (
                        run_id, connector_name, dataset_name, source_type, mode, status,
                        records_read, records_valid, records_quarantined, records_written,
                        batches_processed, duration_seconds, checkpoint_before, checkpoint_after,
                        error_message, finished_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (run_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        records_read = EXCLUDED.records_read,
                        records_valid = EXCLUDED.records_valid,
                        records_quarantined = EXCLUDED.records_quarantined,
                        records_written = EXCLUDED.records_written,
                        batches_processed = EXCLUDED.batches_processed,
                        duration_seconds = EXCLUDED.duration_seconds,
                        checkpoint_after = EXCLUDED.checkpoint_after,
                        error_message = EXCLUDED.error_message,
                        finished_at = NOW()
                    """,
                    (
                        metrics.run_id,
                        connector_name,
                        metrics.dataset_name,
                        metrics.source_type,
                        mode,
                        metrics.status,
                        metrics.records_read,
                        metrics.records_valid,
                        metrics.records_quarantined,
                        metrics.records_written,
                        metrics.batches_processed,
                        metrics.duration_seconds,
                        metrics.checkpoint_before,
                        metrics.checkpoint_after,
                        metrics.error_message,
                    ),
                )
            return
        if self.local_state_dir:
            audit_file = self.local_state_dir / "audit_history.jsonl"
            entry = asdict(metrics)
            entry["connector_name"] = connector_name
            entry["mode"] = mode
            entry["recorded_at"] = datetime.now(timezone.utc).isoformat()
            with audit_file.open("a", encoding="utf-8") as f:
                flock(f.fileno(), LOCK_EX)
                f.write(json.dumps(entry, default=str) + "\n")
