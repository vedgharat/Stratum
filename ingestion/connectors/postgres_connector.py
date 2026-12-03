"""PostgreSQL database ingestion connector using parameterized queries."""

from __future__ import annotations

import os
from contextlib import closing
from typing import Any, Iterable

from ingestion.connectors.base import BaseConnector, IngestionMode, execute_with_retry


class PostgresConnector(BaseConnector):
    source_type = "postgres"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        import psycopg2
        import psycopg2.extras

        options = self.config.options
        dsn = options.get("dsn") or os.getenv("SOURCE_POSTGRES_DSN")
        connect_kwargs = {
            "host": options.get("host", os.getenv("POSTGRES_HOST", "postgres")),
            "port": options.get("port", os.getenv("POSTGRES_PORT", "5432")),
            "user": options.get("user", os.getenv("POSTGRES_USER", "stratum")),
            "password": options.get("password", os.getenv("POSTGRES_PASSWORD", "")),
            "dbname": options.get("database", os.getenv("POSTGRES_DB", "stratum_platform")),
        }

        table = self.config.options["table"]
        # Validate simple identifier to prevent SQL injection on table/column names
        if not all(c.isalnum() or c in ("_", ".") for c in table):
            raise ValueError(f"Unsafe table identifier: {table!r}")

        wm_col = self.config.watermark_column
        if wm_col and not all(c.isalnum() or c == "_" for c in wm_col):
            raise ValueError(f"Unsafe watermark column identifier: {wm_col!r}")

        where_clauses: list[str] = []
        params: list[Any] = []

        if self.config.mode == IngestionMode.INCREMENTAL and checkpoint and wm_col:
            where_clauses.append(f"{wm_col} > %s")
            params.append(checkpoint)
        elif self.config.mode == IngestionMode.BACKFILL and wm_col:
            if self.config.backfill_start:
                where_clauses.append(f"{wm_col} >= %s")
                params.append(self.config.backfill_start)
            if self.config.backfill_end:
                where_clauses.append(f"{wm_col} <= %s")
                params.append(self.config.backfill_end)

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        order_sql = f"ORDER BY {wm_col} ASC" if wm_col else ""
        query = f"SELECT * FROM {table} {where_sql} {order_sql}"

        def open_reader() -> tuple[Any, Any]:
            conn = psycopg2.connect(dsn) if dsn else psycopg2.connect(**connect_kwargs)
            try:
                conn.set_session(readonly=True)
                cur = conn.cursor(name="stratum_ingestion", cursor_factory=psycopg2.extras.RealDictCursor)
                cur.execute(query, params)
            except Exception:
                conn.close()
                raise
            return conn, cur

        conn, cur = execute_with_retry(open_reader, self.config.retry_policy, f"pg_read:{table}", run_id)
        with closing(conn), cur:
            while rows := cur.fetchmany(self.config.batch_size):
                yield [dict(row) for row in rows]
