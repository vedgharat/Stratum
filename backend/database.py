"""PostgreSQL connections, application migrations, and administrative audit."""

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import psycopg2
from psycopg2.extras import RealDictCursor

from ingestion.config import get_settings


@contextmanager
def transaction() -> Iterator[RealDictCursor]:
    connection = psycopg2.connect(get_settings().postgres.dsn, connect_timeout=5)
    try:
        with connection, connection.cursor(cursor_factory=RealDictCursor) as cursor:
            yield cursor
    finally:
        connection.close()


def migrate() -> None:
    with transaction() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('stratum:platform-schema'))")
        cursor.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))


def audit(cursor: RealDictCursor, username: str, action: str, target: str, correlation_id: str) -> None:
    cursor.execute(
        "INSERT INTO platform_audit (username, action, object_name, correlation_id) VALUES (%s, %s, %s, %s)",
        (username, action, target, correlation_id),
    )
