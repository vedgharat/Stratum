"""Check bounded incremental extraction and persistence with real PostgreSQL."""

import os
from contextlib import closing

import psycopg2
import pytest

from ingestion.batch.runner import BatchIngestionRunner, LocalJsonlSink
from ingestion.connectors.base import ConnectorConfig
from ingestion.connectors.checkpoint import StateStore

pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(os.getenv("STRATUM_RUN_DOCKER_TESTS") != "1", reason="requires Docker"),
]


def test_postgres_connector_resumes_an_integer_watermark(tmp_path):
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:16.16-alpine", driver=None) as postgres:
        dsn = postgres.get_connection_url()
        with closing(psycopg2.connect(dsn)) as connection, connection:
            with connection.cursor() as cursor:
                cursor.execute("CREATE TABLE connector_input (id INT PRIMARY KEY, value TEXT)")
                cursor.execute("INSERT INTO connector_input VALUES (9, 'first'), (10, 'second')")

        config = ConnectorConfig(
            name="postgres_fixture", source_type="postgres", dataset_name="connector_input",
            watermark_column="id", primary_keys=["id"], column_types={"id": "int"},
            batch_size=1, options={"dsn": dsn, "table": "connector_input"},
        )
        sink = LocalJsonlSink(tmp_path)
        initial = BatchIngestionRunner(StateStore(pg_dsn=dsn), sink.write_valid).run(config)
        assert initial.checkpoint_after == "10"
        assert initial.records_written == 2
        assert initial.batches_processed == 2

        with closing(psycopg2.connect(dsn)) as connection, connection:
            with connection.cursor() as cursor:
                cursor.execute("INSERT INTO connector_input VALUES (11, 'third')")

        new_sink = LocalJsonlSink(tmp_path)
        state = StateStore(pg_dsn=dsn)
        resumed = BatchIngestionRunner(state, new_sink.write_valid).run(config)
        assert resumed.checkpoint_before == "10"
        assert resumed.checkpoint_after == "11"
        assert resumed.records_read == resumed.records_written == 1
