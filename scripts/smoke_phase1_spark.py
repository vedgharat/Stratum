"""Phase 1 interoperability smoke test: Spark -> Iceberg -> Nessie -> MinIO -> Trino."""

from __future__ import annotations

from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.appName("stratum-phase1-smoke").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.smoke")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.smoke.phase1_events (
            event_id STRING,
            source STRING,
            amount DOUBLE,
            created_at TIMESTAMP
        ) USING iceberg
        """
    )

    spark.sql(
        """
        MERGE INTO nessie.smoke.phase1_events t
        USING (
            SELECT 'evt-001' AS event_id, 'spark-smoke' AS source, 42.50 AS amount, CURRENT_TIMESTAMP() AS created_at
            UNION ALL
            SELECT 'evt-002' AS event_id, 'spark-smoke' AS source, 19.75 AS amount, CURRENT_TIMESTAMP() AS created_at
        ) s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    rows = spark.sql(
        "SELECT event_id, source, amount FROM nessie.smoke.phase1_events "
        "WHERE event_id IN ('evt-001', 'evt-002') ORDER BY event_id"
    ).collect()
    assert [tuple(row) for row in rows] == [
        ("evt-001", "spark-smoke", 42.5), ("evt-002", "spark-smoke", 19.75),
    ], rows
    print("Spark returned both expected smoke rows.")
    spark.stop()


if __name__ == "__main__":
    main()
