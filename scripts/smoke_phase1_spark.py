"""Phase 1 interoperability smoke test: Spark -> Iceberg -> Nessie -> MinIO -> Trino."""

from __future__ import annotations

import json
import os
import urllib.request
from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder.appName("stratum-phase1-smoke")
        .getOrCreate()
    )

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
        WHEN MATCHED THEN UPDATE SET t.amount = s.amount
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    spark_count = spark.sql("SELECT COUNT(*) AS cnt FROM nessie.smoke.phase1_events").collect()[0]["cnt"]
    print(f"Spark row count in nessie.smoke.phase1_events: {spark_count}")
    assert spark_count >= 2, f"Expected >= 2 rows in Spark, got {spark_count}"
    spark.stop()


if __name__ == "__main__":
    main()
