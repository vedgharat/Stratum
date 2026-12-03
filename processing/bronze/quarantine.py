"""Idempotent writes for rejected batch records."""

from pyspark.sql import DataFrame, SparkSession


def merge_quarantine(spark: SparkSession, rejected: DataFrame) -> int:
    records = rejected.dropDuplicates(["quarantine_id"])
    count = records.count()
    if count:
        records.createOrReplaceTempView("staged_batch_quarantine")
        spark.sql(
            """
            MERGE INTO nessie.quarantine.records t
            USING staged_batch_quarantine s
            ON t.quarantine_id = s.quarantine_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    return count
