#!/usr/bin/env bash
set -euo pipefail

# Render the configuration without treating secret characters as substitutions.
TEMPLATE="/opt/spark/conf/spark-defaults.conf.template"
TARGET="/opt/spark/conf/spark-defaults.conf"

if [[ -f "$TEMPLATE" ]]; then
  umask 077
  cat "$TEMPLATE" > "$TARGET"
  {
    printf 'spark.master %s\n' "${SPARK_MASTER_URL:-spark://spark-master:7077}"
    printf 'spark.driver.memory %s\n' "${SPARK_DRIVER_MEMORY:-1g}"
    printf 'spark.executor.memory %s\n' "${SPARK_EXECUTOR_MEMORY:-1g}"
    printf 'spark.executor.cores %s\n' "${SPARK_EXECUTOR_CORES:-2}"
    printf 'spark.sql.shuffle.partitions %s\n' "${SPARK_SHUFFLE_PARTITIONS:-8}"
    printf 'spark.sql.catalog.nessie.uri %s\n' "${NESSIE_URI:-http://nessie:19120/api/v2}"
    printf 'spark.sql.catalog.nessie.ref %s\n' "${NESSIE_DEFAULT_REF:-main}"
    printf 'spark.sql.catalog.nessie.warehouse %s\n' "${NESSIE_WAREHOUSE_URI:-s3a://lakehouse/warehouse}"
    printf 'spark.hadoop.fs.s3a.endpoint %s\n' "${S3_ENDPOINT:-http://minio:9000}"
    printf 'spark.hadoop.fs.s3a.access.key %s\n' "${S3_ACCESS_KEY:-}"
    printf 'spark.hadoop.fs.s3a.secret.key %s\n' "${S3_SECRET_KEY:-}"
  } >> "$TARGET"
  umask 022
fi

MODE="${SPARK_MODE:-master}"

if [[ "$#" -gt 0 ]]; then
  exec "$@"
elif [[ "$MODE" == "master" ]]; then
  exec /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
    --host "${SPARK_MASTER_HOST:-0.0.0.0}" \
    --port "${SPARK_MASTER_PORT:-7077}" \
    --webui-port "${SPARK_MASTER_WEBUI_PORT:-8080}"
elif [[ "$MODE" == "worker" ]]; then
  exec /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker \
    --cores "${SPARK_WORKER_CORES:-2}" \
    --memory "${SPARK_WORKER_MEMORY:-1536m}" \
    --work-dir /opt/spark/work-dir \
    --webui-port "${SPARK_WORKER_WEBUI_PORT:-8081}" \
    "${SPARK_MASTER_URL:-spark://spark-master:7077}"
else
  echo "Unknown SPARK_MODE: $MODE" >&2
  exit 2
fi
