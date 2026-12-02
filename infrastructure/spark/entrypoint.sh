#!/usr/bin/env bash
set -euo pipefail

# Render spark-defaults.conf from template without baking secrets into image layers
TEMPLATE="/opt/spark/conf/spark-defaults.conf.template"
TARGET="/opt/spark/conf/spark-defaults.conf"

if [[ -f "$TEMPLATE" ]]; then
  sed \
    -e "s|__SPARK_MASTER_URL__|${SPARK_MASTER_URL:-spark://spark-master:7077}|g" \
    -e "s|__NESSIE_URI__|${NESSIE_URI:-http://nessie:19120/api/v2}|g" \
    -e "s|__NESSIE_DEFAULT_REF__|${NESSIE_DEFAULT_REF:-main}|g" \
    -e "s|__NESSIE_WAREHOUSE_URI__|${NESSIE_WAREHOUSE_URI:-s3a://lakehouse/warehouse}|g" \
    -e "s|__S3_ENDPOINT__|${S3_ENDPOINT:-http://minio:9000}|g" \
    -e "s|__S3_ACCESS_KEY__|${S3_ACCESS_KEY:-}|g" \
    -e "s|__S3_SECRET_KEY__|${S3_SECRET_KEY:-}|g" \
    -e "s|__SPARK_SHUFFLE_PARTITIONS__|${SPARK_SHUFFLE_PARTITIONS:-8}|g" \
    "$TEMPLATE" > "$TARGET"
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
    --webui-port "${SPARK_WORKER_WEBUI_PORT:-8081}" \
    "${SPARK_MASTER_URL:-spark://spark-master:7077}"
else
  exec tail -f /dev/null
fi
