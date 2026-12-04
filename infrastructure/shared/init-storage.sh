#!/bin/sh
set -eu

mc alias set storage http://minio:9000 "$MINIO_ROOT_USER" "$(cat /run/secrets/minio_password)"
mc mb --ignore-existing storage/lakehouse
mc admin policy create storage stratum-warehouse /opt/stratum/warehouse-policy.json
mc admin user add storage "$S3_ACCESS_KEY" "$(cat /run/secrets/trino_s3_password)"
mc admin policy attach storage stratum-warehouse --user "$S3_ACCESS_KEY"
