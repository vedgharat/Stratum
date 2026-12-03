#!/bin/sh
set -eu

case "${1:-}" in
    gc|sweep|deferred-deletes)
        set -- "$@" --iceberg "io-impl=org.apache.iceberg.aws.s3.S3FileIO" \
            --iceberg "s3.endpoint=$S3_ENDPOINT" --iceberg "s3.path-style-access=true"
        ;;
esac

exec java -jar /nessie-gc.jar "$@"
