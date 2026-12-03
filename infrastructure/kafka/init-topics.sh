#!/usr/bin/env bash
set -euo pipefail

bootstrap=${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}
partitions=${KAFKA_TOPIC_PARTITIONS:-3}
export KAFKA_HEAP_OPTS=${KAFKA_HEAP_OPTS:--Xms64m -Xmx256m}

for topic in "${KAFKA_TOPIC_TAXI_TRIPS:-taxi.trips.raw}" "${KAFKA_TOPIC_DLQ:-taxi.trips.dlq}"; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" \
    --create --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 1
done
