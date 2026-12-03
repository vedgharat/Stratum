#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
compose=(docker compose --profile core)
"${compose[@]}" exec -T spark-master /opt/spark/bin/spark-submit /opt/stratum/scripts/smoke_phase1_spark.py

trino=("${compose[@]}" exec -T trino trino --user data_analyst --output-format TSV)
actual=$("${trino[@]}" --execute \
  "SELECT event_id, source, amount FROM nessie.smoke.phase1_events WHERE event_id IN ('evt-001', 'evt-002') ORDER BY event_id")
expected=$'evt-001\tspark-smoke\t42.5\nevt-002\tspark-smoke\t19.75'
if [[ "$actual" != "$expected" ]]; then
  printf 'Unexpected Trino results:\n%s\n' "$actual" >&2
  exit 1
fi
printf '%s\n' "$actual"

if denial=$("${trino[@]}" --execute \
    "INSERT INTO nessie.smoke.phase1_events SELECT * FROM nessie.smoke.phase1_events WHERE false" 2>&1); then
  echo "The analyst role was allowed to INSERT." >&2
  exit 1
fi
if [[ "$denial" != *"Access Denied"* ]]; then
  printf '%s\n' "$denial" >&2
  exit 1
fi
echo "Trino denied INSERT for the analyst role."
