#!/usr/bin/env bash
set -euo pipefail

echo "=== Stratum Phase 1 Core Smoke Test ==="

# 1. Run Spark job creating & merging Iceberg table via Nessie into MinIO
docker exec stratum-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/stratum/scripts/smoke_phase1_spark.py

# 2. Query the exact same Iceberg table via Trino (as admin)
echo "Querying nessie.smoke.phase1_events via Trino..."
TRINO_OUT=$(docker exec stratum-trino trino --user admin --catalog nessie --schema smoke \
  --execute "SELECT event_id, source, amount FROM nessie.smoke.phase1_events ORDER BY event_id")
echo "$TRINO_OUT"

echo "$TRINO_OUT" | grep -q "evt-001"
echo "$TRINO_OUT" | grep -q "evt-002"

# 3. Verify Trino RBAC blocks data_analyst from INSERT
echo "Verifying Trino read-only RBAC for data_analyst..."
if docker exec stratum-trino trino --user data_analyst --catalog nessie --schema smoke \
  --execute "INSERT INTO nessie.smoke.phase1_events VALUES ('evt-bad', 'rbac-test', 1.0, CURRENT_TIMESTAMP)" 2>/dev/null; then
  echo "ERROR: data_analyst was unexpectedly permitted to INSERT!"
  exit 1
else
  echo "OK: data_analyst INSERT blocked by Trino access control."
fi

echo "=== Phase 1 Smoke Test PASSED ==="
