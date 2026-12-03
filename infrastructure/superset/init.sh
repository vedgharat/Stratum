#!/usr/bin/env bash
set -euo pipefail

: "${SUPERSET_ADMIN_USER:?Set SUPERSET_ADMIN_USER}"
: "${SUPERSET_ADMIN_PASSWORD:?Set SUPERSET_ADMIN_PASSWORD}"
superset db upgrade
if ! superset fab list-users | grep -Fq "username:${SUPERSET_ADMIN_USER},"; then
  superset fab create-admin     --username "$SUPERSET_ADMIN_USER" --firstname Stratum --lastname Admin     --email admin@stratum.local --password "$SUPERSET_ADMIN_PASSWORD"
fi
superset init
