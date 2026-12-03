#!/usr/bin/env bash
set -euo pipefail

work="$(mktemp -d)"
trap 'rm -r -- "$work"' EXIT
superset export-dashboards -f "$work/existing.zip"
python /opt/stratum-bi/dashboard.py "$work/stratum.zip" "$work/existing.zip"
if [[ -f "$work/stratum.zip" ]]; then
  superset import-dashboards -p "$work/stratum.zip" -u "$SUPERSET_ADMIN_USER"
fi
