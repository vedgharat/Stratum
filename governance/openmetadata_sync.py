"""OpenMetadata API client & metadata/lineage/quality synchronization adapter."""

from __future__ import annotations

import os
from typing import Any, Dict, List

import requests

from governance.catalog_registry import GovernanceRegistry
from ingestion.logging_utils import get_logger

logger = get_logger(__name__)


class OpenMetadataSync:
    """Pushes Trino/Iceberg schemas, ownership, tags, and lineage to OpenMetadata REST API v1."""

    def __init__(self, api_url: str | None = None, jwt_token: str | None = None) -> None:
        self.api_url = (api_url or os.getenv("OPENMETADATA_API_URL", "http://openmetadata-server:8585/api/v1")).rstrip("/")
        self.jwt_token = jwt_token or os.getenv("OPENMETADATA_JWT_TOKEN", "")

    def _headers(self) -> Dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.jwt_token:
            headers["Authorization"] = f"Bearer {self.jwt_token}"
        return headers

    def is_available(self) -> bool:
        try:
            resp = requests.get(f"{self.api_url}/system/version", headers=self._headers(), timeout=5)
            return resp.status_code == 200
        except Exception:
            return False

    def sync_from_registry(
        self,
        registry: GovernanceRegistry,
        trino_schemas_provider: Any = None,
    ) -> Dict[str, Any]:
        """Synchronize dataset catalog and lineage edges to OpenMetadata when running."""
        if os.getenv("OPENMETADATA_ENABLED", "false").lower() != "true" and not self.is_available():
            return {
                "status": "skipped",
                "reason": "OpenMetadata server not active (enable governance profile to sync).",
            }

        if not self.is_available():
            return {"status": "unreachable", "api_url": self.api_url}

        # Ensure DatabaseService 'stratum_trino' exists
        svc_payload = {
            "name": "stratum_trino",
            "serviceType": "Trino",
            "connection": {
                "config": {
                    "type": "Trino",
                    "hostPort": f"{os.getenv('TRINO_HOST', 'trino')}:{os.getenv('TRINO_PORT', '8080')}",
                    "catalog": "nessie",
                    "username": "admin",
                }
            },
        }
        requests.put(f"{self.api_url}/services/databaseServices", json=svc_payload, headers=self._headers(), timeout=15)

        db_payload = {"name": "nessie", "service": "stratum_trino"}
        requests.put(f"{self.api_url}/databases", json=db_payload, headers=self._headers(), timeout=15)

        datasets = registry.list_datasets()
        synced_tables = 0
        synced_edges = 0
        errors: List[str] = []

        for ds in datasets:
            parts = ds["fqn"].split(".")
            if len(parts) != 3:
                continue
            _, schema_name, table_name = parts
            schema_fqn = f"stratum_trino.nessie.{schema_name}"
            requests.put(
                f"{self.api_url}/databaseSchemas",
                json={"name": schema_name, "database": "stratum_trino.nessie"},
                headers=self._headers(),
                timeout=15,
            )

            cols = []
            if trino_schemas_provider:
                cols = trino_schemas_provider(schema_name, table_name)
            if not cols:
                cols = [{"name": k, "dataType": "STRING", "description": v} for k, v in ds["column_descriptions"].items()]
                if not cols:
                    cols = [{"name": "event_id", "dataType": "STRING"}]

            tbl_payload = {
                "name": table_name,
                "databaseSchema": schema_fqn,
                "description": ds["description"],
                "columns": cols,
            }
            resp = requests.put(f"{self.api_url}/tables", json=tbl_payload, headers=self._headers(), timeout=15)
            if resp.status_code in (200, 201):
                synced_tables += 1
            else:
                errors.append(f"{ds['fqn']}: {resp.status_code}")

        # Sync lineage edges using OpenMetadata table IDs
        graph = registry.get_lineage_graph()
        for edge in graph["edges"]:
            up_om = f"stratum_trino.{edge['upstream']}"
            dn_om = f"stratum_trino.{edge['downstream']}"
            up_r = requests.get(f"{self.api_url}/tables/name/{up_om}", headers=self._headers(), timeout=10)
            dn_r = requests.get(f"{self.api_url}/tables/name/{dn_om}", headers=self._headers(), timeout=10)
            if up_r.status_code == 200 and dn_r.status_code == 200:
                lineage_payload = {
                    "edge": {
                        "fromEntity": {"id": up_r.json()["id"], "type": "table"},
                        "toEntity": {"id": dn_r.json()["id"], "type": "table"},
                        "lineageDetails": {
                            "description": f"Pipeline: {edge['pipeline_name']}",
                        },
                    }
                }
                lr = requests.put(f"{self.api_url}/lineage", json=lineage_payload, headers=self._headers(), timeout=10)
                if lr.status_code in (200, 201):
                    synced_edges += 1

        return {
            "status": "synced",
            "tables_synced": synced_tables,
            "lineage_edges_synced": synced_edges,
            "errors": errors,
        }
