"""Synchronize live Trino schemas and registered lineage through OpenMetadata v1."""

from __future__ import annotations

import argparse
import os
import re
from collections.abc import Callable
from functools import partial
from typing import Any
from urllib.parse import quote

import requests

from governance.catalog_registry import GovernanceRegistry
from governance.openmetadata_quality import sync_quality_history
from ingestion.config import get_settings
from ingestion.logging_utils import get_logger, new_run_id
from processing.trino import TrinoClient
from quality.validator import QualityStore

logger = get_logger(__name__)
VALID_TAG = re.compile(r"[A-Za-z0-9_-]{1,64}")
SQL_TYPES = {
    "bigint": "BIGINT", "integer": "INT", "smallint": "SMALLINT", "tinyint": "TINYINT",
    "boolean": "BOOLEAN", "real": "FLOAT", "double": "DOUBLE", "varchar": "VARCHAR",
    "char": "CHAR", "varbinary": "VARBINARY", "decimal": "DECIMAL", "date": "DATE",
    "time": "TIME", "timestamp": "TIMESTAMP", "array": "ARRAY", "map": "MAP", "row": "STRUCT",
    "json": "JSON", "uuid": "STRING",
}


def sql_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def column_schema(name: str, trino_type: str, description: str | None = None) -> dict[str, Any]:
    base_type = re.split(r"[( ]", trino_type.lower(), maxsplit=1)[0]
    mapped_type = SQL_TYPES.get(base_type, "UNKNOWN")
    length = re.match(r"^(?:varchar|char)\((\d+)\)", trino_type.lower())
    if base_type == "varchar" and length is None:
        mapped_type = "STRING"
    result: dict[str, Any] = {"name": name, "dataType": mapped_type, "dataTypeDisplay": trino_type}
    if length:
        result["dataLength"] = int(length.group(1))
    elif mapped_type == "VARBINARY":
        result["dataLength"] = 2**31 - 1
    elif mapped_type == "CHAR":
        result["dataLength"] = 1
    if description:
        result["description"] = description
    return result


class OpenMetadataSync:
    def __init__(self, api_url: str | None = None, jwt_token: str | None = None) -> None:
        self.api_url = (api_url or os.getenv("OPENMETADATA_API_URL", "http://openmetadata-server:8585/api/v1")).rstrip("/")
        self.jwt_token = jwt_token or os.getenv("OPENMETADATA_JWT_TOKEN", "")

    def _request(self, session: requests.Session, method: str, path: str, **kwargs: Any) -> requests.Response:
        response = session.request(method, f"{self.api_url}/{path}", timeout=30, allow_redirects=False, **kwargs)
        if not 200 <= response.status_code < 300:
            raise RuntimeError(f"OpenMetadata {method} {path} returned HTTP {response.status_code}: {response.text[:500]}")
        return response

    def is_available(self) -> bool:
        try:
            response = requests.get(
                f"{self.api_url}/system/version",
                headers={"Authorization": f"Bearer {self.jwt_token}"} if self.jwt_token else {},
                timeout=5,
            )
            return response.ok
        except requests.RequestException:
            return False

    def sync_from_registry(
        self,
        registry: GovernanceRegistry,
        trino_schemas_provider: Callable[[str, str], list[dict[str, Any]]] | None = None,
    ) -> dict[str, Any]:
        if not self.jwt_token:
            raise RuntimeError("Set OPENMETADATA_JWT_TOKEN to a token authorized to update catalog metadata.")
        quality_lookback = int(os.getenv("OPENMETADATA_QUALITY_LOOKBACK_DAYS", "30"))
        if quality_lookback < 0:
            raise ValueError("OPENMETADATA_QUALITY_LOOKBACK_DAYS must be zero or greater.")
        settings = get_settings()
        catalog = settings.trino.catalog
        trino = TrinoClient("data_engineer")
        schema_metadata = {item["fqn"]: item for item in registry.list_datasets()}
        query = (
            "SELECT table_schema, table_name, table_type "
            f"FROM {sql_identifier(catalog)}.information_schema.tables "
            "WHERE table_schema IN ('bronze', 'silver', 'gold') ORDER BY 1,2"
        )
        tables = trino.run(query)
        service = "stratum_trino"
        database = f"{service}.{catalog}"
        schema_ids = set()
        tagged: set[str] = set()
        synced: dict[str, tuple[str, dict[str, Any], set[str]]] = {}

        with requests.Session() as session:
            session.headers.update({"Authorization": f"Bearer {self.jwt_token}"})

            def put(path: str, payload: dict[str, Any]) -> requests.Response:
                return self._request(session, "PUT", path, json=payload)

            put("services/databaseServices", {
                "name": service, "serviceType": "Trino",
                "connection": {"config": {
                    "type": "Trino", "hostPort": f"{settings.trino.host}:{settings.trino.port}",
                    "catalog": catalog, "username": "data_analyst",
                }},
            })
            put("databases", {"name": catalog, "service": service})
            for classification in ("StratumTags", "StratumSensitivity"):
                put("classifications", {"name": classification, "description": "Stratum dataset metadata."})
            for schema, table, table_type in tables:
                if schema not in schema_ids:
                    put("databaseSchemas", {"name": schema, "database": database})
                    schema_ids.add(schema)
                ref = f"{catalog}.{schema}.{table}"
                metadata = schema_metadata.get(ref, {})
                description_map = metadata.get("column_descriptions", {})
                if trino_schemas_provider:
                    columns = trino_schemas_provider(schema, table)
                else:
                    quoted = ".".join(sql_identifier(part) for part in (catalog, schema, table))
                    columns = [
                        column_schema(name, kind, description_map.get(name) or comment)
                        for name, kind, _, comment in trino.run(f"SHOW COLUMNS FROM {quoted}")
                    ]
                if not columns:
                    raise RuntimeError(f"Trino returned no columns for {ref}.")

                labels = [("StratumTags", tag) for tag in metadata.get("tags", []) if VALID_TAG.fullmatch(tag)]
                sensitivity = metadata.get("classification")
                if sensitivity and VALID_TAG.fullmatch(sensitivity):
                    labels.append(("StratumSensitivity", sensitivity))
                tags = []
                for classification, tag in labels:
                    qualified = f"{classification}.{tag}"
                    if qualified not in tagged:
                        put("tags", {"name": tag, "classification": classification, "description": tag})
                        tagged.add(qualified)
                    tags.append({"tagFQN": qualified, "labelType": "Manual", "state": "Confirmed", "source": "Classification"})

                payload: dict[str, Any] = {
                    "name": table, "description": metadata.get("description", ""),
                    "databaseSchema": f"{database}.{schema}", "columns": columns,
                    "tableType": "View" if table_type == "VIEW" else "Regular", "tags": tags,
                }
                if owner := metadata.get("owner"):
                    found = session.get(f"{self.api_url}/teams/name/{quote(owner, safe='')}", timeout=10)
                    if found.ok:
                        payload["owners"] = [{"id": found.json()["id"], "type": "team"}]
                target = put("tables", payload).json()
                synced[ref] = (target["fullyQualifiedName"], target, {column["name"] for column in columns})

            lineage_count = 0
            for edge in registry.get_lineage_graph()["edges"]:
                upstream = synced.get(edge["upstream_fqn"])
                downstream = synced.get(edge["downstream_fqn"])
                if not upstream or not downstream:
                    continue
                mappings = [
                    {"fromColumns": [f"{upstream[0]}.{item['from']}"], "toColumn": f"{downstream[0]}.{item['to']}"}
                    for item in edge["column_mappings"]
                    if item.get("from") in upstream[2] and item.get("to") in downstream[2]
                ]
                put("lineage", {"edge": {
                    "fromEntity": {"id": upstream[1]["id"], "type": "table"},
                    "toEntity": {"id": downstream[1]["id"], "type": "table"},
                    "description": edge["pipeline_name"],
                    "lineageDetails": {"columnsLineage": mappings},
                }})
                lineage_count += 1
            quality_history = QualityStore(registry.pg_dsn).recent_rule_results(quality_lookback) if quality_lookback else []
            quality_counts = sync_quality_history(
                partial(self._request, session),
                {name: target[0] for name, target in synced.items()},
                quality_history,
            )
        return {
            "status": "synced", "tables_synced": len(synced), "lineage_edges_synced": lineage_count,
            **quality_counts,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id")
    args = parser.parse_args()
    result = OpenMetadataSync().sync_from_registry(GovernanceRegistry(get_settings().postgres.dsn))
    logger.info("OpenMetadata synchronization finished: %s", result, extra={"run_id": args.run_id or new_run_id("metadata")})


if __name__ == "__main__":
    main()
