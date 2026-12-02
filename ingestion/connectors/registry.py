"""Connector plugin registry so new sources integrate without editing core pipelines."""

from __future__ import annotations

from typing import Type

from ingestion.connectors.base import BaseConnector, ConnectorConfig

_REGISTRY: dict[str, Type[BaseConnector]] = {}


def register_connector(source_type: str, cls: Type[BaseConnector]) -> None:
    _REGISTRY[source_type.lower()] = cls


def get_connector(config: ConnectorConfig) -> BaseConnector:
    key = config.source_type.lower()
    if key not in _REGISTRY:
        raise ValueError(f"Unsupported connector source_type={config.source_type!r}. Registered: {sorted(_REGISTRY)}")
    return _REGISTRY[key](config)


def list_registered_connectors() -> list[str]:
    return sorted(_REGISTRY.keys())


def register_builtin_connectors() -> None:
    from ingestion.connectors.file_connectors import CsvConnector, JsonConnector, ParquetConnector
    from ingestion.connectors.postgres_connector import PostgresConnector
    from ingestion.connectors.rest_connector import RestApiConnector
    from ingestion.connectors.synthetic_connector import SyntheticGeneratorConnector

    register_connector("csv", CsvConnector)
    register_connector("json", JsonConnector)
    register_connector("parquet", ParquetConnector)
    register_connector("rest", RestApiConnector)
    register_connector("postgres", PostgresConnector)
    register_connector("synthetic", SyntheticGeneratorConnector)
