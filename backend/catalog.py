"""Live Iceberg dataset inspection and platform lineage."""

from __future__ import annotations

import os
import re
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from backend.auth import Role, User, current_user, require_roles
from backend.database import audit, transaction
from backend.queries import browser_value, read_identity
from governance.catalog_registry import GovernanceRegistry
from ingestion.config import get_settings
from processing.trino import TrinoClient, TrinoError

router = APIRouter(tags=["catalog"])
SignedIn = Annotated[User, Depends(current_user)]
Engineer = Annotated[User, Depends(require_roles(Role.ADMIN, Role.ENGINEER))]
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,127}$")


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise HTTPException(422, "Invalid catalog, schema, or table identifier.")
    return '"' + value + '"'


def relation(schema: str, table: str, suffix: str = "") -> str:
    catalog = identifier(os.getenv("TRINO_CATALOG", "nessie"))
    identifier(table)
    return f'{catalog}.{identifier(schema)}."{table}{suffix}"'


class Dataset(BaseModel):
    schema_name: str
    table_name: str
    table_type: str
    fqn: str
    description: str = ""
    owner: str | None = None
    classification: str | None = None
    tags: list[str] = Field(default_factory=list)


class DatasetPage(BaseModel):
    items: list[Dataset]
    total: int


class Column(BaseModel):
    name: str
    type: str
    comment: str | None = None


class Snapshot(BaseModel):
    snapshot_id: str
    committed_at: str
    operation: str


class DatasetDetail(BaseModel):
    dataset: Dataset
    columns: list[Column]
    snapshots: list[Snapshot]
    partition_count: int | None
    file_count: int | None
    record_count: int | None
    storage_bytes: int | None
    definition: str


class Preview(BaseModel):
    columns: list[str]
    rows: list[list[Any]]


class DatasetUpdate(BaseModel):
    owner: str | None = Field(None, max_length=100)
    classification: str | None = Field(None, pattern="^(PUBLIC|INTERNAL|CONFIDENTIAL|RESTRICTED)$")
    description: str | None = Field(None, max_length=4000)
    tags: list[str] | None = Field(None, max_length=20)


class LineageNode(BaseModel):
    fqn: str
    layer: str
    description: str


class LineageEdge(BaseModel):
    upstream_fqn: str
    downstream_fqn: str
    pipeline_name: str
    column_mappings: list[dict[str, Any]]


class Lineage(BaseModel):
    nodes: list[LineageNode]
    edges: list[LineageEdge]


def _can_browse(schema: str, user: User) -> bool:
    if user.role == Role.VIEWER:
        return schema == "gold"
    if user.role == Role.ANALYST:
        return schema in ("bronze", "silver", "gold", "smoke")
    return schema not in ("information_schema",)


def client_for(user: User) -> TrinoClient:
    return TrinoClient(read_identity(user.role))


def registry() -> GovernanceRegistry:
    return GovernanceRegistry(get_settings().postgres.dsn)


def live_datasets(user: User, search: str = "") -> list[Dataset]:
    catalog = os.getenv("TRINO_CATALOG", "nessie")
    records = client_for(user).run(f"SELECT table_schema, table_name, table_type FROM {identifier(catalog)}.information_schema.tables ORDER BY 1, 2")
    metadata = {item["fqn"]: item for item in registry().list_datasets()}
    results = []
    for schema, name, kind in records:
        if not _can_browse(schema, user):
            continue
        fqn = f"{catalog}.{schema}.{name}"
        meta = metadata.get(fqn, {})
        if search.casefold() not in (fqn + " " + meta.get("description", "")).casefold():
            continue
        results.append(Dataset(
            schema_name=schema, table_name=name, table_type=kind, fqn=fqn,
            description=meta.get("description", ""), owner=meta.get("owner"),
            classification=meta.get("classification"), tags=meta.get("tags", []),
        ))
    return results


def find_dataset(schema: str, table: str, user: User) -> Dataset:
    relation(schema, table)
    for dataset in live_datasets(user):
        if dataset.schema_name == schema and dataset.table_name == table:
            return dataset
    raise HTTPException(404, "Dataset does not exist or is outside your role's access.")


@router.get("/datasets", response_model=DatasetPage)
def datasets(
    user: SignedIn, search: Annotated[str, Query(max_length=128)] = "",
    limit: Annotated[int, Query(ge=1, le=200)] = 50, offset: Annotated[int, Query(ge=0)] = 0,
) -> DatasetPage:
    result = live_datasets(user, search)
    return DatasetPage(items=result[offset:offset + limit], total=len(result))


@router.get("/datasets/{schema}/{table}", response_model=DatasetDetail)
def detail(schema: str, table: str, user: SignedIn) -> DatasetDetail:
    dataset = find_dataset(schema, table, user)
    table_ref = relation(schema, table)
    trino = client_for(user)
    columns = [
        Column(name=row[0], type=row[1], comment=row[3] or None)
        for row in trino.run(f"SHOW COLUMNS FROM {table_ref}")
    ]
    snapshots = []
    partitions = files = count = size = None
    if dataset.table_type == "BASE TABLE":
        try:
            snapshots = [
                Snapshot(snapshot_id=str(row[0]), committed_at=str(row[1]), operation=row[2])
                for row in trino.run(
                    f'SELECT snapshot_id, committed_at, operation FROM {relation(schema, table, "$snapshots")} '
                    "ORDER BY committed_at DESC LIMIT 30"
                )
            ]
            partitions, files, count, size = trino.run(
                f'SELECT count(*), coalesce(sum(file_count), 0), coalesce(sum(record_count), 0), '
                f'coalesce(sum(total_size), 0) FROM {relation(schema, table, "$partitions")}'
            )[0]
        except TrinoError:
            # Views and non-Iceberg relations may expose columns without Iceberg metadata.
            pass
    object_type = "TABLE" if dataset.table_type == "BASE TABLE" else "VIEW"
    definition = ""
    try:
        definition = str(trino.run(f"SHOW CREATE {object_type} {table_ref}")[0][0])
    except TrinoError as exc:
        if "Access Denied" not in str(exc):
            raise
    return DatasetDetail(
        dataset=dataset, columns=columns, snapshots=snapshots, partition_count=partitions,
        file_count=files, record_count=count, storage_bytes=size, definition=definition,
    )


@router.get("/datasets/{schema}/{table}/preview", response_model=Preview)
def preview(
    schema: str, table: str, user: SignedIn, limit: Annotated[int, Query(ge=1, le=100)] = 25,
    snapshot_id: Annotated[int | None, Query(ge=1, le=2**63 - 1)] = None,
) -> Preview:
    find_dataset(schema, table, user)
    table_ref = relation(schema, table)
    version = f" FOR VERSION AS OF {snapshot_id}" if snapshot_id is not None else ""
    trino = client_for(user)
    columns = [str(row[0]) for row in trino.run(f"SHOW COLUMNS FROM {table_ref}")]
    data = trino.run(f"SELECT * FROM {table_ref}{version} LIMIT {limit}", max_rows=limit)
    # A historical snapshot can have an older physical schema. Trino projects the current table schema.
    return Preview(columns=columns, rows=browser_value(data))


@router.patch("/datasets/{schema}/{table}", response_model=Dataset)
def update(schema: str, table: str, changes: DatasetUpdate, user: Engineer, request: Request) -> Dataset:
    dataset = find_dataset(schema, table, user)
    values = changes.model_dump(exclude_none=True)
    with transaction() as cursor:
        cursor.execute(
            """
            INSERT INTO governance_datasets (fqn, layer, owner) VALUES (%s, %s, %s)
            ON CONFLICT (fqn) DO NOTHING
            """,
            (dataset.fqn, schema, dataset.owner or user.username),
        )
    updated = registry().update_dataset(dataset.fqn, **values)
    with transaction() as cursor:
        audit(cursor, user.username, "update_dataset", dataset.fqn, request.state.correlation_id)
    return dataset.model_copy(update={key: updated[key] for key in ("owner", "classification", "description", "tags")})


@router.get("/lineage", response_model=Lineage)
def lineage(user: SignedIn) -> Lineage:
    visible = {dataset.fqn: dataset for dataset in live_datasets(user)}
    graph = registry().get_lineage_graph()
    return Lineage(
        nodes=[LineageNode(fqn=item.fqn, layer=item.schema_name, description=item.description) for item in visible.values()],
        edges=[
            LineageEdge.model_validate(edge) for edge in graph["edges"]
            if edge["upstream_fqn"] in visible and edge["downstream_fqn"] in visible
        ],
    )
