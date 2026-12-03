"""Store reusable connector configurations and audit their changes."""

from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel
from psycopg2.extras import Json

from backend.auth import Role, User, require_roles
from backend.database import audit, transaction
from ingestion.connectors.base import ConnectorConfig

router = APIRouter(prefix="/ingestion", tags=["ingestion"])
Engineer = Annotated[User, Depends(require_roles(Role.ENGINEER, Role.ADMIN))]
SENSITIVE_OPTIONS = {"headers", "dsn", "password", "secret", "token", "access_key", "secret_key", "auth"}


class SavedConnector(BaseModel):
    name: str
    config: ConnectorConfig
    updated_at: datetime


@router.get("/configs", response_model=list[SavedConnector])
def configurations(
    user: Engineer, limit: Annotated[int, Query(ge=1, le=100)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> Any:
    with transaction() as cursor:
        cursor.execute("SELECT * FROM platform_ingestion_configs ORDER BY name LIMIT %s OFFSET %s", (limit, offset))
        return cursor.fetchall()


@router.put("/configs/{name}", response_model=SavedConnector)
def put_configuration(name: str, config: ConnectorConfig, user: Engineer, request: Request) -> Any:
    if name != config.name:
        raise HTTPException(422, "Connector name must match the URL.")
    if SENSITIVE_OPTIONS.intersection(key.lower() for key in config.options):
        raise HTTPException(422, "Set connector credentials in the job environment.")
    with transaction() as cursor:
        cursor.execute(
            """
            INSERT INTO platform_ingestion_configs (name, config) VALUES (%s, %s)
            ON CONFLICT (name) DO UPDATE SET config = EXCLUDED.config, updated_at = now()
            RETURNING name, config, updated_at
            """,
            (name, Json(config.model_dump(mode="json"))),
        )
        row = cursor.fetchone()
        audit(cursor, user.username, "save_connector", name, request.state.correlation_id)
    return row
