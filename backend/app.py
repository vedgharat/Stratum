"""Stratum FastAPI application."""

from __future__ import annotations

import os
import re
import time
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import uuid4

import psycopg2
from fastapi import APIRouter, Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, Counter, Histogram, generate_latest

from backend import auth, catalog, ingestion, operations, queries
from backend.auth import NewUser, Role, RoleChange, Session, User, current_user, require_roles
from backend.database import migrate, transaction
from backend.telemetry import collect_metrics
from ingestion.logging_utils import get_logger
from processing.trino import TrinoError

logger = get_logger(__name__)
REQUESTS = Counter("stratum_api_requests_total", "Platform API requests", ["method", "route", "status"])
LATENCY = Histogram("stratum_api_request_seconds", "Platform API request latency", ["method", "route"])
collect_metrics(REGISTRY)


@asynccontextmanager
async def lifespan(app: FastAPI):
    migrate()
    auth.seed_admin()
    yield


app = FastAPI(title="Stratum Lakehouse", version="0.1.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in os.getenv("CORS_ORIGINS", "").split(",") if origin.strip()],
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-Correlation-ID"],
)


@app.middleware("http")
async def request_log(request: Request, call_next):
    incoming = request.headers.get("x-correlation-id", "")
    correlation_id = incoming if re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", incoming) else uuid4().hex
    request.state.correlation_id = correlation_id
    start = time.monotonic()
    response = await call_next(request)
    route = getattr(request.scope.get("route"), "path", "unmatched")
    REQUESTS.labels(request.method, route, response.status_code).inc()
    LATENCY.labels(request.method, route).observe(time.monotonic() - start)
    response.headers["X-Correlation-ID"] = correlation_id
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    logger.info(
        "%s %s %s", request.method, route, response.status_code, extra={"correlation_id": correlation_id}
    )
    return response


@app.exception_handler(TrinoError)
async def trino_error(request: Request, exc: TrinoError):
    return JSONResponse({"detail": str(exc), "correlation_id": request.state.correlation_id}, status_code=502)


@app.exception_handler(psycopg2.Error)
async def database_error(request: Request, exc: psycopg2.Error):
    logger.error("Platform database operation failed", extra={"correlation_id": request.state.correlation_id})
    return JSONResponse(
        {"detail": "The platform database is unavailable.", "correlation_id": request.state.correlation_id},
        status_code=503,
    )


@app.exception_handler(RequestValidationError)
async def validation_error(request: Request, exc: RequestValidationError):
    issues = [{key: issue[key] for key in ("loc", "msg", "type")} for issue in exc.errors()]
    return JSONResponse({"detail": issues, "correlation_id": request.state.correlation_id}, status_code=422)


@app.get("/healthz", tags=["health"])
def health() -> dict[str, str]:
    with transaction() as cursor:
        cursor.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


api = APIRouter(prefix="/api/v1")
api.add_api_route("/session", auth.login, methods=["POST"], response_model=Session, tags=["session"])
api.add_api_route("/session", current_user, methods=["GET"], response_model=User, tags=["session"])
api.add_api_route(
    "/session", auth.logout, methods=["DELETE"], status_code=204, response_class=Response,
    response_model=None, tags=["session"],
)
Admin = Annotated[User, Depends(require_roles(Role.ADMIN))]


@api.get("/users", response_model=list[User], tags=["administration"])
def users(user: Admin):
    with transaction() as cursor:
        cursor.execute("SELECT username, role FROM platform_users ORDER BY username LIMIT 500")
        return cursor.fetchall()


@api.post("/users", response_model=User, status_code=201, tags=["administration"])
def create_user(data: NewUser, user: Admin, request: Request) -> User:
    return auth.create_user(data, user, request)


@api.patch("/users/{username}", response_model=User, tags=["administration"])
def change_role(username: str, data: RoleChange, user: Admin, request: Request) -> User:
    return auth.change_role(username, data.role, user, request)


for router in (catalog.router, queries.router, operations.router, ingestion.router):
    api.include_router(router)
app.include_router(api)
