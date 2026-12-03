"""Read-only, bounded SQL execution with persistent query history."""

from __future__ import annotations

import csv
import io
import json
import os
from datetime import datetime
from typing import Annotated, Any

import sqlglot
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field
from psycopg2.extras import Json, RealDictCursor
from sqlglot import exp

from backend.auth import Role, User, current_user, require_roles
from backend.database import transaction
from processing.trino import TrinoClient

router = APIRouter(prefix="/queries", tags=["SQL workspace"])
SqlUser = Annotated[User, Depends(require_roles(Role.ADMIN, Role.ENGINEER, Role.ANALYST))]
SignedIn = Annotated[User, Depends(current_user)]
ACTIVE = {"queued", "running"}
MAX_ROWS = max(1, min(int(os.getenv("MAX_SQL_ROWS", "1000")), 50_000))
MAX_RESULT_BYTES = 8 * 1024**2
RETURNING = "id, sql, status, columns, rows, stats, truncated, error, created_at"


class QueryRequest(BaseModel):
    sql: str = Field(min_length=1, max_length=40_000)
    explain: bool = False


class QuerySummary(BaseModel):
    id: str
    sql: str
    status: str
    stats: dict[str, Any]
    truncated: bool
    error: str | None
    created_at: datetime


class QueryResult(QuerySummary):
    columns: list[dict[str, Any]]
    rows: list[list[Any]]


def read_query(sql: str, limit: int, explain: bool = False) -> str:
    try:
        trees = [tree for tree in sqlglot.parse(sql, read="trino") if tree is not None]
    except sqlglot.errors.SqlglotError as exc:
        raise HTTPException(422, "Invalid Trino SQL.") from exc
    if len(trees) != 1 or not isinstance(trees[0], exp.Query) or trees[0].find(exp.Into):
        raise HTTPException(422, "Enter one read-only SELECT statement.")
    statement = trees[0]
    if explain:
        return "EXPLAIN " + statement.sql(dialect="trino", comments=False)
    if statement.args.get("limit") is None:
        statement = statement.limit(limit)
    return statement.sql(dialect="trino", comments=False)


def read_identity(role: Role) -> str:
    if role == Role.VIEWER:
        return "viewer"
    if role == Role.ANALYST:
        return "data_analyst"
    return "stratum_read"


def browser_value(value: Any) -> Any:
    """Preserve integers above JavaScript's exact range in query and preview results."""
    if type(value) is int and abs(value) > 2**53 - 1:
        return str(value)
    if isinstance(value, (list, tuple)):
        return [browser_value(item) for item in value]
    if isinstance(value, dict):
        return {key: browser_value(item) for key, item in value.items()}
    return value


def page_values(page: dict[str, Any], prior: dict[str, Any]) -> tuple[Any, ...]:
    columns = page.get("columns") or prior.get("columns", [])
    rows = prior.get("rows", []) + browser_value(page.get("data", []))
    truncated = len(rows) > MAX_ROWS
    rows = rows[:MAX_ROWS]
    if len(json.dumps(rows, ensure_ascii=False).encode()) > MAX_RESULT_BYTES:
        truncated = True
        size = 0
        bounded = []
        for row in rows:
            size += len(json.dumps(row, ensure_ascii=False).encode()) + 2
            if size > MAX_RESULT_BYTES:
                break
            bounded.append(row)
        rows = bounded
    next_uri = page.get("nextUri")
    error = page.get("error", {}).get("message")
    state = page.get("stats", {}).get("state", "QUEUED").lower()
    if error:
        status = "failed"
    elif next_uri and not truncated:
        status = "queued" if state == "queued" else "running"
    else:
        status = "finished"
    return status, next_uri, Json(columns), Json(rows), Json(page.get("stats", {})), truncated, error


def owned_query(cursor: RealDictCursor, query_id: str, user: User, lock: bool = False) -> dict[str, Any]:
    lock_sql = " FOR UPDATE" if lock else ""
    cursor.execute(
        "SELECT * FROM platform_queries WHERE id = %s AND username = %s AND trino_user = %s" + lock_sql,
        (query_id, user.username, read_identity(user.role)),
    )
    row = cursor.fetchone()
    if not row:
        raise HTTPException(404, "Query does not exist.")
    return row


@router.post("", response_model=QueryResult, status_code=201)
def start_query(data: QueryRequest, user: SqlUser) -> Any:
    sql = read_query(data.sql, MAX_ROWS + 1, data.explain)
    identity = read_identity(user.role)
    client = TrinoClient(identity)
    with transaction() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"stratum:queries:{user.username}",))
        cursor.execute(
            """
            SELECT COUNT(*) AS count FROM platform_queries
            WHERE username = %s AND status IN ('queued', 'running') AND created_at > now() - interval '4 minutes'
            """,
            (user.username,),
        )
        if cursor.fetchone()["count"] >= 4:
            raise HTTPException(429, "Four queries are already running.")
        page = client.start(sql)
        values = page_values(page, {})
        next_uri = values[1]
        if values[5] and next_uri:
            client.cancel(next_uri)
        cursor.execute(
            f"""
            INSERT INTO platform_queries (id, username, trino_user, sql, status, next_uri, columns,
                                          rows, stats, truncated, error)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING {RETURNING}
            """,
            (page["id"], user.username, identity, data.sql, *values),
        )
        return cursor.fetchone()


@router.get("", response_model=list[QuerySummary])
def history(user: SqlUser, limit: Annotated[int, Query(ge=1, le=100)] = 25, offset: Annotated[int, Query(ge=0)] = 0):
    with transaction() as cursor:
        cursor.execute(
            """
            SELECT id, sql, status, stats, truncated, error, created_at FROM platform_queries
            WHERE username = %s AND trino_user = %s ORDER BY created_at DESC LIMIT %s OFFSET %s
            """,
            (user.username, read_identity(user.role), limit, offset),
        )
        return cursor.fetchall()


@router.get("/{query_id}", response_model=QueryResult)
def get_query(query_id: str, user: SqlUser) -> Any:
    with transaction() as cursor:
        row = owned_query(cursor, query_id, user, lock=True)
        if row["status"] not in ACTIVE:
            return row
        client = TrinoClient(row["trino_user"])
        page = client.poll(row["next_uri"])
        values = page_values(page, row)
        next_uri = values[1]
        if values[5] and next_uri:
            client.cancel(next_uri)
        cursor.execute(
            f"""
            UPDATE platform_queries SET status=%s, next_uri=%s, columns=%s, rows=%s,
                                        stats=%s, truncated=%s, error=%s WHERE id=%s
            RETURNING {RETURNING}
            """,
            (*values, query_id),
        )
        return cursor.fetchone()


@router.delete("/{query_id}", response_model=QueryResult)
def cancel_query(query_id: str, user: SqlUser) -> Any:
    with transaction() as cursor:
        row = owned_query(cursor, query_id, user, lock=True)
        if row["status"] not in ACTIVE:
            return row
        TrinoClient(row["trino_user"]).cancel(row["next_uri"])
        cursor.execute(
            f"UPDATE platform_queries SET status = 'canceled', next_uri = NULL WHERE id = %s RETURNING {RETURNING}",
            (query_id,),
        )
        return cursor.fetchone()


def csv_cell(value: Any) -> Any:
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


@router.get("/{query_id}/csv")
def export_query(query_id: str, user: SqlUser) -> Response:
    with transaction() as cursor:
        result = owned_query(cursor, query_id, user)
    if result["status"] != "finished":
        raise HTTPException(409, "Wait for the query to finish before exporting.")
    limit = max(1, int(os.getenv("MAX_CSV_EXPORT_ROWS", "1000")))
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([csv_cell(column["name"]) for column in result["columns"]])
    writer.writerows([csv_cell(value) for value in row] for row in result["rows"][:limit])
    return Response(
        output.getvalue(), media_type="text/csv",
        headers={"Content-Disposition": 'attachment; filename="stratum-query.csv"'},
    )
