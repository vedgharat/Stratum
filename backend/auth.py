"""Password hashing and revocable, hashed bearer sessions."""

from __future__ import annotations

import hashlib
import hmac
import os
import secrets
from enum import Enum
from typing import Annotated
from uuid import uuid4

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from psycopg2.errors import UniqueViolation
from pydantic import BaseModel, Field, SecretStr

from backend.database import audit, transaction
from ingestion.config import secret_from_env

security = HTTPBearer(auto_error=False)


class Role(str, Enum):
    ADMIN = "admin"
    ENGINEER = "data_engineer"
    ANALYST = "data_analyst"
    VIEWER = "viewer"


class User(BaseModel):
    username: str
    role: Role


class Login(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: SecretStr = Field(min_length=1, max_length=256)


class NewUser(Login):
    username: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$")
    password: SecretStr = Field(min_length=12, max_length=256)
    role: Role


class Session(BaseModel):
    user: User
    token: str


class RoleChange(BaseModel):
    role: Role


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=32768, r=8, p=3, maxmem=64 * 1024**2)
    return f"{salt.hex()}:{digest.hex()}"


DUMMY_HASH = hash_password(secrets.token_hex(16))


def check_password(password: str, encoded: str) -> bool:
    salt = bytes.fromhex(encoded.split(":", 1)[0])
    return hmac.compare_digest(hash_password(password, salt), encoded)


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def seed_admin() -> None:
    name = os.getenv("STRATUM_ADMIN_USERNAME", "admin")
    with transaction() as cursor:
        cursor.execute("SELECT 1 FROM platform_users WHERE role = 'admin' LIMIT 1")
        if cursor.fetchone() is None:
            password = secret_from_env("STRATUM_ADMIN_PASSWORD")
            if len(password) < 12:
                raise RuntimeError("Set the bootstrap admin password to at least 12 characters and restart.")
            user = NewUser(username=name, password=password, role=Role.ADMIN)
            cursor.execute(
                "INSERT INTO platform_users (username, password_hash, role) VALUES (%s, %s, %s) "
                "ON CONFLICT (username) DO NOTHING",
                (user.username, hash_password(password), user.role.value),
            )


def login(data: Login, request: Request) -> Session:
    with transaction() as cursor:
        cursor.execute(
            "SELECT username, role, password_hash FROM platform_users WHERE username = %s FOR SHARE",
            (data.username,),
        )
        row = cursor.fetchone()
        if not check_password(data.password.get_secret_value(), row["password_hash"] if row else DUMMY_HASH) or not row:
            raise HTTPException(401, "Invalid username or password.")
        token = secrets.token_urlsafe(32)
        cursor.execute("DELETE FROM platform_sessions WHERE expires_at <= now()")
        cursor.execute(
            "INSERT INTO platform_sessions (token_hash, username, expires_at) VALUES (%s, %s, now() + interval '8 hours')",
            (token_hash(token), data.username),
        )
        audit(cursor, data.username, "login", data.username, request.state.correlation_id)
    return Session(user=User.model_validate(row), token=token)


def rotate_admin_password(username: str, password: str) -> None:
    if not 12 <= len(password) <= 256:
        raise ValueError("The new password must have 12 to 256 characters.")
    with transaction() as cursor:
        cursor.execute(
            "SELECT password_hash FROM platform_users WHERE username = %s AND role = 'admin' FOR UPDATE",
            (username,),
        )
        row = cursor.fetchone()
        if row is None:
            raise ValueError("The administrator does not exist.")
        if check_password(password, row["password_hash"]):
            raise ValueError("Choose a different password.")
        cursor.execute(
            "UPDATE platform_users SET password_hash = %s WHERE username = %s",
            (hash_password(password), username),
        )
        cursor.execute("DELETE FROM platform_sessions WHERE username = %s", (username,))
        audit(cursor, username, "rotate_admin_password", username, uuid4().hex)


def current_user(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(security)],
) -> User:
    if credentials is None or len(credentials.credentials) != 43:
        raise HTTPException(401, "Sign in to continue.", headers={"WWW-Authenticate": "Bearer"})
    with transaction() as cursor:
        cursor.execute(
            """
            SELECT u.username, u.role FROM platform_sessions s JOIN platform_users u USING (username)
            WHERE s.token_hash = %s AND s.expires_at > now()
            """,
            (token_hash(credentials.credentials),),
        )
        row = cursor.fetchone()
    if not row:
        raise HTTPException(401, "The session has expired.", headers={"WWW-Authenticate": "Bearer"})
    return User.model_validate(row)


def require_roles(*roles: Role):
    def check(user: Annotated[User, Depends(current_user)]) -> User:
        if user.role not in roles:
            raise HTTPException(403, "Your role cannot perform this operation.")
        return user
    return check


def logout(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(security)]) -> None:
    if credentials and len(credentials.credentials) == 43:
        with transaction() as cursor:
            cursor.execute("DELETE FROM platform_sessions WHERE token_hash = %s", (token_hash(credentials.credentials),))


def create_user(data: NewUser, actor: User, request: Request) -> User:
    encoded = hash_password(data.password.get_secret_value())
    try:
        with transaction() as cursor:
            cursor.execute(
                "INSERT INTO platform_users (username, password_hash, role) VALUES (%s, %s, %s)",
                (data.username, encoded, data.role.value),
            )
            audit(cursor, actor.username, "create_user", data.username, request.state.correlation_id)
    except UniqueViolation as exc:
        raise HTTPException(409, "This username is already in use.") from exc
    return User(username=data.username, role=data.role)


def change_role(username: str, role: Role, actor: User, request: Request) -> User:
    if username == actor.username:
        raise HTTPException(409, "Have another administrator change your role.")
    with transaction() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext('stratum:user-roles'))")
        cursor.execute("SELECT role FROM platform_users WHERE username = %s", (actor.username,))
        if cursor.fetchone()["role"] != Role.ADMIN.value:
            raise HTTPException(403, "You are no longer an administrator.")
        cursor.execute(
            "UPDATE platform_users SET role = %s WHERE username = %s RETURNING username, role",
            (role.value, username),
        )
        row = cursor.fetchone()
        if not row:
            raise HTTPException(404, "User does not exist.")
        cursor.execute("DELETE FROM platform_sessions WHERE username = %s", (username,))
        audit(cursor, actor.username, "change_role", username, request.state.correlation_id)
    return User.model_validate(row)
