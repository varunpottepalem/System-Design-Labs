"""Production Users Microservice: DB-per-Service, JWT Minting, Heartbeat Registry & Trace Logs."""

from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import jwt
import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, Response
from psycopg.errors import UniqueViolation
from pydantic import BaseModel

from service.db import init_schema
from shared.discovery import HeartbeatRegistrar
from shared.logging_utils import get_logger, set_trace_id

SERVICE_NAME = os.getenv("SERVICE_NAME", "users")
INSTANCE_ID = os.getenv("INSTANCE_ID", "users-1")
INSTANCE_URL = os.getenv("INSTANCE_URL", "http://users:8001")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "dev-secret")

logger = get_logger(SERVICE_NAME)


class CreateUserReq(BaseModel):
    email: str
    name: str


class TokenReq(BaseModel):
    email: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await psycopg.AsyncConnection.connect(POSTGRES_DSN, autocommit=True)
    await init_schema(app.state.db)
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.registrar = HeartbeatRegistrar(app.state.redis, SERVICE_NAME, INSTANCE_ID, INSTANCE_URL)
    await app.state.registrar.start()
    logger.info("Users service started", extra={"extra_fields": {"instance_id": INSTANCE_ID}})
    try:
        yield
    finally:
        await app.state.registrar.stop()
        await app.state.redis.aclose()
        await app.state.db.close()
        logger.info("Users service stopped gracefully")


app = FastAPI(title="Users Service", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "instance_id": INSTANCE_ID}


@app.get("/health/ready")
async def health_ready() -> dict[str, str]:
    async with app.state.db.cursor() as cur:
        await cur.execute("SELECT 1")
    await app.state.redis.ping()
    return {"status": "ready", "instance_id": INSTANCE_ID}


@app.post("/users", status_code=201)
async def create_user(req: CreateUserReq) -> dict[str, Any]:
    user_id = f"u-{uuid.uuid4().hex[:10]}"
    try:
        async with app.state.db.cursor() as cur:
            await cur.execute(
                "INSERT INTO users (id, email, name) VALUES (%s, %s, %s) RETURNING id, email, name, created_at",
                (user_id, req.email, req.name),
            )
            row = await cur.fetchone()
    except UniqueViolation as exc:
        raise HTTPException(status_code=409, detail="Email already registered") from exc
    logger.info("User created", extra={"extra_fields": {"user_id": user_id}})
    return {"id": row[0], "email": row[1], "name": row[2], "created_at": row[3].isoformat()}


@app.get("/users/{user_id}")
async def get_user(user_id: str) -> dict[str, Any]:
    async with app.state.db.cursor() as cur:
        await cur.execute("SELECT id, email, name, created_at FROM users WHERE id = %s", (user_id,))
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="User not found")
    return {"id": row[0], "email": row[1], "name": row[2], "created_at": row[3].isoformat()}


@app.post("/auth/token")
async def issue_token(req: TokenReq) -> dict[str, str]:
    async with app.state.db.cursor() as cur:
        await cur.execute("SELECT id, email FROM users WHERE email = %s", (req.email,))
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="User not found")
    now = datetime.now(timezone.utc)
    token = jwt.encode(
        {"sub": row[0], "email": row[1], "iat": now, "exp": now + timedelta(hours=1)},
        JWT_SECRET,
        algorithm="HS256",
    )
    return {"access_token": token, "token_type": "bearer"}
