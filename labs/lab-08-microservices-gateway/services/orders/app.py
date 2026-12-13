"""Production Orders Microservice: Replicated Stateless Workers + Isolated orders_db."""

from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager
from typing import Any

import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI, Header, Query, Request, Response
from pydantic import BaseModel

from service.db import init_schema
from shared.discovery import HeartbeatRegistrar
from shared.logging_utils import get_logger, set_trace_id

SERVICE_NAME = os.getenv("SERVICE_NAME", "orders")
INSTANCE_ID = os.getenv("INSTANCE_ID", "orders-1")
INSTANCE_URL = os.getenv("INSTANCE_URL", "http://orders-1:8002")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

logger = get_logger(f"{SERVICE_NAME}:{INSTANCE_ID}")


class CreateOrderReq(BaseModel):
    item: str
    amount_cents: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await psycopg.AsyncConnection.connect(POSTGRES_DSN, autocommit=True)
    await init_schema(app.state.db)
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.registrar = HeartbeatRegistrar(app.state.redis, SERVICE_NAME, INSTANCE_ID, INSTANCE_URL)
    await app.state.registrar.start()
    logger.info("Orders instance started", extra={"extra_fields": {"instance_id": INSTANCE_ID}})
    try:
        yield
    finally:
        await app.state.registrar.stop()
        await app.state.redis.aclose()
        await app.state.db.close()
        logger.info("Orders instance stopped gracefully", extra={"extra_fields": {"instance_id": INSTANCE_ID}})


app = FastAPI(title="Orders Service", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    response.headers["X-Instance-Id"] = INSTANCE_ID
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


@app.post("/orders", status_code=201)
async def create_order(req: CreateOrderReq, x_user_id: str = Header(...)) -> dict[str, Any]:
    order_id = f"ord-{uuid.uuid4().hex[:10]}"
    async with app.state.db.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO orders (id, user_id, item, amount_cents)
            VALUES (%s, %s, %s, %s)
            RETURNING id, user_id, item, amount_cents, created_at
            """,
            (order_id, x_user_id, req.item, req.amount_cents),
        )
        row = await cur.fetchone()
    logger.info("Order created", extra={"extra_fields": {"order_id": order_id, "user_id": x_user_id}})
    return {
        "id": row[0],
        "user_id": row[1],
        "item": row[2],
        "amount_cents": row[3],
        "created_at": row[4].isoformat(),
        "served_by": INSTANCE_ID,
    }


@app.get("/orders")
async def list_orders(user_id: str = Query(...)) -> dict[str, Any]:
    async with app.state.db.cursor() as cur:
        await cur.execute(
            "SELECT id, user_id, item, amount_cents, created_at FROM orders WHERE user_id = %s ORDER BY created_at",
            (user_id,),
        )
        rows = await cur.fetchall()
    logger.info("Orders listed", extra={"extra_fields": {"user_id": user_id, "count": len(rows)}})
    return {
        "served_by": INSTANCE_ID,
        "orders": [
            {
                "id": r[0],
                "user_id": r[1],
                "item": r[2],
                "amount_cents": r[3],
                "created_at": r[4].isoformat(),
            }
            for r in rows
        ],
    }
