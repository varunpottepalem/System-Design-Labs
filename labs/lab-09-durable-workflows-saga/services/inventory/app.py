"""Production Inventory Microservice: Idempotent Reserve & Compensating Release."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from shared.logging_utils import get_logger, set_trace_id

DSN = os.getenv("POSTGRES_DSN", "")
logger = get_logger("inventory")


class ReserveReq(BaseModel):
    order_id: str
    sku: str
    qty: int


class ReleaseReq(BaseModel):
    order_id: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS stock (
                    sku TEXT PRIMARY KEY,
                    available INT NOT NULL CHECK (available >= 0)
                );
                CREATE TABLE IF NOT EXISTS reservations (
                    order_id TEXT PRIMARY KEY,
                    sku TEXT NOT NULL,
                    qty INT NOT NULL,
                    status TEXT NOT NULL
                );
                INSERT INTO stock (sku, available) VALUES ('laptop-pro', 100)
                ON CONFLICT (sku) DO NOTHING;
                """
            )
    logger.info("Inventory service started")
    try:
        yield
    finally:
        logger.info("Inventory service stopped gracefully")


app = FastAPI(title="Lab 9 Inventory Service", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "inventory"}


@app.get("/health/ready")
def health_ready() -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    return {"status": "ready", "service": "inventory"}


@app.get("/inventory/{sku}")
def get_stock(sku: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT sku, available FROM stock WHERE sku = %s", (sku,))
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="SKU not found")
    return {"sku": row[0], "available": row[1]}


@app.post("/inventory/reserve")
def reserve_stock(req: ReserveReq) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM reservations WHERE order_id = %s FOR UPDATE", (req.order_id,))
            existing = cur.fetchone()
            if existing is not None:
                conn.commit()
                return {"order_id": req.order_id, "status": existing[0], "idempotent_replay": True}

            cur.execute(
                "UPDATE stock SET available = available - %s WHERE sku = %s AND available >= %s",
                (req.qty, req.sku, req.qty),
            )
            if cur.rowcount == 0:
                conn.rollback()
                raise HTTPException(status_code=409, detail="Insufficient inventory")

            cur.execute(
                "INSERT INTO reservations (order_id, sku, qty, status) VALUES (%s, %s, %s, 'RESERVED')",
                (req.order_id, req.sku, req.qty),
            )
        conn.commit()
    logger.info("Stock reserved", extra={"extra_fields": {"order_id": req.order_id, "sku": req.sku, "qty": req.qty}})
    return {"order_id": req.order_id, "status": "RESERVED", "idempotent_replay": False}


@app.post("/inventory/release")
def release_stock(req: ReleaseReq) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT sku, qty, status FROM reservations WHERE order_id = %s FOR UPDATE", (req.order_id,))
            row = cur.fetchone()
            if row is None or row[2] == "RELEASED":
                conn.commit()
                return {"order_id": req.order_id, "status": "RELEASED", "idempotent_replay": True}

            sku, qty, _ = row
            cur.execute("UPDATE stock SET available = available + %s WHERE sku = %s", (qty, sku))
            cur.execute("UPDATE reservations SET status = 'RELEASED' WHERE order_id = %s", (req.order_id,))
        conn.commit()
    logger.info("Stock released (compensated)", extra={"extra_fields": {"order_id": req.order_id, "sku": sku, "qty": qty}})
    return {"order_id": req.order_id, "status": "RELEASED", "idempotent_replay": False}
