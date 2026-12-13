"""Production Payments Microservice: Idempotent Charge Ledger."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from shared.logging_utils import get_logger, set_trace_id

DSN = os.getenv("POSTGRES_DSN", "")
logger = get_logger("payments")


class ChargeReq(BaseModel):
    order_id: str
    user_id: str
    amount_cents: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    user_id TEXT PRIMARY KEY,
                    balance_cents INT NOT NULL CHECK (balance_cents >= 0)
                );
                CREATE TABLE IF NOT EXISTS charges (
                    order_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    amount_cents INT NOT NULL,
                    status TEXT NOT NULL
                );
                INSERT INTO accounts (user_id, balance_cents)
                VALUES ('u-rich', 100000), ('u-broke', 500)
                ON CONFLICT (user_id) DO NOTHING;
                """
            )
    logger.info("Payments service started")
    try:
        yield
    finally:
        logger.info("Payments service stopped gracefully")


app = FastAPI(title="Lab 9 Payments Service", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "payments"}


@app.get("/health/ready")
def health_ready() -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    return {"status": "ready", "service": "payments"}


@app.get("/payments/accounts/{user_id}")
def get_account(user_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT user_id, balance_cents FROM accounts WHERE user_id = %s", (user_id,))
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Account not found")
    return {"user_id": row[0], "balance_cents": row[1]}


@app.post("/payments/charge")
def charge_account(req: ChargeReq) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM charges WHERE order_id = %s FOR UPDATE", (req.order_id,))
            existing = cur.fetchone()
            if existing is not None:
                conn.commit()
                return {"order_id": req.order_id, "status": existing[0], "idempotent_replay": True}

            cur.execute(
                "UPDATE accounts SET balance_cents = balance_cents - %s WHERE user_id = %s AND balance_cents >= %s",
                (req.amount_cents, req.user_id, req.amount_cents),
            )
            if cur.rowcount == 0:
                conn.rollback()
                raise HTTPException(status_code=402, detail="Insufficient funds")

            cur.execute(
                "INSERT INTO charges (order_id, user_id, amount_cents, status) VALUES (%s, %s, %s, 'CHARGED')",
                (req.order_id, req.user_id, req.amount_cents),
            )
        conn.commit()
    logger.info("Payment charged", extra={"extra_fields": {"order_id": req.order_id, "amount_cents": req.amount_cents}})
    return {"order_id": req.order_id, "status": "CHARGED", "idempotent_replay": False}
