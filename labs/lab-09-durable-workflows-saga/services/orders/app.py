"""Production Orders Microservice + Transactional Outbox & Redpanda Relay."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException, Request, Response
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pydantic import BaseModel

from shared.logging_utils import get_logger, get_trace_id, set_trace_id

DSN = os.getenv("POSTGRES_DSN", "")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = "order-events"

logger = get_logger("orders")


class CreateOrderReq(BaseModel):
    user_id: str
    sku: str
    qty: int
    amount_cents: int


def _ensure_topic() -> None:
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="orders-admin")
        try:
            admin.create_topics([NewTopic(name=TOPIC, num_partitions=2, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()
    except Exception as exc:
        logger.warning("Topic creation deferred", extra={"extra_fields": {"err": str(exc)}})


def _relay_batch_sync(producer_box: dict[str, KafkaProducer | None]) -> int:
    """Claim unpublished outbox rows with SKIP LOCKED, publish to Redpanda, then mark published."""
    published = 0
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, aggregate_id, event_type, payload
                FROM outbox_events
                WHERE published_at IS NULL
                ORDER BY id
                LIMIT 20
                FOR UPDATE SKIP LOCKED
                """
            )
            rows = cur.fetchall()
            if not rows:
                return 0

            if producer_box["producer"] is None:
                _ensure_topic()
                producer_box["producer"] = KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8"),
                    request_timeout_ms=2000,
                    max_block_ms=2000,
                )

            producer = producer_box["producer"]
            for row_id, agg_id, ev_type, payload in rows:
                msg = {"event_id": row_id, "event_type": ev_type, **payload}
                fut = producer.send(TOPIC, key=agg_id, value=msg)
                fut.get(timeout=2.0)  # Wait for broker ack before marking published!
                cur.execute("UPDATE outbox_events SET published_at = NOW() WHERE id = %s", (row_id,))
                published += 1
        conn.commit()
    return published


async def _outbox_relay_loop(app: FastAPI) -> None:
    producer_box: dict[str, KafkaProducer | None] = {"producer": None}
    try:
        while True:
            try:
                count = await asyncio.to_thread(_relay_batch_sync, producer_box)
                if count > 0:
                    logger.info("Outbox relay published events", extra={"extra_fields": {"count": count}})
            except Exception as exc:
                # Broker outage: discard broken producer so next tick reconnects cleanly; rows remain unpublished!
                if producer_box["producer"] is not None:
                    with contextlib.suppress(Exception):
                        producer_box["producer"].close(timeout=0.5)
                    producer_box["producer"] = None
                logger.warning("Outbox relay deferred (broker unavailable)", extra={"extra_fields": {"err": str(exc)}})
            await asyncio.sleep(0.2)
    finally:
        if producer_box["producer"] is not None:
            with contextlib.suppress(Exception):
                producer_box["producer"].close(timeout=1.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    sku TEXT NOT NULL,
                    qty INT NOT NULL,
                    amount_cents INT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                CREATE TABLE IF NOT EXISTS outbox_events (
                    id BIGSERIAL PRIMARY KEY,
                    aggregate_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    published_at TIMESTAMPTZ
                );
                CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
                ON outbox_events (id) WHERE published_at IS NULL;
                """
            )
    _ensure_topic()
    relay_task = asyncio.create_task(_outbox_relay_loop(app))
    logger.info("Orders service + Outbox relay started")
    try:
        yield
    finally:
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task
        logger.info("Orders service stopped gracefully")


app = FastAPI(title="Lab 9 Orders + Outbox Service", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "orders"}


@app.get("/health/ready")
def health_ready() -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    return {"status": "ready", "service": "orders"}


@app.post("/orders", status_code=201)
def create_order(req: CreateOrderReq) -> dict[str, Any]:
    order_id = f"ord-{uuid.uuid4().hex[:10]}"
    trace_id = get_trace_id()
    event_payload = {
        "order_id": order_id,
        "user_id": req.user_id,
        "sku": req.sku,
        "qty": req.qty,
        "amount_cents": req.amount_cents,
        "trace_id": trace_id,
    }
    # SINGLE ATOMIC SQL TRANSACTION: order + outbox event (zero dual-write gap!)
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO orders (id, user_id, sku, qty, amount_cents, status)
                VALUES (%s, %s, %s, %s, %s, 'PENDING')
                """,
                (order_id, req.user_id, req.sku, req.qty, req.amount_cents),
            )
            cur.execute(
                """
                INSERT INTO outbox_events (aggregate_id, event_type, payload)
                VALUES (%s, 'OrderCreated', %s)
                """,
                (order_id, json.dumps(event_payload)),
            )
        conn.commit()
    logger.info("Order + Outbox committed atomically", extra={"extra_fields": {"order_id": order_id}})
    return {"id": order_id, "status": "PENDING", **req.model_dump()}


@app.get("/orders/{order_id}")
def get_order(order_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, user_id, sku, qty, amount_cents, status FROM orders WHERE id = %s",
                (order_id,),
            )
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return {
        "id": row[0],
        "user_id": row[1],
        "sku": row[2],
        "qty": row[3],
        "amount_cents": row[4],
        "status": row[5],
    }


@app.get("/orders/{order_id}/outbox")
def get_order_outbox(order_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, event_type, published_at FROM outbox_events WHERE aggregate_id = %s ORDER BY id DESC LIMIT 1",
                (order_id,),
            )
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Outbox entry not found")
    return {"outbox_id": row[0], "event_type": row[1], "published_at": row[2].isoformat() if row[2] else None}


@app.post("/orders/{order_id}/confirm")
def confirm_order(order_id: str) -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE orders SET status = 'CONFIRMED' WHERE id = %s AND status != 'CANCELLED'", (order_id,))
        conn.commit()
    return {"order_id": order_id, "status": "CONFIRMED"}


@app.post("/orders/{order_id}/cancel")
def cancel_order(order_id: str) -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE orders SET status = 'CANCELLED' WHERE id = %s", (order_id,))
        conn.commit()
    return {"order_id": order_id, "status": "CANCELLED"}
