"""Production Saga Orchestrator: Partitioned Log Consumer + Durable State Machine + Compensation."""

from __future__ import annotations

import json
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
import psycopg
from fastapi import FastAPI, HTTPException
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from shared.logging_utils import get_logger, set_trace_id

DSN = os.getenv("POSTGRES_DSN", "")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
ORDERS_URL = os.getenv("ORDERS_URL", "http://orders:8001")
INVENTORY_URL = os.getenv("INVENTORY_URL", "http://inventory:8002")
PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8003")
TOPIC = "order-events"

logger = get_logger("orchestrator")
stop_event = threading.Event()


def _upsert_saga(order_id: str, state: str, ev: dict[str, Any], error: str | None = None) -> None:
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO saga_instances (order_id, state, sku, qty, user_id, amount_cents, error, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (order_id) DO UPDATE
                SET state = EXCLUDED.state, error = EXCLUDED.error, updated_at = NOW()
                """,
                (order_id, state, ev["sku"], ev["qty"], ev["user_id"], ev["amount_cents"], error),
            )


def drive_saga(ev: dict[str, Any], client: httpx.Client) -> None:
    order_id = ev["order_id"]
    trace_id = set_trace_id(ev.get("trace_id"))
    headers = {"X-Trace-Id": trace_id}
    _upsert_saga(order_id, "STARTED", ev)

    # Step 1: Reserve Inventory
    r_inv = client.post(
        f"{INVENTORY_URL}/inventory/reserve",
        json={"order_id": order_id, "sku": ev["sku"], "qty": ev["qty"]},
        headers=headers,
    )
    if r_inv.status_code >= 400:
        _upsert_saga(order_id, "COMPENSATING", ev, error=r_inv.text)
        client.post(f"{ORDERS_URL}/orders/{order_id}/cancel", headers=headers).raise_for_status()
        _upsert_saga(order_id, "FAILED_COMPENSATED", ev, error=r_inv.text)
        return

    _upsert_saga(order_id, "INVENTORY_RESERVED", ev)

    # Step 2: Charge Payment
    r_pay = client.post(
        f"{PAYMENTS_URL}/payments/charge",
        json={"order_id": order_id, "user_id": ev["user_id"], "amount_cents": ev["amount_cents"]},
        headers=headers,
    )
    if r_pay.status_code >= 400:
        logger.warning("Payment failed, compensating Saga", extra={"extra_fields": {"order_id": order_id}})
        _upsert_saga(order_id, "COMPENSATING", ev, error=r_pay.text)
        client.post(f"{INVENTORY_URL}/inventory/release", json={"order_id": order_id}, headers=headers).raise_for_status()
        client.post(f"{ORDERS_URL}/orders/{order_id}/cancel", headers=headers).raise_for_status()
        _upsert_saga(order_id, "FAILED_COMPENSATED", ev, error=r_pay.text)
        return

    # Step 3: Confirm Order
    client.post(f"{ORDERS_URL}/orders/{order_id}/confirm", headers=headers).raise_for_status()
    _upsert_saga(order_id, "COMPLETED", ev)
    logger.info("Saga COMPLETED", extra={"extra_fields": {"order_id": order_id}})


def _consumer_loop() -> None:
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="orchestrator-admin")
        try:
            admin.create_topics([NewTopic(name=TOPIC, num_partitions=2, replication_factor=1)])
        except TopicAlreadyExistsError:
            pass
        finally:
            admin.close()
    except Exception:
        pass

    with httpx.Client(timeout=3.0) as client:
        while not stop_event.is_set():
            try:
                consumer = KafkaConsumer(
                    TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    group_id="saga-orchestrator",
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                    consumer_timeout_ms=1000,
                    value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                )
                while not stop_event.is_set():
                    for msg in consumer:
                        if stop_event.is_set():
                            break
                        if msg.value.get("event_type") == "OrderCreated":
                            drive_saga(msg.value, client)
                        consumer.commit()
                consumer.close()
            except Exception as exc:
                logger.warning("Saga consumer reconnecting", extra={"extra_fields": {"err": str(exc)}})
                time.sleep(0.5)


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS saga_instances (
                    order_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    sku TEXT NOT NULL,
                    qty INT NOT NULL,
                    user_id TEXT NOT NULL,
                    amount_cents INT NOT NULL,
                    error TEXT,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
    stop_event.clear()
    thread = threading.Thread(target=_consumer_loop, daemon=True)
    thread.start()
    logger.info("Saga orchestrator started")
    try:
        yield
    finally:
        stop_event.set()
        thread.join(timeout=3.0)
        logger.info("Saga orchestrator stopped gracefully")


app = FastAPI(title="Lab 9 Saga Orchestrator", lifespan=lifespan)


@app.get("/health/live")
def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "orchestrator"}


@app.get("/health/ready")
def health_ready() -> dict[str, str]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    return {"status": "ready", "service": "orchestrator"}


@app.get("/sagas/{order_id}")
def get_saga(order_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT order_id, state, sku, qty, user_id, amount_cents, error FROM saga_instances WHERE order_id = %s",
                (order_id,),
            )
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Saga not found")
    return {
        "order_id": row[0],
        "state": row[1],
        "sku": row[2],
        "qty": row[3],
        "user_id": row[4],
        "amount_cents": row[5],
        "error": row[6],
    }
