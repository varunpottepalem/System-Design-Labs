"""Settlement Worker (with Compensating Saga) + Delayed Chargeback Online Trainer."""

from __future__ import annotations

import json
import os
import threading
import time

import psycopg
import redis
from kafka import KafkaConsumer
from opentelemetry.trace import SpanKind

from services.payment_gateway.fraud_ml import FraudScorer
from shared.observability import EVENTS_PROCESSED, extract_trace_context, start_worker_observability

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def _compensate_transfer(conn: psycopg.Connection, tx_id: str, from_acc: str, to_acc: str, amount: int) -> None:
    """Reverse initial ledger entries idempotently when downstream clearing fails."""
    # Re-credit sender and debit receiver inside single ACID transaction
    conn.execute(
        "UPDATE accounts SET balance_cents = balance_cents + %s, version = version + 1 WHERE account_id = %s;",
        (amount, from_acc),
    )
    conn.execute(
        "UPDATE accounts SET balance_cents = balance_cents - %s, version = version + 1 WHERE account_id = %s;",
        (amount, to_acc),
    )
    conn.execute(
        "INSERT INTO ledger_entries (tx_id, account_id, delta_cents, kind) VALUES (%s, %s, %s, 'COMPENSATION');",
        (tx_id, from_acc, amount),
    )
    conn.execute(
        "INSERT INTO ledger_entries (tx_id, account_id, delta_cents, kind) VALUES (%s, %s, %s, 'COMPENSATION');",
        (tx_id, to_acc, -amount),
    )
    conn.execute("UPDATE transfers SET status = 'COMPENSATED' WHERE tx_id = %s;", (tx_id,))


def _run_chargeback_trainer() -> None:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    scorer = FraudScorer()
    consumer: KafkaConsumer | None = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                "fraud.chargebacks",
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="capstone3-fraud-trainer",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
        except Exception:
            time.sleep(1.0)

    while True:
        try:
            for msg in consumer:
                ev = msg.value
                tx_id = ev["tx_id"]
                label = int(ev.get("label", 1))
                cached = r.get(f"pred:{tx_id}")
                feats = json.loads(cached)["features"] if cached else [2.0, 1.0, 1.0]
                scorer.online_update(feats, label=label)
                r.incr("fraud:online_updates")
        except Exception:
            time.sleep(0.3)


def main() -> None:
    tracer, logger = start_worker_observability("settlement-worker", metrics_port=9100)
    threading.Thread(target=_run_chargeback_trainer, daemon=True).start()

    consumer: KafkaConsumer | None = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                "payment.authorized",
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="capstone3-settlement-worker",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
        except Exception:
            time.sleep(1.0)

    print("Settlement + Saga worker ready; consuming payment.authorized...")
    while True:
        try:
            for msg in consumer:
                ev = msg.value
                parent_ctx = extract_trace_context(ev)
                with tracer.start_as_current_span("settle_or_compensate", context=parent_ctx, kind=SpanKind.CONSUMER) as span:
                    tx_id = ev["tx_id"]
                    span.set_attribute("tx_id", tx_id)
                    with psycopg.connect(POSTGRES_DSN, autocommit=False) as conn:
                        row = conn.execute(
                            "SELECT status, from_account, to_account, amount_cents, clearing_mode FROM transfers WHERE tx_id = %s FOR UPDATE;",
                            (tx_id,),
                        ).fetchone()
                        if not row:
                            conn.rollback()
                            consumer.commit()
                            continue
                        cur_status, src, dst, amt, mode = row
                        if cur_status != "AUTHORIZED":
                            conn.rollback()
                            consumer.commit()
                            continue

                        if mode == "FAIL_CLEAR":
                            _compensate_transfer(conn, tx_id, src, dst, int(amt))
                            EVENTS_PROCESSED.labels(service="settlement-worker", topic="payment.authorized", status="compensated").inc()
                        else:
                            conn.execute("UPDATE transfers SET status = 'SETTLED' WHERE tx_id = %s;", (tx_id,))
                            EVENTS_PROCESSED.labels(service="settlement-worker", topic="payment.authorized", status="settled").inc()
                        conn.commit()
                    logger.info("Settlement processed", extra={"extra_fields": {"tx_id": tx_id, "mode": mode}})
                    consumer.commit()
        except Exception:
            time.sleep(0.3)


if __name__ == "__main__":
    main()
