"""Transactional Outbox Relay publishing committed transfers to Redpanda."""

from __future__ import annotations

import json
import os
import time

import psycopg
from kafka import KafkaProducer
from opentelemetry.trace import SpanKind

from shared.observability import EVENTS_PROCESSED, extract_trace_context, inject_trace_carrier, start_worker_observability

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def main() -> None:
    tracer, logger = start_worker_observability("outbox-relay", metrics_port=9100)
    producer: KafkaProducer | None = None
    while producer is None:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                retries=3,
            )
        except Exception:
            time.sleep(1.0)

    print("Outbox relay started; polling outbox_events...")
    while True:
        try:
            with psycopg.connect(POSTGRES_DSN, autocommit=False) as conn:
                rows = conn.execute(
                    """
                    SELECT event_id, topic, payload
                    FROM outbox_events
                    WHERE published = FALSE
                    ORDER BY created_at ASC
                    LIMIT 50
                    FOR UPDATE SKIP LOCKED;
                    """
                ).fetchall()

                if not rows:
                    conn.rollback()
                    time.sleep(0.15)
                    continue

                for event_id, topic, payload in rows:
                    ev_dict = dict(payload)
                    parent_ctx = extract_trace_context(ev_dict)
                    with tracer.start_as_current_span("relay_outbox_event", context=parent_ctx, kind=SpanKind.PRODUCER) as span:
                        span.set_attribute("event_id", event_id)
                        forwarded = inject_trace_carrier(ev_dict)
                        producer.send(topic, value=forwarded).get(timeout=5.0)
                        conn.execute("UPDATE outbox_events SET published = TRUE WHERE event_id = %s;", (event_id,))
                        EVENTS_PROCESSED.labels(service="outbox-relay", topic=topic, status="published").inc()
                        logger.info("Relayed outbox event", extra={"extra_fields": {"event_id": event_id}})
                conn.commit()
        except Exception:
            time.sleep(0.3)


if __name__ == "__main__":
    main()
