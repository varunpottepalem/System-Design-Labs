"""Transactional Outbox Relay publishing committed transfers to Redpanda."""

from __future__ import annotations

import json
import os
import time

import psycopg
from kafka import KafkaProducer

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def main() -> None:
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
                    producer.send(topic, value=dict(payload)).get(timeout=5.0)
                    conn.execute("UPDATE outbox_events SET published = TRUE WHERE event_id = %s;", (event_id,))
                conn.commit()
        except Exception:
            time.sleep(0.3)


if __name__ == "__main__":
    main()
