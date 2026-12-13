"""Log-Based CDC Producer: streams Postgres WAL/changelog rows into Redpanda."""

from __future__ import annotations

import json
import psycopg
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


def ensure_topic(bootstrap: str, topic: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="lab12-cdc-admin")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=2, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def stream_cdc_since(dsn: str, bootstrap: str, topic: str, last_lsn: int = 0) -> tuple[int, int]:
    ensure_topic(bootstrap, topic)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    sent = 0
    max_lsn = last_lsn
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT lsn, op, row_id, payload, captured_at FROM cdc_changelog WHERE lsn > %s ORDER BY lsn",
                (last_lsn,),
            )
            for lsn, op, row_id, payload, captured_at in cur.fetchall():
                event = {
                    "lsn": lsn,
                    "op": op,
                    "row_id": row_id,
                    "payload": payload,
                    "captured_at": captured_at.isoformat(),
                }
                producer.send(topic, key=row_id, value=event)
                max_lsn = lsn
                sent += 1
    producer.flush()
    producer.close()
    return sent, max_lsn
