"""Redpanda-backed Queue Write-Smoothing (burst absorption -> steady DB drain)."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError


@dataclass(frozen=True)
class SmoothingReport:
    burst_sent: int
    ingest_ms: float
    ingest_rate_per_sec: float
    drained: int
    drain_ms: float
    drain_rate_per_sec: float


def ensure_topic(bootstrap: str, topic: str, partitions: int = 3) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="lab02-admin")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def run_write_smoothing_demo(bootstrap: str, total_events: int = 600, db_batch_size: int = 100, db_batch_delay_ms: float = 40.0) -> SmoothingReport:
    topic = f"write-burst-{int(time.time())}"
    ensure_topic(bootstrap, topic, partitions=3)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=5,
    )

    t_ingest_start = time.perf_counter()
    for i in range(total_events):
        key = f"user_{i % 50}"
        producer.send(topic, key=key, value={"seq": i, "key": key, "amount": i * 10})
    producer.flush()
    producer.close()
    ingest_ms = (time.perf_counter() - t_ingest_start) * 1000.0

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=f"db-writer-{int(time.time())}",
        auto_offset_reset="earliest",
        consumer_timeout_ms=1500,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    t_drain_start = time.perf_counter()
    drained = 0
    batch: list[dict] = []
    for msg in consumer:
        batch.append(msg.value)
        if len(batch) >= db_batch_size:
            time.sleep(db_batch_delay_ms / 1000.0)  # Steady controlled DB batch write
            drained += len(batch)
            batch.clear()
        if drained + len(batch) >= total_events:
            break
    if batch:
        time.sleep(db_batch_delay_ms / 1000.0)
        drained += len(batch)
    consumer.close()
    drain_ms = (time.perf_counter() - t_drain_start) * 1000.0

    return SmoothingReport(
        burst_sent=total_events,
        ingest_ms=round(ingest_ms, 1),
        ingest_rate_per_sec=round(total_events / (ingest_ms / 1000.0), 1),
        drained=drained,
        drain_ms=round(drain_ms, 1),
        drain_rate_per_sec=round(drained / (drain_ms / 1000.0), 1),
    )
