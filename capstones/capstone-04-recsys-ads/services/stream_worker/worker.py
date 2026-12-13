"""Redpanda skew-salted engagement stream aggregator."""

from __future__ import annotations

import json
import os
import time

import redis
from kafka import KafkaConsumer

REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
EVENT_TOPIC = os.getenv("EVENT_TOPIC", "feed.events")


def main() -> None:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    consumer: KafkaConsumer | None = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                EVENT_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="capstone4-stream-worker",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
        except Exception:
            time.sleep(1.0)

    print("Stream worker ready; consuming salted feed.events...")
    while True:
        try:
            for msg in consumer:
                ev = msg.value
                salted_key = ev["salted_key"]
                r.incr(f"agg:views:{salted_key}")
        except Exception:
            time.sleep(0.3)


if __name__ == "__main__":
    main()
