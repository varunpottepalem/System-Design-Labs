"""Redpanda consumer updating Redis HLL, Count-Min Sketch, Country Top-K & DuckDB/Parquet."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import redis
from kafka import KafkaConsumer
from opentelemetry.trace import SpanKind

from services.analytics_worker.cms import CountMinSketch
from shared.observability import EVENTS_PROCESSED, extract_trace_context, start_worker_observability

REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
CLICK_TOPIC = os.getenv("CLICK_TOPIC", "url.clicks")
PARQUET_DIR = Path(os.getenv("PARQUET_DIR", "/tmp/analytics_parquet"))


def main() -> None:
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    tracer, logger = start_worker_observability("analytics-worker", metrics_port=9100)
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    cms = CountMinSketch(width=512, depth=4, seed=42)

    consumer: KafkaConsumer | None = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                CLICK_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="capstone1-analytics-worker",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
        except Exception:
            time.sleep(1.0)

    print("Analytics worker connected to Redpanda; streaming click events...")
    batch_rows: list[dict] = []
    batch_idx = 0

    while True:
        try:
            for msg in consumer:
                ev = msg.value
                parent_ctx = extract_trace_context(ev)
                with tracer.start_as_current_span("consume_url_click", context=parent_ctx, kind=SpanKind.CONSUMER) as span:
                    code = ev["short_code"]
                    ip_hash = ev["ip_hash"]
                    country = ev.get("country", "XX")
                    span.set_attribute("short_code", code)

                    pipe = r.pipeline()
                    pipe.incr(f"cnt:clicks:{code}")
                    pipe.pfadd(f"hll:clicks:{code}", ip_hash)
                    pipe.hincrby(f"countries:{code}", country, 1)
                    cms.add(code)
                    pipe.set(f"cms:clicks:{code}", cms.estimate(code))
                    pipe.execute()

                    EVENTS_PROCESSED.labels(service="analytics-worker", topic=CLICK_TOPIC, status="ok").inc()
                    logger.info("Processed click", extra={"extra_fields": {"short_code": code, "country": country}})

                    batch_rows.append({k: v for k, v in ev.items() if k != "_trace"})
                    if len(batch_rows) >= 25:
                        _flush_parquet_duckdb(batch_rows, batch_idx)
                        batch_rows.clear()
                        batch_idx += 1

            if batch_rows:
                _flush_parquet_duckdb(batch_rows, batch_idx)
                batch_rows.clear()
                batch_idx += 1
        except Exception:
            time.sleep(0.5)


def _flush_parquet_duckdb(rows: list[dict], batch_idx: int) -> None:
    table = pa.Table.from_pylist(rows)
    pq_path = PARQUET_DIR / f"clicks_{batch_idx:05d}.parquet"
    pq.write_table(table, pq_path)
    # Periodic DuckDB validation query on cold Parquet lake
    duckdb.sql(f"SELECT short_code, COUNT(*) FROM read_parquet('{PARQUET_DIR}/*.parquet') GROUP BY 1").fetchall()


if __name__ == "__main__":
    main()
