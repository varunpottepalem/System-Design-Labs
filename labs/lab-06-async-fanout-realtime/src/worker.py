"""Async Redpanda Worker with Exponential Backoff + Jitter, DLQ, and Webhook delivery."""

from __future__ import annotations

import json
import os
import random
import time

import httpx
import redis
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JOBS_TOPIC = "async-jobs"
DLQ_TOPIC = "async-jobs-dlq"
MAX_RETRIES = 3


def execute_job(job: dict, r: redis.Redis, dlq_producer: KafkaProducer) -> None:
    job_id = job["job_id"]
    attempt = 0
    while True:
        attempt += 1
        job["attempts"] = attempt
        job["status"] = "RUNNING"
        r.set(f"job:{job_id}", json.dumps(job), ex=300)

        try:
            if job.get("fail_always") or attempt <= int(job.get("fail_times", 0)):
                raise RuntimeError(f"Simulated worker error on attempt {attempt}")

            job["status"] = "COMPLETED"
            job["result"] = f"Finished {job['task']} on attempt {attempt}"
            r.set(f"job:{job_id}", json.dumps(job), ex=300)
            if job.get("webhook_url"):
                httpx.post(job["webhook_url"], json=job, timeout=5.0)
            print(f"[worker] Completed job={job_id} attempts={attempt}", flush=True)
            return

        except Exception as exc:
            if attempt >= MAX_RETRIES:
                job["status"] = "DLQ"
                job["error"] = str(exc)
                r.set(f"job:{job_id}", json.dumps(job), ex=300)
                dlq_producer.send(DLQ_TOPIC, job)
                dlq_producer.flush()
                print(f"[worker] Sent poison-pill job={job_id} to DLQ after {attempt} attempts", flush=True)
                return

            # Exponential backoff + full jitter
            backoff_s = min(0.5, (0.05 * (2 ** (attempt - 1))) + random.uniform(0.0, 0.04))
            job["status"] = "RETRYING"
            r.set(f"job:{job_id}", json.dumps(job), ex=300)
            time.sleep(backoff_s)


def main() -> None:
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="lab06-worker-admin")
    try:
        admin.create_topics(
            [
                NewTopic(name=JOBS_TOPIC, num_partitions=2, replication_factor=1),
                NewTopic(name=DLQ_TOPIC, num_partitions=1, replication_factor=1),
            ]
        )
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()

    r = redis.from_url(REDIS_URL, decode_responses=True)
    dlq_producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        JOBS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="lab06-job-workers",
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    print("[worker] Listening for async jobs...", flush=True)
    for msg in consumer:
        execute_job(msg.value, r, dlq_producer)


if __name__ == "__main__":
    main()
