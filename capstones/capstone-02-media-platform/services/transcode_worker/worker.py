"""Redpanda consumer generating MinIO ABR chunks (360p/720p/1080p + thumb) + Redis SSE push."""

from __future__ import annotations

import json
import os
import time

import boto3
import psycopg
import redis
from botocore.config import Config
from kafka import KafkaConsumer
from opentelemetry.trace import SpanKind

from services.upload_api.abr import build_abr_ladder_plan
from shared.observability import EVENTS_PROCESSED, extract_trace_context, start_worker_observability

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
UPLOAD_TOPIC = os.getenv("UPLOAD_TOPIC", "media.uploaded")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_BUCKET = os.getenv("S3_BUCKET", "media-bucket")
S3_ACCESS = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.getenv("S3_SECRET_KEY", "minioadmin")


def _make_s3():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS,
        aws_secret_access_key=S3_SECRET,
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )


def main() -> None:
    tracer, logger = start_worker_observability("transcode-worker", metrics_port=9100)
    s3 = _make_s3()
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

    # Wait for bucket created by upload-api
    while True:
        try:
            if S3_BUCKET in [b["Name"] for b in s3.list_buckets().get("Buckets", [])]:
                break
        except Exception:
            pass
        time.sleep(0.5)

    consumer: KafkaConsumer | None = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                UPLOAD_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="capstone2-transcode-worker",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
        except Exception:
            time.sleep(1.0)

    print("Transcode worker ready; consuming media.uploaded...")
    while True:
        try:
            for msg in consumer:
                ev = msg.value
                parent_ctx = extract_trace_context(ev)
                with tracer.start_as_current_span("transcode_media_abr", context=parent_ctx, kind=SpanKind.CONSUMER) as span:
                    media_id = ev["media_id"]
                    raw_key = ev["raw_s3_key"]
                    span.set_attribute("media_id", media_id)

                    raw_bytes = s3.get_object(Bucket=S3_BUCKET, Key=raw_key)["Body"].read()
                    plan = build_abr_ladder_plan(media_id, raw_bytes)

                    variants_map: dict[str, str] = {"thumbnail": plan["thumbnail_key"]}
                    s3.put_object(Bucket=S3_BUCKET, Key=plan["thumbnail_key"], Body=plan["thumbnail_payload"])
                    for item in plan["variants"]:
                        s3.put_object(Bucket=S3_BUCKET, Key=item["s3_key"], Body=item["payload"])
                        variants_map[item["rendition"]] = item["s3_key"]

                    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
                        conn.execute(
                            """
                            UPDATE media_assets
                            SET status = 'READY', variants_json = %s::jsonb
                            WHERE media_id = %s;
                            """,
                            (json.dumps(variants_map), media_id),
                        )

                    r.publish(
                        f"media:events:{media_id}",
                        json.dumps({"media_id": media_id, "status": "READY", "variants": list(variants_map.keys())}),
                    )
                    EVENTS_PROCESSED.labels(service="transcode-worker", topic=UPLOAD_TOPIC, status="ok").inc()
                    logger.info("Transcode finished", extra={"extra_fields": {"media_id": media_id}})
                    consumer.commit()
        except Exception:
            time.sleep(0.5)


if __name__ == "__main__":
    main()
