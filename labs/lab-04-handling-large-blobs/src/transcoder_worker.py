"""Async Transcoder DAG Worker consuming Redpanda events -> generating ABR HLS renditions in MinIO."""

from __future__ import annotations

import json
import os
import time

import psycopg
from kafka import KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from src.s3_helpers import ensure_bucket, get_s3_client

DSN = os.getenv("POSTGRES_DSN", "")
BUCKET = os.getenv("S3_BUCKET", "media-bucket")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = "media-transcode"


def process_transcode_job(event: dict) -> None:
    asset_id = event["asset_id"]
    bucket = event["bucket"]
    object_key = event["object_key"]

    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE media_assets SET status = 'PROCESSING' WHERE id = %s", (asset_id,))

    s3 = get_s3_client()
    raw_obj = s3.get_object(Bucket=bucket, Key=object_key)
    raw_size = len(raw_obj["Body"].read())

    # Simulate DAG transcode into 3 ABR bitrate renditions + HLS master.m3u8 manifest
    renditions = {}
    manifest_lines = ["#EXTM3U", "#EXT-X-VERSION:3"]
    for label, bw, ratio in [("1080p", 5_000_000, 0.5), ("720p", 2_500_000, 0.25), ("360p", 800_000, 0.1)]:
        seg_key = f"hls/{asset_id}/{label}/seg_000.ts"
        simulated_bytes = b"TS_CHUNK_" + (label.encode() * 128)
        s3.put_object(Bucket=bucket, Key=seg_key, Body=simulated_bytes)
        renditions[label] = {"key": seg_key, "bandwidth": bw, "estimated_size": int(raw_size * ratio)}
        manifest_lines.append(f"#EXT-X-STREAM-INF:BANDWIDTH={bw},RESOLUTION={label}")
        manifest_lines.append(f"{label}/seg_000.ts")

    manifest_key = f"hls/{asset_id}/master.m3u8"
    s3.put_object(Bucket=bucket, Key=manifest_key, Body="\n".join(manifest_lines).encode("utf-8"))

    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE media_assets SET status = 'READY', renditions_json = %s WHERE id = %s",
                (json.dumps({"manifest_key": manifest_key, "profiles": renditions}), asset_id),
            )
    print(f"[worker] Transcoded asset={asset_id} raw_bytes={raw_size} -> manifest={manifest_key}", flush=True)


def main() -> None:
    ensure_bucket(BUCKET)
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="lab04-worker-admin")
    try:
        admin.create_topics([NewTopic(name=TOPIC, num_partitions=2, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="transcoder-workers",
        auto_offset_reset="earliest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    print("[worker] Listening for transcode events...", flush=True)
    for msg in consumer:
        try:
            process_transcode_job(msg.value)
        except Exception as exc:
            print(f"[worker] Error processing {msg.value}: {exc}", flush=True)
            time.sleep(0.5)


if __name__ == "__main__":
    main()
