"""Media Upload, Presigned MinIO S3, Postgres FTS, Cached ABR Manifest & SSE Status API."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager

import boto3
import psycopg
import redis
import redis.asyncio as aioredis
from botocore.config import Config
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse
from kafka import KafkaProducer
from pydantic import BaseModel, Field

from shared.observability import inject_trace_carrier, instrument_fastapi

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


s3_client = _make_s3()
r_sync = redis.Redis.from_url(REDIS_URL, decode_responses=True)
producer: KafkaProducer | None = None


def _ensure_bucket() -> None:
    for _ in range(20):
        try:
            buckets = [b["Name"] for b in s3_client.list_buckets().get("Buckets", [])]
            if S3_BUCKET not in buckets:
                s3_client.create_bucket(Bucket=S3_BUCKET)
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("MinIO bucket initialization failed")


def _get_producer() -> KafkaProducer:
    global producer
    if producer is None:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=3,
        )
    return producer


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await asyncio.to_thread(_ensure_bucket)
    yield
    if producer:
        producer.close()


app = FastAPI(title="Media Platform Upload & Manifest API", lifespan=lifespan)
instrument_fastapi(app, "upload-api")


class UploadInitReq(BaseModel):
    owner_id: str
    title: str
    tags: list[str] = Field(default_factory=list)
    content_type: str = "video/mp4"


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/uploads/init", status_code=201)
def init_upload(req: UploadInitReq) -> dict:
    media_id = f"vid-{uuid.uuid4().hex[:10]}"
    raw_key = f"raw/{media_id}/source.mp4"

    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        conn.execute(
            """
            INSERT INTO media_assets (media_id, owner_id, title, tags, raw_s3_key, status)
            VALUES (%s, %s, %s, %s, %s, 'INITIATED');
            """,
            (media_id, req.owner_id, req.title, req.tags, raw_key),
        )

    put_url = s3_client.generate_presigned_url(
        ClientMethod="put_object",
        Params={"Bucket": S3_BUCKET, "Key": raw_key},
        ExpiresIn=300,
    )
    return {"media_id": media_id, "raw_s3_key": raw_key, "presigned_put_url": put_url}


@app.post("/v1/uploads/{media_id}/complete")
def complete_upload(media_id: str) -> dict:
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        row = conn.execute(
            "SELECT raw_s3_key, status FROM media_assets WHERE media_id = %s;",
            (media_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="media_id not found")
        raw_key, cur_status = row
        if cur_status in ("PROCESSING", "READY"):
            return {"media_id": media_id, "status": cur_status}

        # Verify direct-to-MinIO upload succeeded before enqueueing transcode DAG
        try:
            s3_client.head_object(Bucket=S3_BUCKET, Key=raw_key)
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Raw media object missing in MinIO") from exc

        conn.execute(
            "UPDATE media_assets SET status = 'PROCESSING' WHERE media_id = %s;",
            (media_id,),
        )

    p = _get_producer()
    msg_val = inject_trace_carrier({"media_id": media_id, "raw_s3_key": raw_key})
    p.send(UPLOAD_TOPIC, value=msg_val).get(timeout=5.0)
    r_sync.publish(f"media:events:{media_id}", json.dumps({"media_id": media_id, "status": "PROCESSING"}))
    return {"media_id": media_id, "status": "PROCESSING"}


@app.get("/v1/media/{media_id}")
def get_media(media_id: str) -> dict:
    with psycopg.connect(POSTGRES_DSN) as conn:
        row = conn.execute(
            "SELECT media_id, owner_id, title, tags, status, variants_json FROM media_assets WHERE media_id = %s;",
            (media_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="media_id not found")
    return {
        "media_id": row[0],
        "owner_id": row[1],
        "title": row[2],
        "tags": row[3],
        "status": row[4],
        "variants": row[5],
    }


@app.get("/v1/media/{media_id}/events")
async def stream_media_events(media_id: str):
    async def event_gen():
        ar = aioredis.from_url(REDIS_URL, decode_responses=True)
        pubsub = ar.pubsub()
        await pubsub.subscribe(f"media:events:{media_id}")
        try:
            # Emit initial snapshot from Postgres so client never misses prior READY transition
            def _fetch_status() -> str | None:
                with psycopg.connect(POSTGRES_DSN) as conn:
                    r = conn.execute("SELECT status FROM media_assets WHERE media_id = %s;", (media_id,)).fetchone()
                return r[0] if r else None

            cur = await asyncio.to_thread(_fetch_status)
            if cur is None:
                yield f"data: {json.dumps({'media_id': media_id, 'status': 'NOT_FOUND'})}\n\n"
                return
            yield f"data: {json.dumps({'media_id': media_id, 'status': cur})}\n\n"
            if cur in ("READY", "FAILED"):
                return

            deadline = time.time() + 20.0
            while time.time() < deadline:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
                if msg and msg.get("data"):
                    yield f"data: {msg['data']}\n\n"
                    parsed = json.loads(msg["data"])
                    if parsed.get("status") in ("READY", "FAILED"):
                        return
                else:
                    # Backup DB check in case Pub/Sub raced before subscription
                    cur = await asyncio.to_thread(_fetch_status)
                    if cur in ("READY", "FAILED"):
                        yield f"data: {json.dumps({'media_id': media_id, 'status': cur})}\n\n"
                        return
        finally:
            await pubsub.unsubscribe(f"media:events:{media_id}")
            await ar.aclose()

    return StreamingResponse(event_gen(), media_type="text/event-stream")


@app.get("/v1/search")
def search_media(q: str) -> dict:
    with psycopg.connect(POSTGRES_DSN) as conn:
        rows = conn.execute(
            """
            SELECT media_id, title, tags, status,
                   ts_rank_cd(fts, websearch_to_tsquery('english', %s)) AS score
            FROM media_assets
            WHERE status = 'READY' AND fts @@ websearch_to_tsquery('english', %s)
            ORDER BY score DESC
            LIMIT 20;
            """,
            (q, q),
        ).fetchall()
    return {
        "query": q,
        "results": [
            {"media_id": r[0], "title": r[1], "tags": r[2], "status": r[3], "score": float(r[4])}
            for r in rows
        ],
    }


@app.get("/v1/media/{media_id}/manifest")
def get_manifest(media_id: str, response: Response) -> dict:
    cache_key = f"media:manifest:{media_id}"
    cached = r_sync.get(cache_key)
    if cached:
        response.headers["X-Cache"] = "HIT"
        return json.loads(cached)

    with psycopg.connect(POSTGRES_DSN) as conn:
        row = conn.execute(
            "SELECT status, variants_json FROM media_assets WHERE media_id = %s;",
            (media_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="media_id not found")
    status, variants_map = row
    if status != "READY":
        raise HTTPException(status_code=409, detail=f"Asset not READY (status={status})")

    signed_variants = {
        rend: s3_client.generate_presigned_url(
            "get_object", Params={"Bucket": S3_BUCKET, "Key": key}, ExpiresIn=300
        )
        for rend, key in variants_map.items()
    }
    payload = {"media_id": media_id, "variants": signed_variants}
    r_sync.set(cache_key, json.dumps(payload), ex=120)
    response.headers["X-Cache"] = "MISS"
    return payload
