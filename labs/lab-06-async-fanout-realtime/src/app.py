"""FastAPI API covering Async Jobs (202/Polling/Webhooks), Hybrid Fan-Out, and Long Poll/SSE/WebSockets."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import StreamingResponse
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pydantic import BaseModel

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JOBS_TOPIC = "async-jobs"
DLQ_TOPIC = "async-jobs-dlq"
CELEBRITY_THRESHOLD = 1000

webhook_deliveries: list[dict[str, Any]] = []


class JobReq(BaseModel):
    task: str
    fail_times: int = 0
    fail_always: bool = False
    webhook_url: str | None = None


class PostReq(BaseModel):
    author_id: str
    content: str
    mode: str = "hybrid"  # "push" or "hybrid"


@asynccontextmanager
async def lifespan(app: FastAPI):
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="lab06-api-admin")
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

    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    try:
        yield
    finally:
        app.state.producer.close()
        await app.state.redis.aclose()


app = FastAPI(title="Lab 6 Async, Fan-Out & Real-Time", lifespan=lifespan)


# --- 1. Async Jobs + Polling + Webhooks ---


@app.post("/jobs", status_code=202)
async def submit_job(req: JobReq) -> dict[str, Any]:
    job_id = uuid.uuid4().hex[:10]
    state = {
        "job_id": job_id,
        "task": req.task,
        "status": "QUEUED",
        "attempts": 0,
        "fail_times": req.fail_times,
        "fail_always": req.fail_always,
        "webhook_url": req.webhook_url,
    }
    await app.state.redis.set(f"job:{job_id}", json.dumps(state), ex=300)
    app.state.producer.send(JOBS_TOPIC, state)
    app.state.producer.flush()
    return {"job_id": job_id, "status": "QUEUED"}


@app.get("/jobs/{job_id}")
async def get_job_status(job_id: str) -> dict[str, Any]:
    raw = await app.state.redis.get(f"job:{job_id}")
    if raw is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return json.loads(raw)


@app.post("/webhook-sink")
async def webhook_sink(payload: dict[str, Any]) -> dict[str, str]:
    webhook_deliveries.append(payload)
    return {"received": "ok"}


@app.get("/webhook-sink")
async def list_webhooks() -> dict[str, Any]:
    return {"count": len(webhook_deliveries), "deliveries": webhook_deliveries}


# --- 2. Hybrid Social Feed Fan-Out ---


@app.post("/users/{author_id}/seed-followers")
async def seed_followers(author_id: str, count: int = Query(..., ge=1, le=20_000)) -> dict[str, Any]:
    followers = [f"follower-{i}" for i in range(count)]
    pipe = app.state.redis.pipeline()
    pipe.delete(f"followers:{author_id}")
    for i in range(0, len(followers), 2000):
        pipe.sadd(f"followers:{author_id}", *followers[i : i + 2000])
    # Track celebrity followees on follower-0 for read-time merge demo
    if count >= CELEBRITY_THRESHOLD:
        pipe.sadd("celeb_following:follower-0", author_id)
    else:
        pipe.srem("celeb_following:follower-0", author_id)
    await pipe.execute()
    return {"author_id": author_id, "followers": count, "is_celebrity": count >= CELEBRITY_THRESHOLD}


@app.post("/posts")
async def create_post(req: PostReq) -> dict[str, Any]:
    t0 = time.perf_counter()
    post_id = f"post-{uuid.uuid4().hex[:8]}"
    post_obj = {"post_id": post_id, "author": req.author_id, "content": req.content, "ts": time.time()}
    post_json = json.dumps(post_obj)

    await app.state.redis.lpush(f"posts:{req.author_id}", post_json)
    follower_count = await app.state.redis.scard(f"followers:{req.author_id}")

    fanout_writes = 0
    strategy = "fanout-on-read (hybrid celebrity skip)"
    if req.mode == "push" or follower_count < CELEBRITY_THRESHOLD:
        strategy = "fanout-on-write"
        followers = list(await app.state.redis.smembers(f"followers:{req.author_id}"))
        pipe = app.state.redis.pipeline()
        for f in followers:
            pipe.lpush(f"timeline:{f}", post_json)
            pipe.ltrim(f"timeline:{f}", 0, 49)
            fanout_writes += 1
        if followers:
            await pipe.execute()

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return {
        "post_id": post_id,
        "strategy": strategy,
        "follower_count": follower_count,
        "fanout_writes": fanout_writes,
        "write_ms": elapsed_ms,
    }


@app.get("/feed/{user_id}")
async def get_feed(user_id: str, limit: int = 10) -> dict[str, Any]:
    t0 = time.perf_counter()
    pushed_raw = await app.state.redis.lrange(f"timeline:{user_id}", 0, limit - 1)
    celebs = await app.state.redis.smembers(f"celeb_following:{user_id}")

    pulled_raw: list[str] = []
    for c in celebs:
        pulled_raw.extend(await app.state.redis.lrange(f"posts:{c}", 0, limit - 1))

    merged = [json.loads(x) for x in pushed_raw + pulled_raw]
    merged.sort(key=lambda p: p["ts"], reverse=True)
    return {
        "user_id": user_id,
        "pushed_count": len(pushed_raw),
        "celeb_pulled_count": len(pulled_raw),
        "read_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "feed": merged[:limit],
    }


# --- 3. Real-Time Transport: Redis Pub/Sub -> Long Polling, SSE, WebSockets ---


@app.post("/notify/{channel}")
async def publish_notification(channel: str, body: dict[str, Any]) -> dict[str, Any]:
    payload = json.dumps({"channel": channel, **body, "ts": time.time()})
    receivers = await app.state.redis.publish(f"rt:{channel}", payload)
    return {"published": True, "pubsub_subscribers": receivers}


@app.get("/events/poll")
async def long_poll(channel: str, timeout_s: float = 5.0) -> dict[str, Any]:
    pubsub = app.state.redis.pubsub()
    await pubsub.subscribe(f"rt:{channel}")
    try:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
            if msg is not None:
                return {"transport": "long-poll", "event": json.loads(msg["data"])}
        return {"transport": "long-poll", "event": None, "timeout": True}
    finally:
        await pubsub.unsubscribe(f"rt:{channel}")
        await pubsub.aclose()


@app.get("/events/stream")
async def sse_stream(channel: str) -> StreamingResponse:
    async def event_gen():
        pubsub = app.state.redis.pubsub()
        await pubsub.subscribe(f"rt:{channel}")
        try:
            yield "data: {\"status\":\"connected\"}\n\n"
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is not None:
                    yield f"data: {msg['data']}\n\n"
                    break  # Send one live event cleanly for demo termination
        finally:
            await pubsub.unsubscribe(f"rt:{channel}")
            await pubsub.aclose()

    return StreamingResponse(event_gen(), media_type="text/event-stream")


@app.websocket("/ws/{channel}")
async def websocket_endpoint(websocket: WebSocket, channel: str) -> None:
    await websocket.accept()
    pubsub = app.state.redis.pubsub()
    await pubsub.subscribe(f"rt:{channel}")
    try:
        await websocket.send_json({"status": "connected"})
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg is not None:
                await websocket.send_text(msg["data"])
                break
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(f"rt:{channel}")
        await pubsub.aclose()
