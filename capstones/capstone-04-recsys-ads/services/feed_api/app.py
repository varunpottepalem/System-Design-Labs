"""Feed API Edge: Hybrid Celebrity Fan-Out/In, Skew-Salted Engagement & Ranker Proxy."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager

import httpx
import redis
from fastapi import FastAPI
from kafka import KafkaProducer
from pydantic import BaseModel

from services.ranking_svc.ml_core import salt_partition_key
from shared.observability import get_outgoing_headers, inject_trace_carrier, instrument_fastapi

REDIS_URL = os.environ["REDIS_URL"]
RANKING_URL = os.getenv("RANKING_URL", "http://ranking-svc:8002")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
EVENT_TOPIC = os.getenv("EVENT_TOPIC", "feed.events")
NUM_SALTS = 8

r_client = redis.Redis.from_url(
    REDIS_URL,
    decode_responses=True,
    socket_connect_timeout=0.25,
    socket_timeout=0.25,
)
producer: KafkaProducer | None = None
event_seq = 0


def _get_producer() -> KafkaProducer:
    global producer
    if producer is None:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=2,
        )
    return producer


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    if producer:
        producer.close()


app = FastAPI(title="RecSys Feed & Ad Auction Gateway", lifespan=lifespan)
instrument_fastapi(app, "feed-api")


class CreatorPostReq(BaseModel):
    creator_id: str
    item_id: str
    title: str
    is_celebrity: bool = False
    followers: list[str] = []


class EngagementReq(BaseModel):
    creator_id: str
    item_id: str
    user_id: str
    event_type: str = "view"


class PsiReq(BaseModel):
    shift: float = 0.0


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/creators/post", status_code=201)
def post_creator_item(req: CreatorPostReq) -> dict:
    # Register metadata with ranking service catalog
    httpx.post(
        f"{RANKING_URL}/v1/rank/register",
        json={"item_id": req.item_id, "title": req.title, "is_clickbait": False},
        headers=get_outgoing_headers(),
        timeout=5.0,
    ).raise_for_status()

    # Hybrid Fan-Out / Fan-In:
    # Normal creators push to follower Redis timelines; celebrities store once for fan-in merge on read!
    if req.is_celebrity:
        r_client.lpush(f"celeb:posts:{req.creator_id}", req.item_id)
    else:
        for follower in req.followers:
            r_client.lpush(f"timeline:{follower}", req.item_id)

    return {"item_id": req.item_id, "fanout_mode": "fan_in_on_read" if req.is_celebrity else "fan_out_on_write"}


@app.get("/v1/feed/{user_id}")
def get_feed(user_id: str, following_celebs: str = "") -> dict:
    timeline_ids: list[str] = []
    celeb_ids: list[str] = []
    try:
        timeline_ids = r_client.lrange(f"timeline:{user_id}", 0, 20)
        for cid in [c.strip() for c in following_celebs.split(",") if c.strip()]:
            celeb_ids.extend(r_client.lrange(f"celeb:posts:{cid}", 0, 10))
    except redis.RedisError:
        pass

    res = httpx.post(
        f"{RANKING_URL}/v1/rank",
        json={"user_id": user_id, "timeline_ids": timeline_ids, "celeb_ids": celeb_ids},
        headers=get_outgoing_headers(),
        timeout=5.0,
    )
    res.raise_for_status()
    return res.json()


@app.post("/v1/events/engagement", status_code=202)
def emit_engagement(req: EngagementReq) -> dict:
    global event_seq
    event_seq += 1
    salted_key = salt_partition_key(req.creator_id, shard_idx=event_seq, num_shards=NUM_SALTS)
    p = _get_producer()
    ev_payload = inject_trace_carrier(
        {"creator_id": req.creator_id, "salted_key": salted_key, "item_id": req.item_id, "user_id": req.user_id}
    )
    p.send(
        EVENT_TOPIC,
        key=salted_key,
        value=ev_payload,
    ).get(timeout=5.0)
    return {"accepted": True, "salted_key": salted_key}


@app.get("/v1/creators/{creator_id}/stats")
def get_creator_stats(creator_id: str) -> dict:
    # Map-Reduce partial aggregation across all 8 salted counters
    shard_counts = [
        int(r_client.get(f"agg:views:{creator_id}#{shard}") or 0)
        for shard in range(NUM_SALTS)
    ]
    return {"creator_id": creator_id, "total_views": sum(shard_counts), "per_shard": shard_counts}


@app.post("/v1/monitor/psi-check")
def check_psi(req: PsiReq) -> dict:
    res = httpx.post(f"{RANKING_URL}/v1/monitor/psi-check", json={"shift": req.shift}, timeout=5.0)
    res.raise_for_status()
    return res.json()
