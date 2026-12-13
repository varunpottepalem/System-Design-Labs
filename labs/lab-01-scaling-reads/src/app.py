"""FastAPI service demonstrating L1/L2 caching, Singleflight, Indexing, and Primary/Replica routing."""

from __future__ import annotations

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any

import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel

from src.cache import L1LRUCache, Singleflight, jittered_ttl

NODE_NAME = os.getenv("NODE_NAME", "app-local")
PRIMARY_DSN = os.getenv("PRIMARY_DSN", "")
REPLICA_DSN = os.getenv("REPLICA_DSN", "")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

l1_cache = L1LRUCache(maxsize=256, ttl_s=3.0)
singleflight = Singleflight()
metrics: dict[str, int] = {
    "l1_hits": 0,
    "l2_hits": 0,
    "db_primary_reads": 0,
    "db_replica_reads": 0,
    "db_writes": 0,
}


class ItemUpdate(BaseModel):
    title: str
    popularity: int | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.primary = await psycopg.AsyncConnection.connect(PRIMARY_DSN, autocommit=True)
    app.state.replica = await psycopg.AsyncConnection.connect(REPLICA_DSN, autocommit=True)
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.primary.close()
        await app.state.replica.close()


app = FastAPI(title="Lab 1 Scaling Reads", lifespan=lifespan)


async def _fetch_item_from_db(conn: psycopg.AsyncConnection, item_id: int, is_primary: bool) -> dict[str, Any]:
    # Simulate a realistic ~25ms DB query cost so concurrency stampedes are clearly observable.
    await asyncio.sleep(0.025)
    if is_primary:
        metrics["db_primary_reads"] += 1
    else:
        metrics["db_replica_reads"] += 1

    async with conn.cursor() as cur:
        await cur.execute(
            "SELECT id, category, popularity, title, version, updated_at FROM items WHERE id = %s",
            (item_id,),
        )
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return {
        "id": row[0],
        "category": row[1],
        "popularity": row[2],
        "title": row[3],
        "version": row[4],
        "updated_at": row[5].isoformat(),
    }


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "node": NODE_NAME}


@app.get("/health/ready")
async def health_ready() -> dict[str, str]:
    async with app.state.replica.cursor() as cur:
        await cur.execute("SELECT 1")
    await app.state.redis.ping()
    return {"status": "ready", "node": NODE_NAME}


@app.get("/static/banner")
async def static_banner(response: Response) -> dict[str, str]:
    response.headers["Cache-Control"] = "public, max-age=30"
    response.headers["ETag"] = '"banner-v1"'
    return {"banner": "Welcome to Catalog Service", "served_by_app": NODE_NAME}


@app.get("/items/{item_id}")
async def get_item(
    item_id: int,
    response: Response,
    mode: str = Query("safe", pattern="^(safe|naive)$"),
    consistency: str = Query("eventual", pattern="^(eventual|strong)$"),
) -> dict[str, Any]:
    response.headers["X-App-Node"] = NODE_NAME
    cache_key = f"item:{item_id}"

    # Read-Your-Own-Writes (RYOW): bypass caches & replica lag by hitting Primary directly.
    if consistency == "strong":
        item = await _fetch_item_from_db(app.state.primary, item_id, is_primary=True)
        return {"source": "postgres-primary", "node": NODE_NAME, "item": item}

    if mode == "naive":
        cached = await app.state.redis.get(cache_key)
        if cached:
            metrics["l2_hits"] += 1
            return {"source": "redis-l2", "node": NODE_NAME, "item": json.loads(cached)}
        item = await _fetch_item_from_db(app.state.replica, item_id, is_primary=False)
        await app.state.redis.set(cache_key, json.dumps(item), ex=30)
        return {"source": "postgres-replica", "node": NODE_NAME, "item": item}

    # Safe mode: L1 LRU -> L2 Redis -> Singleflight -> Postgres Replica + Jittered TTL.
    l1_val = l1_cache.get(cache_key)
    if l1_val is not None:
        metrics["l1_hits"] += 1
        return {"source": "l1-memory", "node": NODE_NAME, "item": l1_val}

    cached = await app.state.redis.get(cache_key)
    if cached:
        metrics["l2_hits"] += 1
        item = json.loads(cached)
        l1_cache.set(cache_key, item)
        return {"source": "redis-l2", "node": NODE_NAME, "item": item}

    async def load_and_populate() -> dict[str, Any]:
        # Double-check L2 inside singleflight leader in case another node just populated Redis.
        recheck = await app.state.redis.get(cache_key)
        if recheck:
            metrics["l2_hits"] += 1
            data = json.loads(recheck)
            l1_cache.set(cache_key, data)
            return data
        data = await _fetch_item_from_db(app.state.replica, item_id, is_primary=False)
        await app.state.redis.set(cache_key, json.dumps(data), ex=jittered_ttl(30, 10))
        l1_cache.set(cache_key, data)
        return data

    item, coalesced = await singleflight.do(cache_key, load_and_populate)
    source = "singleflight-coalesced" if coalesced else "postgres-replica"
    return {"source": source, "node": NODE_NAME, "item": item}


@app.put("/items/{item_id}")
async def update_item(item_id: int, body: ItemUpdate) -> dict[str, Any]:
    metrics["db_writes"] += 1
    async with app.state.primary.cursor() as cur:
        await cur.execute(
            """
            UPDATE items
            SET title = %s,
                popularity = COALESCE(%s, popularity),
                version = version + 1,
                updated_at = NOW()
            WHERE id = %s
            RETURNING id, category, popularity, title, version, updated_at
            """,
            (body.title, body.popularity, item_id),
        )
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Item not found")

    cache_key = f"item:{item_id}"
    await app.state.redis.delete(cache_key)
    l1_cache.delete(cache_key)
    return {
        "node": NODE_NAME,
        "item": {
            "id": row[0],
            "category": row[1],
            "popularity": row[2],
            "title": row[3],
            "version": row[4],
            "updated_at": row[5].isoformat(),
        },
    }


def _extract_scan_types(plan: dict[str, Any]) -> list[str]:
    nodes = [plan.get("Node Type", "Unknown")]
    for child in plan.get("Plans", []):
        nodes.extend(_extract_scan_types(child))
    return nodes


@app.get("/items")
async def list_items(
    category: str = "electronics",
    limit: int = Query(20, ge=1, le=100),
    indexed: bool = True,
) -> dict[str, Any]:
    started = time.perf_counter()
    async with app.state.replica.transaction():
        async with app.state.replica.cursor() as cur:
            if not indexed:
                await cur.execute("SET LOCAL enable_indexscan = off")
                await cur.execute("SET LOCAL enable_bitmapscan = off")
            await cur.execute(
                """
                EXPLAIN (ANALYZE, FORMAT JSON)
                SELECT id, title, popularity
                FROM items
                WHERE category = %s AND popularity BETWEEN 500 AND 550
                ORDER BY popularity DESC
                LIMIT %s
                """,
                (category, limit),
            )
            plan_json = (await cur.fetchone())[0]

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    root_plan = plan_json[0]["Plan"]
    return {
        "indexed": indexed,
        "node": NODE_NAME,
        "elapsed_ms": round(elapsed_ms, 2),
        "plan_path": " -> ".join(_extract_scan_types(root_plan)),
        "exec_time_ms": round(plan_json[0].get("Execution Time", 0.0), 2),
    }


@app.post("/cache/flush/{item_id}")
async def flush_item_cache(item_id: int) -> dict[str, str]:
    cache_key = f"item:{item_id}"
    await app.state.redis.delete(cache_key)
    l1_cache.delete(cache_key)
    return {"flushed": cache_key, "node": NODE_NAME}


@app.get("/metrics")
async def get_metrics() -> dict[str, Any]:
    return {
        "node": NODE_NAME,
        **metrics,
        "singleflight_coalesced": singleflight.coalesced_count,
    }


@app.post("/metrics/reset")
async def reset_metrics() -> dict[str, str]:
    for key in metrics:
        metrics[key] = 0
    singleflight.coalesced_count = 0
    return {"status": "reset", "node": NODE_NAME}
