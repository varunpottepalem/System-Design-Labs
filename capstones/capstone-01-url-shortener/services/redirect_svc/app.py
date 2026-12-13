"""High-throughput Redirect Service (302 Found + Singleflight + Non-blocking Click Stream)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from contextlib import asynccontextmanager

import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import RedirectResponse
from kafka import KafkaProducer

from services.redirect_svc.cache import SingleflightRedirectCache
from shared.observability import inject_trace_carrier, instrument_fastapi

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
CLICK_TOPIC = os.getenv("CLICK_TOPIC", "url.clicks")

r_client: aioredis.Redis
sf_cache: SingleflightRedirectCache
click_queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=20_000)
producer: KafkaProducer | None = None
bg_task: asyncio.Task | None = None


def _get_or_create_producer() -> KafkaProducer | None:
    global producer
    if producer is not None:
        return producer
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            request_timeout_ms=1500,
            max_block_ms=500,
            retries=1,
        )
        return producer
    except Exception:
        return None


async def _flush_clicks_loop() -> None:
    while True:
        try:
            event = await click_queue.get()
            batch = [event]
            while len(batch) < 100 and not click_queue.empty():
                batch.append(click_queue.get_nowait())

            def _send_batch(items: list[dict]) -> None:
                p = _get_or_create_producer()
                if p is None:
                    return
                for ev in items:
                    p.send(CLICK_TOPIC, value=ev)
                p.flush(timeout=1.0)

            await asyncio.to_thread(_send_batch, batch)
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(0.2)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global r_client, sf_cache, bg_task
    r_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    sf_cache = SingleflightRedirectCache(r_client)
    bg_task = asyncio.create_task(_flush_clicks_loop())
    try:
        yield
    finally:
        if bg_task:
            bg_task.cancel()
        if producer:
            producer.close()
        await r_client.aclose()


app = FastAPI(title="URL Redirect Service", lifespan=lifespan)
instrument_fastapi(app, "redirect-svc")


async def _load_from_postgres(short_code: str) -> dict | None:
    def _query() -> dict | None:
        with psycopg.connect(POSTGRES_DSN) as conn:
            row = conn.execute(
                "SELECT long_url, expires_at FROM short_links WHERE short_code = %s;",
                (short_code,),
            ).fetchone()
        if not row:
            return None
        return {
            "long_url": row[0],
            "expires_at": row[1].isoformat() if row[1] else None,
        }

    return await asyncio.to_thread(_query)


@app.get("/v1/internal/redirect-stats")
async def redirect_stats() -> dict[str, int]:
    total = int(await r_client.get("stats:redirect:db_fallbacks") or 0)
    return {"total_db_fallbacks": total}


@app.get("/{short_code}")
async def redirect_url(
    short_code: str,
    x_forwarded_for: str = Header(default="127.0.0.1"),
    x_country: str = Header(default="XX"),
):
    status, data, cache_hdr = await sf_cache.resolve(short_code, _load_from_postgres)
    if status == "NOT_FOUND":
        raise HTTPException(status_code=404, detail="Short link not found", headers={"X-Cache": cache_hdr})
    if status == "EXPIRED":
        raise HTTPException(status_code=410, detail="Short link expired", headers={"X-Cache": cache_hdr})

    assert data is not None
    ip_hash = hashlib.sha256(x_forwarded_for.split(",")[0].strip().encode()).hexdigest()[:16]
    try:
        click_queue.put_nowait(
            inject_trace_carrier(
                {
                    "short_code": short_code,
                    "ts": time.time(),
                    "ip_hash": ip_hash,
                    "country": x_country,
                }
            )
        )
    except asyncio.QueueFull:
        pass

    return RedirectResponse(
        url=data["long_url"],
        status_code=302,
        headers={"X-Cache": cache_hdr, "Cache-Control": "no-store"},
    )
