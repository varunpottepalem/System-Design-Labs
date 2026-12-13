"""Shortener & Analytics Read API service."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import psycopg
import redis
from fastapi import FastAPI, Header, HTTPException, Response
from psycopg.errors import UniqueViolation
from pydantic import BaseModel, Field

from services.shortener_svc.ratelimit import TokenBucketLimiter
from services.shortener_svc.snowflake import SnowflakeGenerator, encode_base62
from shared.observability import instrument_fastapi

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
WORKER_ID = int(os.getenv("WORKER_ID", "1"))

app = FastAPI(title="URL Shortener Service")
instrument_fastapi(app, "shortener-svc")
r_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
limiter = TokenBucketLimiter(r_client, capacity=12, refill_per_sec=2.0)
snowflake = SnowflakeGenerator(worker_id=WORKER_ID)


class ShortenRequest(BaseModel):
    long_url: str
    custom_alias: str | None = Field(default=None, min_length=3, max_length=32)
    ttl_seconds: int | None = Field(default=None, ge=1, le=31_536_000)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/shorten", status_code=201)
def create_short_link(
    req: ShortenRequest,
    response: Response,
    x_tenant_id: str = Header(default="default"),
    idempotency_key: str | None = Header(default=None),
) -> dict:
    parsed = urlparse(req.long_url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise HTTPException(status_code=422, detail="long_url must be http or https with a valid host")

    allowed, _rem = limiter.allow(x_tenant_id)
    if not allowed:
        raise HTTPException(
            status_code=429,
            detail="Rate limit exceeded",
            headers={"Retry-After": "1"},
        )

    with psycopg.connect(POSTGRES_DSN, autocommit=False) as conn:
        if idempotency_key:
            existing = conn.execute(
                "SELECT response_json FROM idempotency_keys WHERE tenant_id = %s AND idem_key = %s;",
                (x_tenant_id, idempotency_key),
            ).fetchone()
            if existing:
                response.status_code = 200
                return dict(existing[0])

        link_id = snowflake.next_id()
        short_code = req.custom_alias or encode_base62(link_id)
        expires_dt = (
            datetime.now(timezone.utc) + timedelta(seconds=req.ttl_seconds)
            if req.ttl_seconds
            else None
        )

        try:
            conn.execute(
                """
                INSERT INTO short_links (id, short_code, long_url, tenant_id, expires_at)
                VALUES (%s, %s, %s, %s, %s);
                """,
                (link_id, short_code, req.long_url, x_tenant_id, expires_dt),
            )
        except UniqueViolation as exc:
            conn.rollback()
            raise HTTPException(status_code=409, detail="custom_alias already exists") from exc

        payload = {
            "short_code": short_code,
            "short_url": f"http://nginx:8080/{short_code}",
            "long_url": req.long_url,
            "expires_at": expires_dt.isoformat() if expires_dt else None,
        }
        if idempotency_key:
            conn.execute(
                """
                INSERT INTO idempotency_keys (tenant_id, idem_key, response_json)
                VALUES (%s, %s, %s::jsonb)
                ON CONFLICT (tenant_id, idem_key) DO NOTHING;
                """,
                (x_tenant_id, idempotency_key, json.dumps(payload)),
            )
        conn.commit()

    return payload


@app.get("/v1/analytics/{short_code}")
def get_analytics(short_code: str) -> dict:
    total = int(r_client.get(f"cnt:clicks:{short_code}") or 0)
    unique_hll = int(r_client.pfcount(f"hll:clicks:{short_code}"))
    cms_est = int(r_client.get(f"cms:clicks:{short_code}") or total)
    raw_countries = r_client.hgetall(f"countries:{short_code}") or {}
    countries = {k: int(v) for k, v in sorted(raw_countries.items(), key=lambda kv: int(kv[1]), reverse=True)}
    return {
        "short_code": short_code,
        "total_clicks": total,
        "unique_visitors_hll": unique_hll,
        "cms_estimate": cms_est,
        "top_countries": countries,
    }
