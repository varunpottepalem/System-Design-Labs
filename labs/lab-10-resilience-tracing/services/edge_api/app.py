"""Production Resilient Edge API: Rate Limit, Bulkheads, Circuit Breaker, Deadlines & Prometheus."""

from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel

from shared.logging_utils import get_logger, get_trace_id, set_trace_id
from shared.resilience import (
    Bulkhead,
    BulkheadFullError,
    CircuitBreaker,
    CircuitOpenError,
    TokenBucketRateLimiter,
    compute_retry_after_header,
)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CATALOG_URL = os.getenv("CATALOG_URL", "http://catalog:8001")
PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8002")

logger = get_logger("edge-api")

HTTP_REQUESTS = Counter("http_requests_total", "Total HTTP requests", ["route", "status"])
REQ_LATENCY = Histogram("http_request_duration_seconds", "Request latency", ["route"])
CB_STATE_GAUGE = Gauge("circuit_breaker_state", "0=CLOSED, 1=OPEN, 2=HALF_OPEN", ["target"])


class CheckoutReq(BaseModel):
    amount_cents: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.rate_limiter = TokenBucketRateLimiter(app.state.redis, capacity=5, refill_rate=3.0)
    app.state.http = httpx.AsyncClient()
    app.state.catalog_bh = Bulkhead("catalog", max_concurrent=16, acquire_timeout_s=0.05)
    app.state.payments_bh = Bulkhead("payments", max_concurrent=3, acquire_timeout_s=0.02)
    app.state.payments_cb = CircuitBreaker(failure_threshold=3, reset_timeout_s=1.5)
    CB_STATE_GAUGE.labels(target="payments").set(0)
    logger.info("Resilient Edge API started")
    try:
        yield
    finally:
        await app.state.http.aclose()
        await app.state.redis.aclose()


app = FastAPI(title="Lab 10 Resilient Edge API", lifespan=lifespan)


@app.middleware("http")
async def observability_and_rate_limit(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    started = time.perf_counter()

    if request.url.path.startswith("/api/"):
        tenant = request.headers.get("x-tenant-id", "default")
        rl = await app.state.rate_limiter.allow(tenant)
        if not rl.allowed:
            HTTP_REQUESTS.labels(route=request.url.path, status="429").inc()
            return Response(
                content='{"detail":"Rate limit exceeded"}',
                status_code=429,
                media_type="application/json",
                headers={
                    "Retry-After": compute_retry_after_header(rl.retry_after_s),
                    "X-RateLimit-Remaining": str(rl.remaining),
                    "X-Trace-Id": trace_id,
                },
            )

    response: Response = await call_next(request)
    elapsed = time.perf_counter() - started
    HTTP_REQUESTS.labels(route=request.url.path, status=str(response.status_code)).inc()
    REQ_LATENCY.labels(route=request.url.path).observe(elapsed)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "edge-api"}


@app.get("/health/ready")
async def health_ready() -> dict[str, str]:
    await app.state.redis.ping()
    return {"status": "ready", "service": "edge-api"}


@app.get("/metrics")
async def metrics() -> Response:
    CB_STATE_GAUGE.labels(target="payments").set(app.state.payments_cb.state_code)
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/catalog")
async def get_catalog() -> dict[str, Any]:
    try:
        async with app.state.catalog_bh:
            resp = await app.state.http.get(
                f"{CATALOG_URL}/catalog/items",
                headers={"X-Trace-Id": get_trace_id(), "X-Deadline-Ms": "500"},
                timeout=0.5,
            )
            resp.raise_for_status()
            return resp.json()
    except BulkheadFullError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Catalog upstream error: {exc}") from exc


@app.post("/api/checkout")
async def checkout(req: CheckoutReq) -> dict[str, Any]:
    cb: CircuitBreaker = app.state.payments_cb
    try:
        cb.before_call()
    except CircuitOpenError:
        CB_STATE_GAUGE.labels(target="payments").set(cb.state_code)
        return Response(
            content='{"detail":"Payments circuit open - fast-failing","circuit_state":"OPEN"}',
            status_code=503,
            media_type="application/json",
            headers={"X-Trace-Id": get_trace_id()},
        )

    try:
        async with app.state.payments_bh:
            resp = await app.state.http.post(
                f"{PAYMENTS_URL}/payments/charge",
                json=req.model_dump(),
                headers={"X-Trace-Id": get_trace_id(), "X-Deadline-Ms": "300"},
                timeout=0.3,
            )
            if resp.status_code >= 500:
                cb.record_failure()
                CB_STATE_GAUGE.labels(target="payments").set(cb.state_code)
                raise HTTPException(status_code=502, detail="Payments returned 5xx")
            cb.record_success()
            CB_STATE_GAUGE.labels(target="payments").set(cb.state_code)
            return {**resp.json(), "circuit_state": cb.state}
    except BulkheadFullError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except httpx.TimeoutException as exc:
        cb.record_failure()
        CB_STATE_GAUGE.labels(target="payments").set(cb.state_code)
        raise HTTPException(status_code=504, detail="Payments timed out (300ms)") from exc
    except httpx.RequestError as exc:
        cb.record_failure()
        CB_STATE_GAUGE.labels(target="payments").set(cb.state_code)
        raise HTTPException(status_code=502, detail=f"Payments unreachable: {exc}") from exc
