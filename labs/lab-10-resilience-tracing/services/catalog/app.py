"""Healthy Catalog Microservice supporting X-Trace-Id & X-Deadline-Ms."""

from __future__ import annotations

import asyncio
from fastapi import FastAPI, Header, HTTPException, Request, Response

from shared.logging_utils import get_logger, set_trace_id

logger = get_logger("catalog")
app = FastAPI(title="Lab 10 Catalog Service")


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "catalog"}


@app.get("/health/ready")
async def health_ready() -> dict[str, str]:
    return {"status": "ready", "service": "catalog"}


@app.get("/catalog/items")
async def list_items(x_deadline_ms: str | None = Header(default=None)) -> dict:
    if x_deadline_ms is not None and float(x_deadline_ms) <= 0:
        raise HTTPException(status_code=408, detail="Upstream deadline expired")
    await asyncio.sleep(0.005)
    return {"items": [{"sku": "laptop-pro", "price_cents": 199900}]}
