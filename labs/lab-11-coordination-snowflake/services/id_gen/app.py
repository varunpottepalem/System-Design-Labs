"""Snowflake 64-bit ID Microservice."""

from __future__ import annotations

import os
from fastapi import FastAPI, HTTPException, Query, Request, Response

from service.snowflake import ClockRollbackError, SnowflakeGenerator
from shared.logging_utils import get_logger, set_trace_id

WORKER_ID = int(os.getenv("WORKER_ID", "0"))
logger = get_logger("id-gen")
gen = SnowflakeGenerator(worker_id=WORKER_ID)

app = FastAPI(title="Lab 11 Snowflake ID Service")


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
def health_live() -> dict:
    return {"status": "alive", "worker_id": WORKER_ID}


@app.get("/health/ready")
def health_ready() -> dict:
    return {"status": "ready", "worker_id": WORKER_ID}


@app.get("/ids/next")
def next_id() -> dict:
    try:
        sid = gen.next_id()
    except ClockRollbackError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {
        "id": sid,
        "worker_id": (sid >> 12) & 0x3FF,
        "sequence": sid & 0xFFF,
    }


@app.get("/ids/batch")
def next_batch(count: int = Query(100, ge=1, le=10000)) -> dict:
    try:
        ids = [gen.next_id() for _ in range(count)]
    except ClockRollbackError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {"count": len(ids), "ids": ids}


@app.post("/ids/test-rollback")
def test_clock_rollback(drift_ms: int = Query(25, ge=1, le=5000)) -> dict:
    # Isolated generator whose clock jumps backward by drift_ms on call #2
    ticks = [1_735_689_601_000, 1_735_689_601_000 - drift_ms]
    idx = 0

    def fake_clock() -> int:
        nonlocal idx
        val = ticks[min(idx, len(ticks) - 1)]
        idx += 1
        return val

    isolated = SnowflakeGenerator(worker_id=WORKER_ID, clock_ms_fn=fake_clock)
    isolated.next_id()
    try:
        isolated.next_id()
        return {"status": "tolerated"}
    except ClockRollbackError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
