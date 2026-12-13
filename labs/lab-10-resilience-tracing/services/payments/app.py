"""Chaos-Configurable Payments Microservice honoring X-Deadline-Ms."""

from __future__ import annotations

import asyncio
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel

from shared.logging_utils import get_logger, set_trace_id

logger = get_logger("payments")
app = FastAPI(title="Lab 10 Chaos Payments Service")

chaos_state = {"delay_ms": 0, "fail": False}


class ChaosModeReq(BaseModel):
    delay_ms: int = 0
    fail: bool = False


class ChargeReq(BaseModel):
    amount_cents: int


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "payments"}


@app.get("/health/ready")
async def health_ready() -> dict[str, str]:
    return {"status": "ready", "service": "payments"}


@app.post("/chaos/mode")
async def set_chaos_mode(req: ChaosModeReq) -> dict:
    chaos_state["delay_ms"] = req.delay_ms
    chaos_state["fail"] = req.fail
    logger.warning("Chaos mode updated", extra={"extra_fields": dict(chaos_state)})
    return dict(chaos_state)


@app.post("/payments/charge")
async def charge(req: ChargeReq, x_deadline_ms: str | None = Header(default=None)) -> dict:
    if x_deadline_ms is not None and float(x_deadline_ms) <= 0:
        raise HTTPException(status_code=408, detail="Deadline already expired")

    if chaos_state["delay_ms"] > 0:
        await asyncio.sleep(chaos_state["delay_ms"] / 1000.0)
    if chaos_state["fail"]:
        raise HTTPException(status_code=500, detail="Simulated downstream payment failure")
    return {"charged": True, "amount_cents": req.amount_cents}
