"""Production API Gateway: Edge JWT Verification, Service Discovery, API Composition & Failover."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any

import httpx
import jwt
import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from shared.discovery import ServiceDiscovery
from shared.logging_utils import get_logger, get_trace_id, set_trace_id

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "dev-secret")
DOWNSTREAM_TIMEOUT_S = 2.0

logger = get_logger("gateway")


class RegisterReq(BaseModel):
    email: str
    name: str


class TokenReq(BaseModel):
    email: str


class OrderReq(BaseModel):
    item: str
    amount_cents: int


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    app.state.discovery = ServiceDiscovery(app.state.redis)
    app.state.http = httpx.AsyncClient(timeout=DOWNSTREAM_TIMEOUT_S)
    logger.info("API Gateway started")
    try:
        yield
    finally:
        await app.state.http.aclose()
        await app.state.redis.aclose()
        logger.info("API Gateway stopped gracefully")


app = FastAPI(title="Lab 8 API Gateway", lifespan=lifespan)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = set_trace_id(request.headers.get("x-trace-id"))
    response: Response = await call_next(request)
    response.headers["X-Trace-Id"] = trace_id
    return response


def verify_jwt(request: Request) -> dict[str, Any]:
    auth = request.headers.get("authorization", "")
    if not auth.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")
    token = auth.split(" ", 1)[1].strip()
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
    except jwt.PyJWTError as exc:
        raise HTTPException(status_code=401, detail="Invalid or expired token") from exc


async def _call_service(
    app_ref: FastAPI,
    service_name: str,
    method: str,
    path: str,
    *,
    json_body: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    extra_headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Discover healthy instances via RR and passively failover if a replica just died before TTL."""
    candidates = await app_ref.state.discovery.pick_ordered(service_name)
    if not candidates:
        raise HTTPException(status_code=503, detail=f"No healthy instances for {service_name}")

    headers = {"X-Trace-Id": get_trace_id(), **(extra_headers or {})}
    last_exc: Exception | None = None
    for inst in candidates:
        try:
            resp = await app_ref.state.http.request(
                method,
                f"{inst['url']}{path}",
                json=json_body,
                params=params,
                headers=headers,
            )
            return resp
        except httpx.RequestError as exc:
            last_exc = exc
            logger.warning(
                "Downstream instance unreachable, failing over",
                extra={"extra_fields": {"service": service_name, "instance_id": inst["instance_id"], "err": str(exc)}},
            )
    raise HTTPException(status_code=503, detail=f"All {service_name} instances failed: {last_exc}")


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive", "service": "gateway"}


@app.get("/health/ready")
async def health_ready() -> dict[str, Any]:
    await app.state.redis.ping()
    users_inst = await app.state.discovery.get_instances("users")
    orders_inst = await app.state.discovery.get_instances("orders")
    if not users_inst or not orders_inst:
        raise HTTPException(status_code=503, detail="Downstream services not yet registered")
    return {
        "status": "ready",
        "discovered": {"users": len(users_inst), "orders": len(orders_inst)},
    }


@app.get("/api/discovery/services")
async def discovery_services() -> dict[str, Any]:
    return {"services": await app.state.discovery.list_all()}


@app.post("/api/auth/register", status_code=201)
async def register(req: RegisterReq) -> dict[str, Any]:
    resp = await _call_service(app, "users", "POST", "/users", json_body=req.model_dump())
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail=resp.json().get("detail"))
    return resp.json()


@app.post("/api/auth/token")
async def login(req: TokenReq) -> dict[str, Any]:
    resp = await _call_service(app, "users", "POST", "/auth/token", json_body=req.model_dump())
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail=resp.json().get("detail"))
    return resp.json()


@app.post("/api/orders", status_code=201)
async def create_order(req: OrderReq, claims: dict[str, Any] = Depends(verify_jwt)) -> dict[str, Any]:
    resp = await _call_service(
        app,
        "orders",
        "POST",
        "/orders",
        json_body=req.model_dump(),
        extra_headers={"X-User-Id": str(claims["sub"])},
    )
    if resp.status_code >= 400:
        raise HTTPException(status_code=resp.status_code, detail=resp.json().get("detail"))
    return resp.json()


@app.get("/api/users/{user_id}/profile")
async def get_profile(user_id: str, claims: dict[str, Any] = Depends(verify_jwt)) -> dict[str, Any]:
    if claims["sub"] != user_id:
        raise HTTPException(status_code=403, detail="Forbidden for other user's profile")

    user_resp, orders_resp = await asyncio.gather(
        _call_service(app, "users", "GET", f"/users/{user_id}"),
        _call_service(app, "orders", "GET", "/orders", params={"user_id": user_id}),
    )
    if user_resp.status_code >= 400:
        raise HTTPException(status_code=user_resp.status_code, detail=user_resp.json().get("detail"))
    if orders_resp.status_code >= 400:
        raise HTTPException(status_code=orders_resp.status_code, detail=orders_resp.json().get("detail"))

    orders_data = orders_resp.json()
    return {
        "trace_id": get_trace_id(),
        "user": user_resp.json(),
        "orders": orders_data["orders"],
        "served_by_orders_instance": orders_data["served_by"],
    }
