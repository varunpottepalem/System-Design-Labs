"""Strict TDD contract, auth, API composition, and discovery tests (written BEFORE implementation)."""

from __future__ import annotations

import os
import time
import uuid

import httpx
import pytest

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://gateway:8080")


@pytest.fixture(scope="module")
def client() -> httpx.Client:
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as c:
        for _ in range(30):
            try:
                if c.get("/health/ready").status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.3)
        yield c


def test_gateway_health_probes(client: httpx.Client) -> None:
    live = client.get("/health/live")
    assert live.status_code == 200
    assert live.json()["status"] == "alive"

    ready = client.get("/health/ready")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"


def test_unauthenticated_and_invalid_jwt_rejected(client: httpx.Client) -> None:
    r_missing = client.get("/api/users/u-unknown/profile")
    assert r_missing.status_code == 401

    r_bad = client.get(
        "/api/users/u-unknown/profile",
        headers={"Authorization": "Bearer invalid.token.value"},
    )
    assert r_bad.status_code == 401


def test_discovery_registry_lists_active_replicas(client: httpx.Client) -> None:
    resp = client.get("/api/discovery/services")
    assert resp.status_code == 200
    services = resp.json()["services"]
    assert len(services.get("users", [])) >= 1
    orders_ids = {inst["instance_id"] for inst in services.get("orders", [])}
    assert {"orders-1", "orders-2"}.issubset(orders_ids)


def test_auth_api_composition_and_trace_propagation(client: httpx.Client) -> None:
    email = f"alice-{uuid.uuid4().hex[:6]}@example.com"
    reg = client.post("/api/auth/register", json={"email": email, "name": "Alice"})
    assert reg.status_code == 201
    user_id = reg.json()["id"]

    tok = client.post("/api/auth/token", json={"email": email})
    assert tok.status_code == 200
    jwt_token = tok.json()["access_token"]
    auth_headers = {"Authorization": f"Bearer {jwt_token}", "X-Trace-Id": "tdd-trace-001"}

    o1 = client.post("/api/orders", json={"item": "Mechanical Keyboard", "amount_cents": 12900}, headers=auth_headers)
    o2 = client.post("/api/orders", json={"item": "USB-C Hub", "amount_cents": 4900}, headers=auth_headers)
    assert o1.status_code == 201
    assert o2.status_code == 201

    prof = client.get(f"/api/users/{user_id}/profile", headers=auth_headers)
    assert prof.status_code == 200
    assert prof.headers.get("x-trace-id") == "tdd-trace-001"
    body = prof.json()
    assert body["trace_id"] == "tdd-trace-001"
    assert body["user"]["id"] == user_id
    assert body["user"]["email"] == email
    assert len(body["orders"]) == 2
    assert {o["item"] for o in body["orders"]} == {"Mechanical Keyboard", "USB-C Hub"}


def test_orders_load_balanced_across_discovered_replicas(client: httpx.Client) -> None:
    email = f"bob-{uuid.uuid4().hex[:6]}@example.com"
    reg = client.post("/api/auth/register", json={"email": email, "name": "Bob"})
    assert reg.status_code == 201
    user_id = reg.json()["id"]
    jwt_token = client.post("/api/auth/token", json={"email": email}).json()["access_token"]

    seen_instances: set[str] = set()
    for _ in range(10):
        r = client.get(
            f"/api/users/{user_id}/profile",
            headers={"Authorization": f"Bearer {jwt_token}"},
        )
        assert r.status_code == 200
        seen_instances.add(r.json()["served_by_orders_instance"])

    assert seen_instances == {"orders-1", "orders-2"}
