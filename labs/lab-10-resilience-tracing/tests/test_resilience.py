"""Strict TDD tests for Rate Limiter, Circuit Breaker, Bulkhead Isolation, and Prometheus Metrics."""

from __future__ import annotations

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

EDGE_URL = os.getenv("EDGE_URL", "http://edge-api:8080")
PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8002")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")


@pytest.fixture(scope="module", autouse=True)
def wait_for_services() -> None:
    for url in (f"{EDGE_URL}/health/ready", f"{PAYMENTS_URL}/health/ready", f"{PROMETHEUS_URL}/-/ready"):
        for _ in range(30):
            try:
                if httpx.get(url, timeout=2.0).status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.4)


def test_token_bucket_burst_429_and_refill() -> None:
    tenant = f"tenant-rl-{uuid.uuid4().hex[:6]}"
    headers = {"X-Tenant-Id": tenant}

    statuses = [httpx.get(f"{EDGE_URL}/api/catalog", headers=headers, timeout=3.0).status_code for _ in range(6)]
    assert statuses[:5] == [200, 200, 200, 200, 200]
    assert statuses[5] == 429

    blocked = httpx.get(f"{EDGE_URL}/api/catalog", headers=headers, timeout=3.0)
    assert blocked.status_code == 429
    assert "retry-after" in blocked.headers

    time.sleep(0.6)  # Token bucket refills at 3 tokens/sec -> enough for >=1 token
    refilled = httpx.get(f"{EDGE_URL}/api/catalog", headers=headers, timeout=3.0)
    assert refilled.status_code == 200


def test_circuit_breaker_trips_fast_fails_and_recovers() -> None:
    # Ensure payments fails cleanly with 500
    assert httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 0, "fail": True}, timeout=3.0).status_code == 200

    tenant_headers = {"X-Tenant-Id": f"tenant-cb-{uuid.uuid4().hex[:6]}"}
    for _ in range(3):
        r = httpx.post(f"{EDGE_URL}/api/checkout", json={"amount_cents": 1000}, headers=tenant_headers, timeout=3.0)
        assert r.status_code in (502, 503, 504)

    # Breaker is now OPEN -> 4th call fast-fails in <30ms without calling payments
    t0 = time.perf_counter()
    fast_fail = httpx.post(
        f"{EDGE_URL}/api/checkout",
        json={"amount_cents": 1000},
        headers={"X-Tenant-Id": f"tenant-cb2-{uuid.uuid4().hex[:6]}"},
        timeout=3.0,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert fast_fail.status_code == 503
    assert fast_fail.json()["circuit_state"] == "OPEN"
    assert elapsed_ms < 50.0

    # Heal payments, wait for breaker cooldown (1.5s), probe closes breaker!
    httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 0, "fail": False}, timeout=3.0).raise_for_status()
    time.sleep(1.7)
    recovered = httpx.post(
        f"{EDGE_URL}/api/checkout",
        json={"amount_cents": 1000},
        headers={"X-Tenant-Id": f"tenant-cb3-{uuid.uuid4().hex[:6]}"},
        timeout=3.0,
    )
    assert recovered.status_code == 200
    assert recovered.json()["circuit_state"] == "CLOSED"


def test_bulkhead_isolates_catalog_during_payments_hang() -> None:
    # Reset payments to healthy then inject 2.5s hang
    httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 2500, "fail": False}, timeout=3.0).raise_for_status()

    def hit_checkout(i: int) -> int:
        r = httpx.post(
            f"{EDGE_URL}/api/checkout",
            json={"amount_cents": 500},
            headers={"X-Tenant-Id": f"chk-{i}"},
            timeout=5.0,
        )
        return r.status_code

    def hit_catalog(i: int) -> tuple[int, float]:
        t0 = time.perf_counter()
        r = httpx.get(
            f"{EDGE_URL}/api/catalog",
            headers={"X-Tenant-Id": f"cat-{i}"},
            timeout=5.0,
        )
        return r.status_code, (time.perf_counter() - t0) * 1000.0

    try:
        with ThreadPoolExecutor(max_workers=12) as pool:
            chk_futs = [pool.submit(hit_checkout, i) for i in range(6)]
            time.sleep(0.05)  # Let checkout requests saturate Bulkhead B
            cat_futs = [pool.submit(hit_catalog, i) for i in range(6)]

            cat_results = [f.result() for f in cat_futs]
            _ = [f.result() for f in chk_futs]

        for status, lat_ms in cat_results:
            assert status == 200
            assert lat_ms < 100.0
    finally:
        httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 0, "fail": False}, timeout=3.0)


def test_prometheus_scrapes_metrics_and_trace_header_propagates() -> None:
    r = httpx.get(
        f"{EDGE_URL}/api/catalog",
        headers={"X-Tenant-Id": f"prom-{uuid.uuid4().hex[:6]}", "X-Trace-Id": "trace-lab10-xyz"},
        timeout=3.0,
    )
    assert r.status_code == 200
    assert r.headers.get("x-trace-id") == "trace-lab10-xyz"

    metrics_text = httpx.get(f"{EDGE_URL}/metrics", timeout=3.0).text
    assert "http_requests_total" in metrics_text
    assert "circuit_breaker_state" in metrics_text

    # Wait up to 4s for Prometheus 2s scrape interval to ingest metric
    prom_ok = False
    for _ in range(8):
        q = httpx.get(f"{PROMETHEUS_URL}/api/v1/query", params={"query": "circuit_breaker_state"}, timeout=3.0).json()
        if q.get("status") == "success" and len(q["data"]["result"]) > 0:
            prom_ok = True
            break
        time.sleep(0.6)
    assert prom_ok
