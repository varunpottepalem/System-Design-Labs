"""Strict TDD (RED phase): Integration tests written BEFORE multi-service deployment."""

from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest
import redis

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


def _wait_for_edge(timeout_s: float = 20.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = httpx.get(f"{EDGE_URL}/healthz", timeout=2.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.4)
    raise RuntimeError("Edge Nginx gateway did not become ready")


@pytest.fixture(scope="module", autouse=True)
def edge_ready() -> None:
    _wait_for_edge()


def test_shorten_idempotency_and_validation() -> None:
    with httpx.Client(base_url=EDGE_URL, timeout=5.0) as client:
        bad = client.post(
            "/v1/shorten",
            json={"long_url": "ftp://invalid-scheme"},
            headers={"X-Tenant-Id": "t-valid"},
        )
        assert bad.status_code == 422

        idem = f"idem-{int(time.time() * 1000)}"
        r1 = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/system-design"},
            headers={"X-Tenant-Id": "t-idem", "Idempotency-Key": idem},
        )
        assert r1.status_code in (200, 201)
        code1 = r1.json()["short_code"]

        r2 = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/system-design"},
            headers={"X-Tenant-Id": "t-idem", "Idempotency-Key": idem},
        )
        assert r2.status_code in (200, 201)
        assert r2.json()["short_code"] == code1

        alias = f"custom-{int(time.time() * 1000)}"
        a1 = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/a", "custom_alias": alias},
            headers={"X-Tenant-Id": "t-alias"},
        )
        assert a1.status_code == 201
        a2 = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/b", "custom_alias": alias},
            headers={"X-Tenant-Id": "t-alias"},
        )
        assert a2.status_code == 409


def test_redirect_uses_302_cache_and_negative_cache() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as client:
        res = client.post(
            "/v1/shorten",
            json={"long_url": "https://docs.python.org/3/"},
            headers={"X-Tenant-Id": "t-cache"},
        )
        code = res.json()["short_code"]
        rconn.delete(f"url:{code}")

        g1 = client.get(f"/{code}")
        assert g1.status_code == 302
        assert g1.headers["Location"] == "https://docs.python.org/3/"
        assert g1.headers.get("X-Cache") in ("MISS", "SINGLEFLIGHT")

        g2 = client.get(f"/{code}")
        assert g2.status_code == 302
        assert g2.headers.get("X-Cache") == "HIT"

        missing = f"missing_{int(time.time() * 1000)}"
        n1 = client.get(f"/{missing}")
        assert n1.status_code == 404
        n2 = client.get(f"/{missing}")
        assert n2.status_code == 404
        assert n2.headers.get("X-Cache") == "NEGATIVE"


def test_ttl_expiration_returns_410_and_rate_limit_429() -> None:
    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as client:
        exp = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/ephemeral", "ttl_seconds": 1},
            headers={"X-Tenant-Id": "t-ttl"},
        )
        code = exp.json()["short_code"]
        time.sleep(1.3)
        g_exp = client.get(f"/{code}")
        assert g_exp.status_code == 410

        statuses = []
        for idx in range(25):
            r = client.post(
                "/v1/shorten",
                json={"long_url": f"https://example.com/rl/{idx}"},
                headers={"X-Tenant-Id": "t-burst-limit"},
            )
            statuses.append(r.status_code)
        assert 429 in statuses


def test_singleflight_stampede_protection() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as client:
        res = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/viral-stampede"},
            headers={"X-Tenant-Id": "t-sf"},
        )
        code = res.json()["short_code"]

    async def fire_burst() -> list[int]:
        rconn.delete(f"url:{code}")
        async with httpx.AsyncClient(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as ac:
            before = await ac.get("/v1/internal/redirect-stats")
            db_before = before.json()["total_db_fallbacks"]
            tasks = [ac.get(f"/{code}") for _ in range(30)]
            resps = await asyncio.gather(*tasks)
            after = await ac.get("/v1/internal/redirect-stats")
            db_after = after.json()["total_db_fallbacks"]
            assert all(x.status_code == 302 for x in resps)
            # With 2 redirect replicas + singleflight lock, DB hits must be <= 2 instead of 30
            assert (db_after - db_before) <= 2
            return [x.status_code for x in resps]

    asyncio.run(fire_burst())


def test_async_redpanda_hll_cms_and_duckdb_analytics() -> None:
    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as client:
        res = client.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/analytics-target"},
            headers={"X-Tenant-Id": "t-ana"},
        )
        code = res.json()["short_code"]

        ips_and_countries = [
            ("10.0.1.1", "US"),
            ("10.0.1.2", "US"),
            ("10.0.1.3", "IN"),
            ("10.0.1.4", "DE"),
        ]
        for round_i in range(3):
            for ip, country in ips_and_countries:
                g = client.get(
                    f"/{code}",
                    headers={"X-Forwarded-For": ip, "X-Country": country},
                )
                assert g.status_code == 302

        deadline = time.time() + 15.0
        stats = {}
        while time.time() < deadline:
            r = client.get(f"/v1/analytics/{code}")
            if r.status_code == 200 and r.json().get("total_clicks", 0) >= 12:
                stats = r.json()
                break
            time.sleep(0.4)

        assert stats.get("total_clicks", 0) >= 12
        assert 3 <= stats.get("unique_visitors_hll", 0) <= 5
        assert stats.get("cms_estimate", 0) >= 12
        assert stats.get("top_countries", {}).get("US", 0) >= 6


def test_observability_prometheus_jaeger_and_async_redpanda_traces() -> None:
    prom_url = os.getenv("PROM_URL", "http://prometheus:9090")
    jaeger_url = os.getenv("JAEGER_URL", "http://jaeger:16686")

    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as c:
        res = c.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/obs-trace-target"},
            headers={"X-Tenant-Id": "t-obs"},
        )
        assert res.status_code == 201
        assert len(res.headers.get("X-Trace-Id", "")) == 32
        code = res.json()["short_code"]

        redir = c.get(f"/{code}", headers={"X-Forwarded-For": "10.9.9.9", "X-Country": "US"})
        assert redir.status_code == 302
        assert len(redir.headers.get("X-Trace-Id", "")) == 32

    # 1. Verify Prometheus scraped HTTP RED metrics + analytics-worker async event counters
    deadline = time.time() + 15.0
    prom_services: set[str] = set()
    worker_events = 0.0
    while time.time() < deadline:
        r_http = httpx.get(f"{prom_url}/api/v1/query", params={"query": "http_requests_total"}, timeout=3.0)
        if r_http.status_code == 200:
            results = r_http.json().get("data", {}).get("result", [])
            prom_services = {item["metric"].get("service", "") for item in results}
        r_ev = httpx.get(f"{prom_url}/api/v1/query", params={"query": "async_events_processed_total"}, timeout=3.0)
        if r_ev.status_code == 200:
            ev_res = r_ev.json().get("data", {}).get("result", [])
            if ev_res:
                worker_events = float(ev_res[0]["value"][1])
        if {"shortener-svc", "redirect-svc"}.issubset(prom_services) and worker_events > 0:
            break
        time.sleep(0.5)

    assert {"shortener-svc", "redirect-svc"}.issubset(prom_services)
    assert worker_events > 0

    # 2. Verify Jaeger received multi-hop trace spanning redirect-svc -> Redpanda -> analytics-worker
    deadline = time.time() + 15.0
    linked_trace_found = False
    while time.time() < deadline:
        jr = httpx.get(f"{jaeger_url}/api/traces", params={"service": "redirect-svc", "limit": 20}, timeout=3.0)
        if jr.status_code == 200:
            for tr in jr.json().get("data", []):
                svcs = {p["serviceName"] for p in tr.get("processes", {}).values()}
                if {"redirect-svc", "analytics-worker"}.issubset(svcs):
                    linked_trace_found = True
                    break
        if linked_trace_found:
            break
        time.sleep(0.5)

    assert linked_trace_found is True, "Expected linked distributed trace from redirect-svc to analytics-worker in Jaeger"
