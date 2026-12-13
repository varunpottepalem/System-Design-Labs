"""Strict TDD (RED phase): E2E Integration tests BEFORE RecSys/Ads services."""

from __future__ import annotations

import os
import time

import httpx
import pytest

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")


def _wait_for_edge(timeout_s: float = 25.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = httpx.get(f"{EDGE_URL}/healthz", timeout=2.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("RecSys Feed Gateway did not become ready")


@pytest.fixture(scope="module", autouse=True)
def edge_ready() -> None:
    _wait_for_edge()


def test_hybrid_celebrity_fanin_faiss_mmoe_and_calibrated_ad_auction() -> None:
    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        # 1. Subscribe user-7 to normal creator 'creator-norm' and celebrity 'celeb-star'
        c.post("/v1/creators/post", json={
            "creator_id": "creator-norm",
            "item_id": "vid-norm-1",
            "title": "System Design Caching Guide",
            "is_celebrity": False,
            "followers": ["user-7"],
        }).raise_for_status()

        c.post("/v1/creators/post", json={
            "creator_id": "celeb-star",
            "item_id": "vid-celeb-1",
            "title": "Celebrity Keynote AI Infra",
            "is_celebrity": True,
            "followers": ["user-7"],  # merged via fan-in on read, not written to 1M timelines
        }).raise_for_status()

        # 2. Fetch personalized feed + ad auction
        r = c.get("/v1/feed/user-7", params={"following_celebs": "celeb-star"})
        assert r.status_code == 200
        data = r.json()
        feed_ids = [x["item_id"] for x in data["feed"]]
        assert "vid-celeb-1" in feed_ids
        assert "vid-norm-1" in feed_ids
        # Clickbait items must not dominate top-3 when quality items exist
        top3_flags = [x["is_clickbait"] for x in data["feed"][:3]]
        assert sum(top3_flags) == 0

        # Ads strictly ordered by calibrated eCPM descending
        ecpms = [ad["calibrated_ecpm"] for ad in data["ads"]]
        assert len(ecpms) >= 2
        assert ecpms == sorted(ecpms, reverse=True)
        assert data["mab_arm"] in ("ranker_A", "ranker_B")


def test_skew_salted_stream_and_psi_drift_monitor() -> None:
    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        # 1. Emit 32 engagement events for a hot viral creator using salted partition keys
        for i in range(32):
            c.post("/v1/events/engagement", json={
                "creator_id": "viral-celeb-99",
                "item_id": "vid-viral-1",
                "user_id": f"u-{i}",
                "event_type": "view",
            }).raise_for_status()

        deadline = time.time() + 15.0
        agg_views = 0
        while time.time() < deadline:
            res = c.get("/v1/creators/viral-celeb-99/stats").json()
            agg_views = res["total_views"]
            if agg_views >= 32:
                break
            time.sleep(0.4)
        assert agg_views >= 32

        # 2. Check PSI Drift detector fires alert on distribution shift
        drift = c.post("/v1/monitor/psi-check", json={"shift": 1.35}).json()
        assert drift["psi"] > 0.25
        assert drift["alert"] is True

        # 3. Verify Prometheus RED metrics & Jaeger multi-service HTTP + Redpanda traces
        prom_url = os.getenv("PROM_URL", "http://prometheus:9090")
        jaeger_url = os.getenv("JAEGER_URL", "http://jaeger:16686")
        deadline = time.time() + 15.0
        prom_ok = False
        http_trace = False
        stream_trace = False
        while time.time() < deadline:
            pr = httpx.get(f"{prom_url}/api/v1/query", params={"query": "http_requests_total"}, timeout=3.0)
            pe = httpx.get(f"{prom_url}/api/v1/query", params={"query": "async_events_processed_total"}, timeout=3.0)
            if pr.status_code == 200 and pe.status_code == 200:
                svcs = {x["metric"].get("service", "") for x in pr.json().get("data", {}).get("result", [])}
                ev_res = pe.json().get("data", {}).get("result", [])
                if {"feed-api", "ranking-svc"}.issubset(svcs) and ev_res and float(ev_res[0]["value"][1]) > 0:
                    prom_ok = True
            jr = httpx.get(f"{jaeger_url}/api/traces", params={"service": "feed-api", "limit": 30}, timeout=3.0)
            if jr.status_code == 200:
                for tr in jr.json().get("data", []):
                    tr_svcs = {p["serviceName"] for p in tr.get("processes", {}).values()}
                    if {"feed-api", "ranking-svc"}.issubset(tr_svcs):
                        http_trace = True
                    if {"feed-api", "stream-worker"}.issubset(tr_svcs):
                        stream_trace = True
            if prom_ok and http_trace and stream_trace:
                break
            time.sleep(0.5)

        assert prom_ok is True
        assert http_trace is True
        assert stream_trace is True
