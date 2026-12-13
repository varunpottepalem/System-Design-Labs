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
