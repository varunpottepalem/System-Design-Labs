"""FAISS Two-Tower Retrieval + MMoE Ranker + Calibrated eCPM Auction + MAB & PSI."""

from __future__ import annotations

import os
import numpy as np
import faiss
import redis
from fastapi import FastAPI
from pydantic import BaseModel

from services.ranking_svc.ml_core import (
    ThompsonMAB,
    compute_mmoe_utility,
    compute_psi,
)
from shared.observability import instrument_fastapi

REDIS_URL = os.environ["REDIS_URL"]
r_client = redis.Redis.from_url(
    REDIS_URL,
    decode_responses=True,
    socket_connect_timeout=0.25,
    socket_timeout=0.25,
)

app = FastAPI(title="RecSys Retrieval, MMoE & Ad Auction Service")
instrument_fastapi(app, "ranking-svc")

# Seed base Two-Tower FAISS item catalog (quality items + clickbait traps)
rng = np.random.default_rng(42)
DIM = 16
CATALOG: dict[str, dict] = {
    "vid-qual-1": {"item_id": "vid-qual-1", "title": "Distributed Consensus Illustrated", "is_clickbait": False, "p_click": 0.42, "p_watch": 0.84, "p_hide": 0.01},
    "vid-qual-2": {"item_id": "vid-qual-2", "title": "High Throughput Caching Internals", "is_clickbait": False, "p_click": 0.38, "p_watch": 0.78, "p_hide": 0.02},
    "vid-qual-3": {"item_id": "vid-qual-3", "title": "GPU KV Cache PagedAttention Deep Dive", "is_clickbait": False, "p_click": 0.40, "p_watch": 0.81, "p_hide": 0.01},
    "vid-bait-1": {"item_id": "vid-bait-1", "title": "YOU WONT BELIEVE THIS ONE TRICK!!!", "is_clickbait": True, "p_click": 0.90, "p_watch": 0.05, "p_hide": 0.55},
    "vid-bait-2": {"item_id": "vid-bait-2", "title": "SHOCKING REVEAL WATCH NOW", "is_clickbait": True, "p_click": 0.88, "p_watch": 0.04, "p_hide": 0.50},
}
CATALOG_IDS = list(CATALOG.keys())
ITEM_VECS = rng.normal(0.0, 1.0, size=(len(CATALOG_IDS), DIM)).astype(np.float32)
faiss.normalize_L2(ITEM_VECS)
FAISS_INDEX = faiss.IndexFlatIP(DIM)
FAISS_INDEX.add(ITEM_VECS)

MAB_ROUTER = ThompsonMAB(true_ctrs={"ranker_A": 0.05, "ranker_B": 0.14}, seed=42)
PSI_BASELINE = np.random.default_rng(7).normal(0.0, 1.0, size=1000)


class RegisterItemReq(BaseModel):
    item_id: str
    title: str
    is_clickbait: bool = False


class RankReq(BaseModel):
    user_id: str
    timeline_ids: list[str] = []
    celeb_ids: list[str] = []


class PsiReq(BaseModel):
    shift: float = 0.0


@app.post("/v1/rank/register")
def register_item(req: RegisterItemReq) -> dict:
    if req.item_id not in CATALOG:
        CATALOG[req.item_id] = {
            "item_id": req.item_id,
            "title": req.title,
            "is_clickbait": req.is_clickbait,
            "p_click": 0.45,
            "p_watch": 0.82,
            "p_hide": 0.01,
        }
    return {"registered": req.item_id}


@app.post("/v1/rank")
def rank_feed_and_ads(req: RankReq) -> dict:
    # 1. Hydrate user affinity from Redis Feature Store; gracefully degrade if Redis unreachable
    feature_mode = "redis_online"
    user_boost = 0.02
    try:
        cached = r_client.get(f"fs:user:{req.user_id}")
        if cached is not None:
            user_boost = float(cached)
        else:
            r_client.set(f"fs:user:{req.user_id}", "0.03", ex=300)
    except redis.RedisError:
        feature_mode = "fallback_priors"
        user_boost = 0.01

    # 2. Two-Tower FAISS ANN retrieval + merge timeline + celebrity fan-in
    q = np.ones((1, DIM), dtype=np.float32)
    faiss.normalize_L2(q)
    _dists, idxs = FAISS_INDEX.search(q, k=min(5, len(CATALOG_IDS)))
    cand_ids = [CATALOG_IDS[i] for i in idxs[0] if i >= 0]
    for cid in req.timeline_ids + req.celeb_ids:
        if cid in CATALOG and cid not in cand_ids:
            cand_ids.append(cid)

    # 3. MMoE Multi-Objective scoring (Click + Watch - Hide)
    arm = MAB_ROUTER.select_arm()
    scored_feed = []
    for cid in cand_ids:
        item = CATALOG[cid]
        util = compute_mmoe_utility(
            item["p_click"] + user_boost,
            item["p_watch"] + (0.02 if arm == "ranker_B" else 0.0),
            item["p_hide"],
        )
        scored_feed.append({**item, "utility": util})
    scored_feed.sort(key=lambda x: x["utility"], reverse=True)

    # 4. Calibrated Ad Auction (eCPM = calibrated_pCTR * bid * 1000)
    ads_raw = [
        {"ad_id": "ad-cloud", "calibrated_pctr": 0.042, "bid": 4.50},
        {"ad_id": "ad-db", "calibrated_pctr": 0.085, "bid": 3.20},
        {"ad_id": "ad-gpu", "calibrated_pctr": 0.030, "bid": 2.00},
    ]
    for ad in ads_raw:
        ad["calibrated_ecpm"] = round(ad["calibrated_pctr"] * ad["bid"] * 1000.0, 2)
    ads_raw.sort(key=lambda a: a["calibrated_ecpm"], reverse=True)

    return {
        "user_id": req.user_id,
        "mab_arm": arm,
        "feature_store_mode": feature_mode,
        "feed": scored_feed,
        "ads": ads_raw,
    }


@app.post("/v1/monitor/psi-check")
def check_psi(req: PsiReq) -> dict:
    cur = np.random.default_rng(99).normal(req.shift, 1.0, size=1000)
    psi = compute_psi(PSI_BASELINE, cur)
    return {"psi": psi, "alert": psi > 0.25}
