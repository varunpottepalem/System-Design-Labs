"""AI Gateway: Safety Cascade, Redis TPM Bucket, ACL Semantic Cache, PD Evals & Prometheus."""

from __future__ import annotations

import json
import os
import time

import httpx
import numpy as np
import redis
from fastapi import FastAPI, HTTPException, Response
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from pydantic import BaseModel

from shared.llm_client import LLMClient
from shared.observability import get_outgoing_headers, instrument_fastapi
from services.ai_gateway.embedder import embed_text
from services.ai_gateway.safety import SafetyCascade
from services.inference_sim.scheduler import compare_colocated_vs_disaggregated

REDIS_URL = os.environ["REDIS_URL"]
RAG_AGENT_URL = os.getenv("RAG_AGENT_URL", "http://rag-agent-svc:8002")

TPM_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])
if tokens == nil then
  tokens = capacity
  last_ts = now_ms
else
  local elapsed = math.max(0, now_ms - last_ts)
  tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
  last_ts = now_ms
end
if tokens < cost then
  redis.call('HMSET', key, 'tokens', tokens, 'ts', last_ts)
  redis.call('PEXPIRE', key, 60000)
  return {0, math.floor(tokens)}
end
tokens = tokens - cost
redis.call('HMSET', key, 'tokens', tokens, 'ts', last_ts)
redis.call('PEXPIRE', key, 60000)
return {1, math.floor(tokens)}
"""

REQ_COUNTER = Counter("c5_gateway_requests_total", "Total assistant gateway requests", ["status"])
BLOCK_COUNTER = Counter("c5_safety_blocks_total", "Blocked unsafe prompts", ["tier"])
CACHE_HIT_COUNTER = Counter("c5_cache_hits_total", "ACL semantic cache hits")

r_client = redis.Redis.from_url(
    REDIS_URL,
    decode_responses=True,
    socket_connect_timeout=0.25,
    socket_timeout=0.25,
)
safety = SafetyCascade(LLMClient())
app = FastAPI(title="Enterprise AI Gateway")
instrument_fastapi(app, "ai-gateway")


class QueryReq(BaseModel):
    tenant_id: str
    user_groups: list[str]
    prompt: str
    tpm_limit: int = 10_000


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/v1/assistant/query")
def query_assistant(req: QueryReq) -> dict:
    # 1. Outer Redis TPM Token Bucket (gracefully bypassed if Redis is down)
    redis_ok = True
    try:
        tpm_script = r_client.register_script(TPM_LUA)
        now_ms = int(time.time() * 1000)
        est_tokens = max(25, len(req.prompt.split()) + 30)
        allowed, _ = tpm_script(
            keys=[f"tpm:{req.tenant_id}"],
            args=[req.tpm_limit, req.tpm_limit / 60_000.0, est_tokens, now_ms],
        )
        if not int(allowed):
            REQ_COUNTER.labels(status="429").inc()
            raise HTTPException(status_code=429, detail="TPM rate limit exceeded")
    except redis.RedisError:
        redis_ok = False

    # 2. 3-Tier Cascaded Safety Funnel (runs even if Redis is offline!)
    verdict = safety.evaluate(req.prompt)
    if not verdict.allowed:
        BLOCK_COUNTER.labels(tier=str(verdict.tier)).inc()
        REQ_COUNTER.labels(status="403").inc()
        raise HTTPException(status_code=403, detail=f"Blocked by Safety Tier {verdict.tier}: {verdict.reason}")

    # 3. Tenant & Permission-scoped Semantic Cache
    acl_sig = ",".join(sorted(set(req.user_groups)))
    q_vec = np.array(embed_text(req.prompt), dtype=np.float32)
    cache_key = f"semcache:{req.tenant_id}:{acl_sig}"

    if redis_ok:
        try:
            for raw_entry in r_client.lrange(cache_key, 0, 50):
                entry = json.loads(raw_entry)
                cos = float(np.dot(q_vec, np.array(entry["vec"], dtype=np.float32)))
                if cos >= 0.92:
                    CACHE_HIT_COUNTER.inc()
                    REQ_COUNTER.labels(status="200_hit").inc()
                    return {**entry["payload"], "cache_hit": True}
        except redis.RedisError:
            redis_ok = False

    # 3. Pre-Filtered ACL Hybrid RAG + LLM Synthesis
    rag_res = httpx.post(
        f"{RAG_AGENT_URL}/v1/rag/answer",
        json={"user_groups": req.user_groups, "prompt": req.prompt},
        headers=get_outgoing_headers(),
        timeout=10.0,
    )
    rag_res.raise_for_status()
    out = rag_res.json()
    out["cache_hit"] = False
    out["redis_mode"] = "online" if redis_ok else "bypass_fallback"

    if redis_ok:
        try:
            r_client.lpush(cache_key, json.dumps({"vec": q_vec.tolist(), "payload": out}))
            r_client.ltrim(cache_key, 0, 49)
        except redis.RedisError:
            pass

    REQ_COUNTER.labels(status="200_miss").inc()
    return out


@app.post("/v1/evals/run")
def run_evals() -> dict:
    coloc, disagg = compare_colocated_vs_disaggregated(seed=42)
    pd_ok = (disagg["tpot_p95_ms"] <= 35.0) and (disagg["slo_violation_pct"] == 0.0) and (coloc["tpot_p99_ms"] > 120.0)

    dpo_res = httpx.post(f"{RAG_AGENT_URL}/v1/evals/seed_dpo", headers=get_outgoing_headers(), timeout=5.0)
    dpo_res.raise_for_status()
    dpo_count = dpo_res.json()["dpo_pairs_logged"]

    checks = [pd_ok, dpo_count >= 2]
    passed = sum(1 for c in checks if c)
    return {
        "passed": passed,
        "total": len(checks),
        "pass_rate_pct": round((passed / len(checks)) * 100.0, 1),
        "dpo_pairs_logged": dpo_count,
        "pd_colocated_p99_ms": coloc["tpot_p99_ms"],
        "pd_disaggregated_p99_ms": disagg["tpot_p99_ms"],
    }
