"""AI Gateway: Redis TPM Token Bucket + Permission-Scoped Semantic Cache."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

import numpy as np
import redis

from shared.llm_client import LLMClient
from src.embedder import embed_text


# Atomic Redis Lua token bucket for Tokens-Per-Minute (TPM) enforcement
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
  redis.call('PEXPIRE', key, 120000)
  return {0, math.floor(tokens)}
end

tokens = tokens - cost
redis.call('HMSET', key, 'tokens', tokens, 'ts', last_ts)
redis.call('PEXPIRE', key, 120000)
return {1, math.floor(tokens)}
"""


@dataclass
class GatewayResponse:
    status: int
    cache_hit: bool
    provider: str
    content: str
    tokens_charged: int
    latency_ms: float
    acl_sig: str


class AIGateway:
    """Rate-limits by TPM and caches replies partitioned strictly by user ACL signature."""

    def __init__(self, redis_url: str, llm_client: LLMClient | None = None) -> None:
        self.r = redis.Redis.from_url(redis_url, decode_responses=True)
        self.tpm_script = self.r.register_script(TPM_LUA)
        self.llm = llm_client or LLMClient()

    def reset(self) -> None:
        self.r.flushdb()

    def check_tpm(self, tenant_id: str, est_tokens: int, tpm_limit: int = 500) -> tuple[bool, int]:
        now_ms = int(time.time() * 1000)
        refill_per_ms = tpm_limit / 60_000.0
        allowed, remaining = self.tpm_script(
            keys=[f"tpm:{tenant_id}"],
            args=[tpm_limit, refill_per_ms, est_tokens, now_ms],
        )
        return bool(int(allowed)), int(remaining)

    @staticmethod
    def _acl_signature(user_groups: list[str]) -> str:
        return ",".join(sorted(set(user_groups)))

    def handle_query(
        self,
        tenant_id: str,
        user_groups: list[str],
        prompt: str,
        rag_context: str = "",
        tpm_limit: int = 500,
        sim_threshold: float = 0.90,
    ) -> GatewayResponse:
        t0 = time.perf_counter()
        acl_sig = self._acl_signature(user_groups)
        q_vec = np.array(embed_text(prompt), dtype=np.float32)

        # 1. Permission-scoped Semantic Cache lookup
        cache_key = f"semcache:{acl_sig}"
        entries = self.r.lrange(cache_key, 0, 50)
        for raw_item in entries:
            item = json.loads(raw_item)
            cached_vec = np.array(item["vec"], dtype=np.float32)
            cos = float(np.dot(q_vec, cached_vec))
            if cos >= sim_threshold:
                ms = (time.perf_counter() - t0) * 1000.0
                return GatewayResponse(
                    status=200,
                    cache_hit=True,
                    provider="redis-semantic-cache",
                    content=item["reply"],
                    tokens_charged=0,
                    latency_ms=round(ms, 2),
                    acl_sig=acl_sig,
                )

        # 2. Enforce Redis TPM token bucket ONLY on cache miss (saves TPM quota on cache hits!)
        est_tokens = max(20, len(prompt.split()) + len(rag_context.split()) + 40)
        allowed, _remaining = self.check_tpm(tenant_id, est_tokens=est_tokens, tpm_limit=tpm_limit)
        if not allowed:
            ms = (time.perf_counter() - t0) * 1000.0
            return GatewayResponse(
                status=429,
                cache_hit=False,
                provider="tpm-rate-limiter",
                content="429 Too Many Requests: TPM token budget exhausted",
                tokens_charged=0,
                latency_ms=round(ms, 2),
                acl_sig=acl_sig,
            )

        # 3. Call LLM (Groq when GROQ_API_KEY configured, else deterministic offline fallback)
        full_prompt = f"Context:\n{rag_context}\n\nQuestion: {prompt}" if rag_context else prompt
        if self.llm.is_live_groq:
            try:
                resp = self.llm.chat(full_prompt, max_tokens=128)
            except RuntimeError:
                resp = self.llm._offline_mock(full_prompt, "gateway", 128)
        else:
            time.sleep(0.020)  # simulate realistic ~20ms+ generation floor in offline mode
            resp = self.llm._offline_mock(full_prompt, "gateway", 128)

        # Store in ACL-partitioned Semantic Cache
        payload = json.dumps({"prompt": prompt, "vec": q_vec.tolist(), "reply": resp.content})
        self.r.lpush(cache_key, payload)
        self.r.ltrim(cache_key, 0, 49)

        ms = (time.perf_counter() - t0) * 1000.0
        total_toks = resp.prompt_tokens + resp.completion_tokens
        return GatewayResponse(
            status=200,
            cache_hit=False,
            provider=resp.provider,
            content=resp.content,
            tokens_charged=total_toks,
            latency_ms=round(ms, 2),
            acl_sig=acl_sig,
        )
