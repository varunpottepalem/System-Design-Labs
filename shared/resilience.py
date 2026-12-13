"""Production Resilience Primitives: Redis Lua Token Bucket, Circuit Breaker, and Bulkhead."""

from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass

import redis.asyncio as aioredis

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil or last_ts == nil then
    tokens = capacity
    last_ts = now_ms
else
    local elapsed_s = math.max(0, (now_ms - last_ts) / 1000.0)
    tokens = math.min(capacity, tokens + elapsed_s * refill_rate)
    last_ts = now_ms
end

local allowed = 0
local retry_after = 0.0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    retry_after = (cost - tokens) / refill_rate
end

redis.call("HMSET", key, "tokens", tokens, "ts", last_ts)
redis.call("PEXPIRE", key, math.ceil((capacity / refill_rate) * 2000) + 1000)
return {allowed, math.floor(tokens), tostring(retry_after)}
"""


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    remaining: int
    retry_after_s: float


class TokenBucketRateLimiter:
    """Atomic distributed Token Bucket backed by Redis Lua."""

    def __init__(self, redis_client: aioredis.Redis, capacity: int = 5, refill_rate: float = 3.0) -> None:
        self.redis = redis_client
        self.capacity = capacity
        self.refill_rate = refill_rate
        self._script = self.redis.register_script(TOKEN_BUCKET_LUA)

    async def allow(self, tenant_id: str, cost: int = 1) -> RateLimitResult:
        now_ms = int(time.time() * 1000)
        res = await self._script(
            keys=[f"rl:tb:{tenant_id}"],
            args=[self.capacity, self.refill_rate, now_ms, cost],
        )
        return RateLimitResult(
            allowed=bool(int(res[0])),
            remaining=int(res[1]),
            retry_after_s=round(float(res[2]), 3),
        )


class CircuitOpenError(RuntimeError):
    pass


class CircuitBreaker:
    """CLOSED (0) -> OPEN (1) -> HALF_OPEN (2) circuit breaker state machine."""

    STATE_CODES = {"CLOSED": 0, "OPEN": 1, "HALF_OPEN": 2}

    def __init__(self, failure_threshold: int = 3, reset_timeout_s: float = 1.5) -> None:
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._state = "CLOSED"
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_in_flight = False

    @property
    def state(self) -> str:
        if self._state == "OPEN" and (time.monotonic() - self._opened_at) >= self.reset_timeout_s:
            self._state = "HALF_OPEN"
            self._half_open_in_flight = False
        return self._state

    @property
    def state_code(self) -> int:
        return self.STATE_CODES[self.state]

    def before_call(self) -> None:
        current = self.state
        if current == "OPEN":
            raise CircuitOpenError("Circuit breaker is OPEN; fast-failing")
        if current == "HALF_OPEN":
            if self._half_open_in_flight:
                raise CircuitOpenError("Circuit breaker HALF_OPEN probe already in flight")
            self._half_open_in_flight = True

    def record_success(self) -> None:
        self._state = "CLOSED"
        self._failures = 0
        self._half_open_in_flight = False

    def record_failure(self) -> None:
        self._half_open_in_flight = False
        if self._state == "HALF_OPEN":
            self._state = "OPEN"
            self._opened_at = time.monotonic()
            return
        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._state = "OPEN"
            self._opened_at = time.monotonic()


class BulkheadFullError(RuntimeError):
    pass


class Bulkhead:
    """Concurrency limiter isolating a downstream dependency's execution pool."""

    def __init__(self, name: str, max_concurrent: int, acquire_timeout_s: float = 0.02) -> None:
        self.name = name
        self.sem = asyncio.Semaphore(max_concurrent)
        self.acquire_timeout_s = acquire_timeout_s

    async def __aenter__(self) -> Bulkhead:
        try:
            await asyncio.wait_for(self.sem.acquire(), timeout=self.acquire_timeout_s)
        except TimeoutError as exc:
            raise BulkheadFullError(f"Bulkhead '{self.name}' saturated") from exc
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self.sem.release()


def compute_retry_after_header(retry_after_s: float) -> str:
    return str(max(1, math.ceil(retry_after_s)))
