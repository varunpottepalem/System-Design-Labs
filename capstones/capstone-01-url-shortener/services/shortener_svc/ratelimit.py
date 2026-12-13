"""Atomic Redis Lua Token-Bucket rate limiter."""

from __future__ import annotations

import time
import redis

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])

local vals = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(vals[1])
local last_ts = tonumber(vals[2])

if tokens == nil then
  tokens = capacity
  last_ts = now_ms
else
  local elapsed = math.max(0, now_ms - last_ts)
  tokens = math.min(capacity, tokens + elapsed * refill_per_ms)
  last_ts = now_ms
end

if tokens < 1.0 then
  redis.call('HMSET', key, 'tokens', tokens, 'ts', last_ts)
  redis.call('PEXPIRE', key, 60000)
  return {0, 0}
end

tokens = tokens - 1.0
redis.call('HMSET', key, 'tokens', tokens, 'ts', last_ts)
redis.call('PEXPIRE', key, 60000)
return {1, math.floor(tokens)}
"""


class TokenBucketLimiter:
    def __init__(self, redis_client: redis.Redis, capacity: int = 12, refill_per_sec: float = 2.0) -> None:
        self.r = redis_client
        self.capacity = capacity
        self.refill_per_ms = refill_per_sec / 1000.0
        self._script = self.r.register_script(TOKEN_BUCKET_LUA)

    def allow(self, tenant_id: str) -> tuple[bool, int]:
        now_ms = int(time.time() * 1000)
        allowed, rem = self._script(
            keys=[f"rl:tenant:{tenant_id}"],
            args=[self.capacity, self.refill_per_ms, now_ms],
        )
        return bool(int(allowed)), int(rem)
