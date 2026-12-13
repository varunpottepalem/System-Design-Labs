"""Async Redis cache-aside with Singleflight stampede protection & negative caching."""

from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime, timezone
from typing import Callable, Awaitable

import redis.asyncio as aioredis


NEGATIVE_SENTINEL = "__NULL__"


class SingleflightRedirectCache:
    """Coalesces concurrent misses for the same key into one DB lookup per worker."""

    def __init__(self, r: aioredis.Redis) -> None:
        self.r = r
        self._locks: dict[str, asyncio.Lock] = {}

    def _get_lock(self, key: str) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock
        return lock

    async def resolve(
        self,
        short_code: str,
        db_loader: Callable[[str], Awaitable[dict | None]],
    ) -> tuple[str, dict | None, str]:
        """Returns (status: 'FOUND'|'NOT_FOUND'|'EXPIRED', payload, cache_header)."""
        cache_key = f"url:{short_code}"
        raw = await self.r.get(cache_key)
        if raw is not None:
            if raw == NEGATIVE_SENTINEL:
                return "NOT_FOUND", None, "NEGATIVE"
            data = json.loads(raw)
            if self._is_expired(data.get("expires_at")):
                return "EXPIRED", None, "HIT"
            return "FOUND", data, "HIT"

        lock = self._get_lock(short_code)
        async with lock:
            # Double-check Redis after acquiring Singleflight lock
            raw2 = await self.r.get(cache_key)
            if raw2 is not None:
                if raw2 == NEGATIVE_SENTINEL:
                    return "NOT_FOUND", None, "NEGATIVE"
                data = json.loads(raw2)
                if self._is_expired(data.get("expires_at")):
                    return "EXPIRED", None, "SINGLEFLIGHT"
                return "FOUND", data, "SINGLEFLIGHT"

            await self.r.incr("stats:redirect:db_fallbacks")
            row = await db_loader(short_code)
            if row is None:
                await self.r.set(cache_key, NEGATIVE_SENTINEL, ex=30)
                return "NOT_FOUND", None, "MISS"

            ttl = random.randint(300, 360)
            await self.r.set(cache_key, json.dumps(row), ex=ttl)
            if self._is_expired(row.get("expires_at")):
                return "EXPIRED", None, "MISS"
            return "FOUND", row, "MISS"

    @staticmethod
    def _is_expired(expires_iso: str | None) -> bool:
        if not expires_iso:
            return False
        dt = datetime.fromisoformat(expires_iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc) >= dt
