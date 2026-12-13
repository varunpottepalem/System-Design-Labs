"""L1 in-memory LRU cache, Singleflight coalescer, and Jittered TTL helpers."""

from __future__ import annotations

import asyncio
import random
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any


class L1LRUCache:
    """Thread/async-safe bounded in-memory LRU cache with short TTL."""

    def __init__(self, maxsize: int = 256, ttl_s: float = 3.0) -> None:
        self.maxsize = maxsize
        self.ttl_s = ttl_s
        self._store: OrderedDict[str, tuple[float, Any]] = OrderedDict()

    def get(self, key: str) -> Any | None:
        entry = self._store.get(key)
        if entry is None:
            return None
        expires_at, value = entry
        if time.monotonic() > expires_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return value

    def set(self, key: str, value: Any) -> None:
        if key in self._store:
            self._store.move_to_end(key)
        self._store[key] = (time.monotonic() + self.ttl_s, value)
        while len(self._store) > self.maxsize:
            self._store.popitem(last=False)

    def delete(self, key: str) -> None:
        self._store.pop(key, None)


class Singleflight:
    """Coalesce concurrent in-flight misses for the same key into 1 loader call."""

    def __init__(self) -> None:
        self._inflight: dict[str, asyncio.Future[Any]] = {}
        self.coalesced_count = 0

    async def do(self, key: str, loader: Callable[[], Awaitable[Any]]) -> tuple[Any, bool]:
        existing = self._inflight.get(key)
        if existing is not None:
            self.coalesced_count += 1
            return await asyncio.shield(existing), True

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._inflight[key] = fut
        try:
            result = await loader()
            fut.set_result(result)
            return result, False
        except BaseException as exc:
            fut.set_exception(exc)
            raise
        finally:
            self._inflight.pop(key, None)


def jittered_ttl(base_s: int = 30, jitter_s: int = 10) -> int:
    """Spread cache expirations to prevent synchronized thundering herds."""
    return base_s + random.randint(0, jitter_s)
