"""Redis-backed Heartbeat Service Registry and Round-Robin Service Discovery."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections import defaultdict
from typing import Any

import redis.asyncio as aioredis


class HeartbeatRegistrar:
    """Registers a service instance in Redis with a short TTL and refreshes via heartbeat."""

    def __init__(
        self,
        redis_client: aioredis.Redis,
        service_name: str,
        instance_id: str,
        instance_url: str,
        ttl_s: int = 5,
        interval_s: float = 1.5,
    ) -> None:
        self.redis = redis_client
        self.key = f"svc:{service_name}:{instance_id}"
        self.payload = json.dumps(
            {"service": service_name, "instance_id": instance_id, "url": instance_url, "status": "UP"}
        )
        self.ttl_s = ttl_s
        self.interval_s = interval_s
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        await self.redis.set(self.key, self.payload, ex=self.ttl_s)
        self._task = asyncio.create_task(self._beat())

    async def _beat(self) -> None:
        while True:
            await asyncio.sleep(self.interval_s)
            await self.redis.set(self.key, self.payload, ex=self.ttl_s)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        with contextlib.suppress(Exception):
            await self.redis.delete(self.key)


class ServiceDiscovery:
    """Discovers healthy instances from Redis and load-balances via round-robin."""

    def __init__(self, redis_client: aioredis.Redis) -> None:
        self.redis = redis_client
        self._rr_counters: dict[str, int] = defaultdict(int)

    async def list_all(self) -> dict[str, list[dict[str, Any]]]:
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        keys = [k async for k in self.redis.scan_iter(match="svc:*")]
        if not keys:
            return {}
        values = await self.redis.mget(keys)
        for raw in values:
            if raw:
                item = json.loads(raw)
                grouped[item["service"]].append(item)
        for svc in grouped:
            grouped[svc].sort(key=lambda x: x["instance_id"])
        return dict(grouped)

    async def get_instances(self, service_name: str) -> list[dict[str, Any]]:
        keys = sorted([k async for k in self.redis.scan_iter(match=f"svc:{service_name}:*")])
        if not keys:
            return []
        values = await self.redis.mget(keys)
        instances = [json.loads(v) for v in values if v]
        instances.sort(key=lambda x: x["instance_id"])
        return instances

    async def pick_ordered(self, service_name: str) -> list[dict[str, Any]]:
        """Return instances rotated by round-robin so callers can failover cleanly."""
        instances = await self.get_instances(service_name)
        if not instances:
            return []
        idx = self._rr_counters[service_name] % len(instances)
        self._rr_counters[service_name] += 1
        return instances[idx:] + instances[:idx]
