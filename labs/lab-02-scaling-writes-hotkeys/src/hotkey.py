"""Hot-Key Mitigation: Split-Writes (Salted Shards) and Copy-Reads + Local Cache."""

from __future__ import annotations

import random
import time
from collections import Counter

import redis

from src.consistent_hash import ConsistentHashRing


def simulate_write_skew(ring: ConsistentHashRing, hot_key: str, total_writes: int = 2000, salt_buckets: int = 0) -> dict[str, int]:
    """Compare unmitigated hot-key writes vs Split-Writes across salted sub-keys."""
    shard_counts: Counter[str] = Counter({n: 0 for n in ring.nodes})
    for i in range(total_writes):
        key = f"{hot_key}#salt_{i % salt_buckets}" if salt_buckets > 0 else hot_key
        shard = ring.get_node(key)
        shard_counts[shard] += 1
    return dict(sorted(shard_counts.items()))


class HotKeyStore:
    """Demonstrates Copy-Reads (N read replicas in Redis) + short L1 local cache."""

    def __init__(self, redis_client: redis.Redis, copies: int = 4, l1_ttl_s: float = 1.0) -> None:
        self.r = redis_client
        self.copies = copies
        self.l1_ttl_s = l1_ttl_s
        self.l1: dict[str, tuple[float, str]] = {}
        self.redis_hits = 0
        self.l1_hits = 0
        self.copy_reads: Counter[str] = Counter()

    def write_with_copies(self, key: str, value: str) -> None:
        pipe = self.r.pipeline()
        for c in range(self.copies):
            pipe.set(f"{key}#copy_{c}", value, ex=30)
        pipe.execute()
        self.l1.pop(key, None)

    def read_copy_cached(self, key: str, use_l1: bool = True) -> str | None:
        if use_l1 and key in self.l1:
            exp, val = self.l1[key]
            if time.monotonic() < exp:
                self.l1_hits += 1
                return val
        copy_key = f"{key}#copy_{random.randrange(self.copies)}"
        self.copy_reads[copy_key] += 1
        self.redis_hits += 1
        val = self.r.get(copy_key)
        if val is not None and use_l1:
            self.l1[key] = (time.monotonic() + self.l1_ttl_s, val)
        return val
