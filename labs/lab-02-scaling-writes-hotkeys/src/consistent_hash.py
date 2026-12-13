"""Consistent Hashing Ring with virtual nodes + Scatter-Gather cross-shard queries."""

from __future__ import annotations

import bisect
import hashlib
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable


def _hash_int(value: str) -> int:
    return int.from_bytes(hashlib.sha256(value.encode("utf-8")).digest()[:8], "big")


def naive_mod_shard(key: str, nodes: list[str]) -> str:
    return nodes[_hash_int(key) % len(nodes)]


class ConsistentHashRing:
    def __init__(self, nodes: list[str] | None = None, virtual_nodes: int = 100) -> None:
        self.virtual_nodes = virtual_nodes
        self._ring_hashes: list[int] = []
        self._ring_nodes: dict[int, str] = {}
        self.nodes: set[str] = set()
        for node in nodes or []:
            self.add_node(node)

    def add_node(self, node: str) -> None:
        if node in self.nodes:
            return
        self.nodes.add(node)
        for v in range(self.virtual_nodes):
            h = _hash_int(f"{node}#vn{v}")
            bisect.insort(self._ring_hashes, h)
            self._ring_nodes[h] = node

    def remove_node(self, node: str) -> None:
        if node not in self.nodes:
            return
        self.nodes.remove(node)
        for v in range(self.virtual_nodes):
            h = _hash_int(f"{node}#vn{v}")
            idx = bisect.bisect_left(self._ring_hashes, h)
            if idx < len(self._ring_hashes) and self._ring_hashes[idx] == h:
                self._ring_hashes.pop(idx)
                self._ring_nodes.pop(h, None)

    def get_node(self, key: str) -> str:
        if not self._ring_hashes:
            raise RuntimeError("Hash ring is empty")
        h = _hash_int(key)
        idx = bisect.bisect_left(self._ring_hashes, h)
        if idx == len(self._ring_hashes):
            idx = 0
        return self._ring_nodes[self._ring_hashes[idx]]

    def get_preference_list(self, key: str, replicas: int = 3) -> list[str]:
        if not self._ring_hashes:
            return []
        h = _hash_int(key)
        idx = bisect.bisect_left(self._ring_hashes, h)
        chosen: list[str] = []
        seen: set[str] = set()
        total = len(self._ring_hashes)
        for offset in range(total):
            node = self._ring_nodes[self._ring_hashes[(idx + offset) % total]]
            if node not in seen:
                seen.add(node)
                chosen.append(node)
                if len(chosen) >= min(replicas, len(self.nodes)):
                    break
        return chosen


@dataclass(frozen=True)
class ScatterResult:
    results: list[dict]
    wall_ms: float
    shard_latencies_ms: dict[str, float]


def scatter_gather(
    shards: dict[str, list[dict]],
    predicate: Callable[[dict], bool],
    shard_delay_ms: dict[str, float] | None = None,
) -> ScatterResult:
    """Fan out a non-shard-key query to all shards; total latency = slowest shard."""
    delays = shard_delay_ms or {}
    latencies: dict[str, float] = {}

    def query_shard(item: tuple[str, list[dict]]) -> list[dict]:
        shard_id, rows = item
        t0 = time.perf_counter()
        time.sleep(delays.get(shard_id, 2.0) / 1000.0)
        matched = [r for r in rows if predicate(r)]
        latencies[shard_id] = round((time.perf_counter() - t0) * 1000.0, 2)
        return matched

    started = time.perf_counter()
    merged: list[dict] = []
    with ThreadPoolExecutor(max_workers=len(shards)) as pool:
        for batch in pool.map(query_shard, shards.items()):
            merged.extend(batch)
    return ScatterResult(
        results=merged,
        wall_ms=round((time.perf_counter() - started) * 1000.0, 2),
        shard_latencies_ms=latencies,
    )
