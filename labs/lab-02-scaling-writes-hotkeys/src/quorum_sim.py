"""Leaderless Quorum Replication Simulator (N=3, configurable W and R + Read Repair)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class ReplicaValue:
    value: str
    version: int


class QuorumCluster:
    def __init__(self, node_ids: list[str] | None = None) -> None:
        self.nodes = node_ids or ["replica-0", "replica-1", "replica-2"]
        self.storage: dict[str, dict[str, ReplicaValue]] = {n: {} for n in self.nodes}
        self.lagging_nodes: set[str] = set()

    def write(self, key: str, value: str, version: int, w: int) -> list[str]:
        acked: list[str] = []
        for n in self.nodes:
            if n in self.lagging_nodes:
                # Simulate delayed/dropped async delivery to lagging node
                continue
            self.storage[n][key] = ReplicaValue(value=value, version=version)
            acked.append(n)
            if len(acked) >= w:
                break
        if len(acked) < w:
            raise RuntimeError(f"Write quorum failed: acked={len(acked)} < W={w}")
        return acked

    def read(self, key: str, r: int, nodes_to_query: list[str] | None = None, read_repair: bool = True) -> tuple[ReplicaValue | None, list[str]]:
        candidates = nodes_to_query or self.nodes
        queried: list[str] = []
        responses: dict[str, ReplicaValue | None] = {}
        for n in candidates[:r]:
            queried.append(n)
            responses[n] = self.storage[n].get(key)

        valid = [v for v in responses.values() if v is not None]
        if not valid:
            return None, queried
        latest = max(valid, key=lambda v: v.version)

        if read_repair:
            for n, val in responses.items():
                if val is None or val.version < latest.version:
                    self.storage[n][key] = latest
        return latest, queried
