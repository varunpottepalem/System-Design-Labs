"""Count-Min Sketch for sub-linear frequency estimation."""

from __future__ import annotations

import hashlib


class CountMinSketch:
    """Fixed-memory 2D frequency sketch with bounded additive overestimation."""

    def __init__(self, width: int = 256, depth: int = 4, seed: int = 42) -> None:
        self.width = width
        self.depth = depth
        self.seed = seed
        self.table = [[0] * width for _ in range(depth)]

    def _bucket(self, row: int, key: str) -> int:
        digest = hashlib.blake2b(f"{self.seed}:{row}:{key}".encode(), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self.width

    def add(self, key: str, count: int = 1) -> None:
        for r in range(self.depth):
            c = self._bucket(r, key)
            self.table[r][c] += count

    def estimate(self, key: str) -> int:
        return min(self.table[r][self._bucket(r, key)] for r in range(self.depth))
