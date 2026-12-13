"""Probabilistic Data Structures: HyperLogLog, Count-Min Sketch, and Bloom Filter."""

from __future__ import annotations

import hashlib
import math


def _hash64(value: str, seed: int = 0) -> int:
    digest = hashlib.blake2b(f"{seed}:{value}".encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big")


class HyperLogLog:
    """Cardinality estimator using m = 2^p registers (fixed O(m) bytes, mergeable)."""

    def __init__(self, p: int = 12) -> None:
        self.p = p
        self.m = 1 << p
        self.registers = bytearray(self.m)

    def add(self, value: str) -> None:
        h = _hash64(value)
        idx = h >> (64 - self.p)
        rem_bits = 64 - self.p
        w = h & ((1 << rem_bits) - 1)
        rho = rem_bits + 1 if w == 0 else (rem_bits - w.bit_length() + 1)
        if rho > self.registers[idx]:
            self.registers[idx] = rho

    def merge(self, other: HyperLogLog) -> None:
        if self.p != other.p:
            raise ValueError("Precision p must match to merge HLLs")
        for i in range(self.m):
            if other.registers[i] > self.registers[i]:
                self.registers[i] = other.registers[i]

    def count(self) -> int:
        alpha = 0.7213 / (1.0 + 1.079 / self.m)
        z = sum(2.0 ** (-r) for r in self.registers)
        raw = alpha * (self.m**2) / z
        if raw <= 2.5 * self.m:
            zeros = self.registers.count(0)
            if zeros > 0:
                return round(self.m * math.log(self.m / zeros))
        return round(raw)

    def memory_bytes(self) -> int:
        return len(self.registers)


class CountMinSketch:
    """Fixed-memory frequency & Top-K heavy hitter estimator (never undercounts)."""

    def __init__(self, width: int = 2048, depth: int = 5) -> None:
        self.width = width
        self.depth = depth
        self.table = [[0] * width for _ in range(depth)]

    def add(self, key: str, count: int = 1) -> None:
        for row in range(self.depth):
            col = _hash64(key, seed=row) % self.width
            self.table[row][col] += count

    def query(self, key: str) -> int:
        return min(self.table[row][_hash64(key, seed=row) % self.width] for row in range(self.depth))

    def memory_bytes(self) -> int:
        return self.width * self.depth * 8


class BloomFilter:
    """Space-efficient set membership filter: zero false negatives, tunable FP rate."""

    def __init__(self, expected_items: int, fp_rate: float = 0.01) -> None:
        m = int(-expected_items * math.log(fp_rate) / (math.log(2) ** 2))
        self.size_bits = max(64, m)
        self.num_hashes = max(1, round((self.size_bits / expected_items) * math.log(2)))
        self.bits = bytearray((self.size_bits + 7) // 8)

    def add(self, key: str) -> None:
        for i in range(self.num_hashes):
            pos = _hash64(key, seed=i + 100) % self.size_bits
            self.bits[pos >> 3] |= 1 << (pos & 7)

    def __contains__(self, key: str) -> bool:
        for i in range(self.num_hashes):
            pos = _hash64(key, seed=i + 100) % self.size_bits
            if not (self.bits[pos >> 3] & (1 << (pos & 7))):
                return False
        return True

    def memory_bytes(self) -> int:
        return len(self.bits)
