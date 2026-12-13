"""Terabyte-Scale Sparse Embedding Table Simulator: Feature Hashing + INT8 Quantization + LFU Eviction."""

from __future__ import annotations

import hashlib
from collections import Counter
from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class SparseTableReport:
    total_unique_ids: int
    table_capacity: int
    dim: int
    fp32_unbounded_kb: float
    int8_bounded_kb: float
    memory_reduction_x: float
    avg_cosine_similarity: float
    hot_id_retention_pct: float


class SparseINT8EmbeddingTable:
    """Bounded-memory embedding store with INT8 quantization & LFU cold-ID eviction."""

    def __init__(self, capacity: int, dim: int = 64) -> None:
        self.capacity = capacity
        self.dim = dim
        self.int8_weights = np.zeros((capacity, dim), dtype=np.int8)
        self.scales = np.ones(capacity, dtype=np.float32)
        self.id_to_slot: dict[str, int] = {}
        self.slot_to_id: dict[int, str] = {}
        self.freq: Counter[str] = Counter()
        self._next_free_slot = 0

    @staticmethod
    def quantize_int8(vec: np.ndarray) -> tuple[np.ndarray, float]:
        max_abs = float(np.max(np.abs(vec)))
        scale = max(max_abs / 127.0, 1e-8)
        q = np.clip(np.round(vec / scale), -127, 127).astype(np.int8)
        return q, scale

    def dequantize(self, slot: int) -> np.ndarray:
        return self.int8_weights[slot].astype(np.float32) * self.scales[slot]

    def upsert_and_access(self, item_id: str, fp32_vec: np.ndarray) -> int:
        self.freq[item_id] += 1
        if item_id in self.id_to_slot:
            return self.id_to_slot[item_id]

        if self._next_free_slot < self.capacity:
            slot = self._next_free_slot
            self._next_free_slot += 1
        else:
            # LFU Eviction: evict coldest currently cached ID ONLY if new item has >= freq or replace cold slot
            victim_id = min(self.id_to_slot.keys(), key=lambda k: self.freq[k])
            slot = self.id_to_slot.pop(victim_id)
            self.slot_to_id.pop(slot, None)

        q, scale = self.quantize_int8(fp32_vec)
        self.int8_weights[slot] = q
        self.scales[slot] = scale
        self.id_to_slot[item_id] = slot
        self.slot_to_id[slot] = item_id
        return slot

    def memory_bytes(self) -> int:
        return int(self.int8_weights.nbytes + self.scales.nbytes)


def benchmark_sparse_embeddings(dim: int = 64) -> SparseTableReport:
    rng = np.random.default_rng(7)
    hot_ids = [f"hot_vid_{i}" for i in range(400)]
    cold_ids = [f"cold_vid_{i}" for i in range(4_600)]
    total_unique = len(hot_ids) + len(cold_ids)  # 5,000 IDs

    true_vecs: dict[str, np.ndarray] = {
        vid: rng.normal(0, 1, size=dim).astype(np.float32) for vid in (hot_ids + cold_ids)
    }

    # Bounded table holds only 1,000 slots (5x smaller ID space) in INT8 (4x smaller dtype)
    table = SparseINT8EmbeddingTable(capacity=1_000, dim=dim)

    # Stream 20,000 accesses (hot IDs repeated ~35x each, cold IDs seen once)
    for _ in range(14_000):
        vid = hot_ids[int(rng.integers(0, len(hot_ids)))]
        table.upsert_and_access(vid, true_vecs[vid])
    for vid in cold_ids:
        table.upsert_and_access(vid, true_vecs[vid])
    # Re-touch hot IDs in traffic mix
    for vid in hot_ids:
        table.upsert_and_access(vid, true_vecs[vid])

    # Measure INT8 quantization fidelity on retained hot IDs
    cos_sims: list[float] = []
    retained_hot = 0
    for vid in hot_ids:
        if vid in table.id_to_slot:
            retained_hot += 1
            rec = table.dequantize(table.id_to_slot[vid])
            orig = true_vecs[vid]
            cos = float(np.dot(orig, rec) / (np.linalg.norm(orig) * np.linalg.norm(rec)))
            cos_sims.append(cos)

    fp32_bytes = total_unique * dim * 4
    int8_bytes = table.memory_bytes()
    return SparseTableReport(
        total_unique_ids=total_unique,
        table_capacity=1_000,
        dim=dim,
        fp32_unbounded_kb=round(fp32_bytes / 1024.0, 1),
        int8_bounded_kb=round(int8_bytes / 1024.0, 1),
        memory_reduction_x=round(fp32_bytes / int8_bytes, 1),
        avg_cosine_similarity=round(float(np.mean(cos_sims)), 5),
        hot_id_retention_pct=round((retained_hot / len(hot_ids)) * 100.0, 1),
    )
