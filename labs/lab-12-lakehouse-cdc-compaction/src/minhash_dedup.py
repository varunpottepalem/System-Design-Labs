"""MinHash + LSH Near-Duplicate Detector (O(1) bucket lookups vs O(N^2) pairwise)."""

from __future__ import annotations

import hashlib
import re
from collections import defaultdict


def _shingles(text: str, k: int = 3) -> set[str]:
    clean = re.sub(r"[^a-z0-9 ]+", "", text.lower()).strip()
    if len(clean) <= k:
        return {clean}
    return {clean[i : i + k] for i in range(len(clean) - k + 1)}


def _hash32(val: str, seed: int) -> int:
    digest = hashlib.blake2b(f"{seed}:{val}".encode("utf-8"), digest_size=4).digest()
    return int.from_bytes(digest, "big")


class MinHashLSH:
    def __init__(self, num_perm: int = 64, bands: int = 16) -> None:
        assert num_perm % bands == 0
        self.num_perm = num_perm
        self.bands = bands
        self.rows_per_band = num_perm // bands
        self.buckets: list[dict[tuple[int, ...], list[str]]] = [defaultdict(list) for _ in range(bands)]
        self.signatures: dict[str, list[int]] = {}

    def signature(self, text: str) -> list[int]:
        sh = _shingles(text)
        return [min(_hash32(s, seed) for s in sh) for seed in range(self.num_perm)]

    @staticmethod
    def est_jaccard(sig_a: list[int], sig_b: list[int]) -> float:
        return sum(1 for a, b in zip(sig_a, sig_b) if a == b) / len(sig_a)

    def check_and_insert(self, doc_id: str, text: str, threshold: float = 0.75) -> str | None:
        """Return matching near-duplicate doc_id if similarity >= threshold, else insert and return None."""
        sig = self.signature(text)
        candidates: set[str] = set()
        for b in range(self.bands):
            start = b * self.rows_per_band
            band_key = tuple(sig[start : start + self.rows_per_band])
            candidates.update(self.buckets[b].get(band_key, []))

        for cand_id in candidates:
            if self.est_jaccard(sig, self.signatures[cand_id]) >= threshold:
                return cand_id

        self.signatures[doc_id] = sig
        for b in range(self.bands):
            start = b * self.rows_per_band
            band_key = tuple(sig[start : start + self.rows_per_band])
            self.buckets[b][band_key].append(doc_id)
        return None
