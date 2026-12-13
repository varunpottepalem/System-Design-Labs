"""Stage 1 Retrieval: Two-Tower Embeddings + FAISS Exact vs. IVF ANN Index."""

from __future__ import annotations

import time
from dataclasses import dataclass

import faiss
import numpy as np


@dataclass(frozen=True)
class RetrievalBenchmark:
    corpus_size: int
    top_k: int
    flat_ms: float
    ivf_ms: float
    ivf_recall_at_k: float
    candidate_ids: np.ndarray


def build_corpus_and_retrieve(corpus_size: int = 20_000, dim: int = 32, top_k: int = 200) -> tuple[np.ndarray, np.ndarray, RetrievalBenchmark]:
    rng = np.random.default_rng(123)
    item_vecs = rng.normal(0, 1, size=(corpus_size, dim)).astype(np.float32)
    faiss.normalize_L2(item_vecs)

    user_vec = rng.normal(0, 1, size=(1, dim)).astype(np.float32)
    faiss.normalize_L2(user_vec)

    # Exact Flat Index
    flat_index = faiss.IndexFlatIP(dim)
    flat_index.add(item_vecs)
    t0 = time.perf_counter()
    _, flat_ids = flat_index.search(user_vec, top_k)
    flat_ms = (time.perf_counter() - t0) * 1000.0

    # IVF Approximate Nearest Neighbor Index (nlist=64, nprobe=12)
    quantizer = faiss.IndexFlatIP(dim)
    ivf_index = faiss.IndexIVFFlat(quantizer, dim, 64, faiss.METRIC_INNER_PRODUCT)
    ivf_index.train(item_vecs)
    ivf_index.add(item_vecs)
    ivf_index.nprobe = 12

    t1 = time.perf_counter()
    _, ivf_ids = ivf_index.search(user_vec, top_k)
    ivf_ms = (time.perf_counter() - t1) * 1000.0

    recall = len(set(flat_ids[0]) & set(ivf_ids[0])) / top_k
    return item_vecs, user_vec[0], RetrievalBenchmark(
        corpus_size=corpus_size,
        top_k=top_k,
        flat_ms=round(flat_ms, 3),
        ivf_ms=round(ivf_ms, 3),
        ivf_recall_at_k=round(recall, 3),
        candidate_ids=ivf_ids[0],
    )
