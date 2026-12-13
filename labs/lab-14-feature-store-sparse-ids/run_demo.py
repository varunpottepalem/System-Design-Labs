"""Lab 14 Verification & Break-It Suite: Temporal Leakage, Training-Serving Skew & Sparse IDs."""

from __future__ import annotations

import os

from src.feature_store import run_feature_store_experiments
from src.sparse_embeddings import benchmark_sparse_embeddings

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


def main() -> None:
    print("=" * 72)
    print("LAB 14: PATTERN — ELIMINATING TRAINING-SERVING SKEW & SPARSE IDs")
    print("=" * 72)

    fs = run_feature_store_experiments(REDIS_URL)
    print("\n[1] BREAK IT: DATA LEAKAGE (NAIVE FUTURE JOIN VS POINT-IN-TIME ASOF JOIN)")
    print(f"  Leaky Join (offline validation) : AUC = {fs['leaky_offline_auc']} (FAKE INFLATED!)")
    print(f"  Leaky Join (live without future): AUC = {fs['leaky_live_auc']} (COLLAPSES!)")
    print(f"  Point-in-Time ASOF Join (DuckDB): AUC = {fs['clean_asof_auc']} (HONEST & GENERALIZES!)")

    print("\n[2] BREAK IT: TRAINING-SERVING SKEW VS UNIFIED FEATURE REGISTRY + ONLINE REDIS")
    print(f"  Buggy Online Code (60s/cents skew): AUC = {fs['skewed_online_auc']} | max_abs_diff = {fs['skew_max_abs_diff']}")
    print(f"  Unified Registry -> Online Redis  : AUC = {fs['clean_asof_auc']} | max_abs_diff = {fs['parity_max_abs_diff']} | lookup = {fs['online_redis_avg_ms']} ms")

    sp = benchmark_sparse_embeddings(dim=64)
    print("\n[3] SPARSE EMBEDDING TABLE: FP32 UNBOUNDED VS INT8 QUANTIZED + LFU EVICTION")
    print(f"  IDs={sp.total_unique_ids:,} -> Bounded Capacity={sp.table_capacity:,} (dim={sp.dim})")
    print(f"  RAM: FP32={sp.fp32_unbounded_kb} KB -> INT8+LFU={sp.int8_bounded_kb} KB ({sp.memory_reduction_x}x smaller!)")
    print(f"  INT8 Cosine Fidelity={sp.avg_cosine_similarity} | Hot-ID Retention={sp.hot_id_retention_pct}%")


if __name__ == "__main__":
    main()
