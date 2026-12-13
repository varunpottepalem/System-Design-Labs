"""Dynamic Multi-Tenant LoRA slot cache and SGMV-style grouped batching simulator."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

import numpy as np


@dataclass
class LoRABenchResult:
    strategy: str
    vram_required_gb: float
    adapter_hit_rate_pct: float
    adapter_swaps: int
    mean_batch_latency_ms: float
    throughput_tok_s: float
    overhead_vs_single_pct: float


def generate_zipf_tenant_stream(
    num_requests: int = 800,
    num_adapters: int = 48,
    alpha: float = 1.2,
    seed: int = 42,
) -> list[int]:
    """Generate Zipf-distributed tenant adapter IDs (0..num_adapters-1)."""
    rng = np.random.default_rng(seed)
    ranks = np.arange(1, num_adapters + 1, dtype=float)
    weights = 1.0 / (ranks ** alpha)
    probs = weights / weights.sum()
    return rng.choice(num_adapters, size=num_requests, p=probs).tolist()


def run_lora_experiment(seed: int = 42) -> tuple[LoRABenchResult, list[LoRABenchResult]]:
    """Compare Single-Model Ceiling vs Dedicated Replicas vs Uncached Swap vs Multi-LoRA Cache."""
    stream = generate_zipf_tenant_stream(num_requests=800, num_adapters=48, alpha=1.2, seed=seed)
    batch_size = 16
    tokens_per_req = 48
    base_weight_gb = 140.0  # 70B FP16
    lora_size_gb = 0.15     # ~150 MB per rank-64 LoRA adapter
    base_step_ms = 14.5     # 16-req base forward pass latency
    sgmv_kernel_ms = 0.9    # Tiny extra kernel cost for grouped LoRA delta matmul
    h2d_load_ms = 12.0      # PCIe Gen5 H2D load penalty per LoRA cache miss

    # Reference ceiling: single shared model (no adapter overhead)
    num_batches = len(stream) // batch_size
    ceiling_tok_s = (batch_size * tokens_per_req) / ((base_step_ms * tokens_per_req) / 1000.0)
    ceiling = LoRABenchResult(
        strategy="Single-Model Ceiling (1 shared model)",
        vram_required_gb=base_weight_gb,
        adapter_hit_rate_pct=100.0,
        adapter_swaps=0,
        mean_batch_latency_ms=round(base_step_ms, 2),
        throughput_tok_s=round(ceiling_tok_s, 1),
        overhead_vs_single_pct=0.0,
    )

    results: list[LoRABenchResult] = []

    # 1. Dedicated Full Replicas per Tenant (Memory Explosion!)
    results.append(
        LoRABenchResult(
            strategy="Dedicated Full Replicas (48 tenants x 140GB)",
            vram_required_gb=round(48 * base_weight_gb, 1),
            adapter_hit_rate_pct=100.0,
            adapter_swaps=0,
            mean_batch_latency_ms=round(base_step_ms, 2),
            throughput_tok_s=0.0,  # Infeasible on an 8x H100 (640GB) node -> OOM!
            overhead_vs_single_pct=100.0,
        )
    )

    # 2. Naive Uncached Per-Request Swap (max_slots=1) vs 3. Cached SGMV Multi-LoRA (max_slots=16)
    for max_slots, label in [
        (1, "Naive Uncached LoRA Swap (1 slot, serialized)"),
        (16, "Cached SGMV Multi-LoRA (16-slot LRU, batched)"),
    ]:
        lru: OrderedDict[int, bool] = OrderedDict()
        hits = 0
        swaps = 0
        total_step_time_ms = 0.0

        for b_idx in range(num_batches):
            batch = stream[b_idx * batch_size : (b_idx + 1) * batch_size]
            unique_adapters = sorted(set(batch))

            # Naive 1-slot serializes every distinct adapter micro-subbatch
            if max_slots == 1:
                step_ms = len(unique_adapters) * base_step_ms
            else:
                step_ms = base_step_ms + sgmv_kernel_ms * min(len(unique_adapters), 6)

            for aid in batch:
                if aid in lru:
                    hits += 1
                    lru.move_to_end(aid)
                else:
                    swaps += 1
                    step_ms += h2d_load_ms / tokens_per_req  # amortized load stall across decode sequence
                    if len(lru) >= max_slots:
                        lru.popitem(last=False)
                    lru[aid] = True

            total_step_time_ms += step_ms * tokens_per_req

        mean_step = (total_step_time_ms / tokens_per_req) / num_batches
        total_tokens = num_batches * batch_size * tokens_per_req
        tok_s = total_tokens / (total_step_time_ms / 1000.0)
        overhead = (1.0 - tok_s / ceiling_tok_s) * 100.0

        results.append(
            LoRABenchResult(
                strategy=label,
                vram_required_gb=round(base_weight_gb + max_slots * lora_size_gb, 2),
                adapter_hit_rate_pct=round((hits / (num_batches * batch_size)) * 100.0, 1),
                adapter_swaps=swaps,
                mean_batch_latency_ms=round(mean_step, 2),
                throughput_tok_s=round(tok_s, 1),
                overhead_vs_single_pct=round(overhead, 1),
            )
        )

    return ceiling, results
