"""Lab 17 Runner: PagedAttention + Prefix Cache, Disaggregated PD, and Multi-LoRA."""

from __future__ import annotations

from src.kv_paged_attention import run_kv_experiment
from src.lora_batcher import run_lora_experiment
from src.pd_disaggregated import (
    build_mixed_workload,
    simulate_colocated,
    simulate_disaggregated,
)


def main() -> None:
    print("=" * 84)
    print("LAB 17 — SCALING LLM INFERENCE (PAGED KV, DISAGGREGATED PD & MULTI-LORA)")
    print("=" * 84)

    # ------------------------------------------------------------------
    # 1. KV-CACHE FRAGMENTATION & PREFIX CACHING
    # ------------------------------------------------------------------
    print("\n[1] BREAK IT: CONTIGUOUS KV WASTE VS PAGEDATTENTION + PREFIX CACHE")
    contig, paged_plain, paged_prefix = run_kv_experiment(seed=42)
    print(
        f"  Contiguous (max_seq=8K)     : admitted={contig.admitted}/120 "
        f"| rejected={contig.rejected} | max_conc={contig.max_concurrent} "
        f"| VRAM_waste={contig.waste_pct}%"
    )
    print(
        f"  {paged_plain.mode:27s}: admitted={paged_plain.admitted}/120 "
        f"| max_conc={paged_plain.max_concurrent} "
        f"| internal_frag={paged_plain.internal_fragmentation_pct}% "
        f"| prefill_saved={paged_plain.prefill_compute_saved_pct}%"
    )
    print(
        f"  {paged_prefix.mode:27s}: admitted={paged_prefix.admitted}/120 "
        f"| max_conc={paged_prefix.max_concurrent} "
        f"| internal_frag={paged_prefix.internal_fragmentation_pct}% "
        f"| matched_blks={paged_prefix.prefix_blocks_matched}/{paged_prefix.total_prompt_blocks} "
        f"| prefill_saved={paged_prefix.prefill_compute_saved_pct}%"
    )

    # ------------------------------------------------------------------
    # 2. CO-LOCATED HoL BLOCKING VS DISAGGREGATED PREFILL & DECODE
    # ------------------------------------------------------------------
    print("\n[2] BREAK IT: PREFILL-DECODE HEAD-OF-LINE BLOCKING VS DISAGGREGATED PD (4 GPUs)")
    workload = build_mixed_workload(num_requests=180, seed=42)
    coloc = simulate_colocated(workload, num_gpus=4)
    disagg = simulate_disaggregated(workload, num_prefill_gpus=2, num_decode_gpus=2, use_prefix_cache=False)
    disagg_pc = simulate_disaggregated(workload, num_prefill_gpus=2, num_decode_gpus=2, use_prefix_cache=True)

    for m in (coloc, disagg, disagg_pc):
        print(
            f"  {m.topology:34s} | TTFT P50/P95={m.ttft_p50_ms:5.1f}/{m.ttft_p95_ms:6.1f}ms "
            f"| TPOT P50/P95/P99={m.tpot_p50_ms:4.1f}/{m.tpot_p95_ms:5.1f}/{m.tpot_p99_ms:5.1f}ms "
            f"| TPOT>35ms={m.tpot_slo_violation_pct:5.2f}% "
            f"| {m.throughput_tok_s:6.1f} tok/s"
        )

    # ------------------------------------------------------------------
    # 3. MULTI-TENANT LORA BATCHING & CACHE THRASHING
    # ------------------------------------------------------------------
    print("\n[3] MULTI-TENANT FINE-TUNES: DEDICATED VS NAIVE SWAP VS CACHED SGMV LORA")
    ceiling, lora_results = run_lora_experiment(seed=42)
    print(
        f"  {ceiling.strategy:44s} | VRAM={ceiling.vram_required_gb:6.1f}GB "
        f"| hit={ceiling.adapter_hit_rate_pct:5.1f}% "
        f"| step={ceiling.mean_batch_latency_ms:5.2f}ms "
        f"| {ceiling.throughput_tok_s:6.1f} tok/s"
    )
    for r in lora_results:
        print(
            f"  {r.strategy:44s} | VRAM={r.vram_required_gb:6.1f}GB "
            f"| hit={r.adapter_hit_rate_pct:5.1f}% "
            f"| swaps={r.adapter_swaps:3d} "
            f"| step={r.mean_batch_latency_ms:5.2f}ms "
            f"| {r.throughput_tok_s:6.1f} tok/s (overhead={r.overhead_vs_single_pct:4.1f}%)"
        )

    print("\nLAB 17 COMPLETE: Paged KV, Disaggregated PD & Multi-LoRA verified.")


if __name__ == "__main__":
    main()
