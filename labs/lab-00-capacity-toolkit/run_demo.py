"""Run Lab 0 capacity estimations across Backend, Media, Vector Search, and LLM scenarios."""

from __future__ import annotations

from src.estimator import (
    LLMWorkload,
    VectorWorkload,
    WebWorkload,
    estimate_llm_serving,
    estimate_vector_index,
    estimate_web,
    format_bps,
    format_bytes,
)


def main() -> None:
    print("=" * 72)
    print("LAB 0: INTERVIEW CAPACITY, BANDWIDTH & GPU/VRAM SIZING TOOLKIT")
    print("=" * 72)

    web_cases = [
        WebWorkload(
            name="URL Shortener (100M DAU, 100:1 Read:Write)",
            dau=100_000_000,
            reads_per_user_day=5.0,
            writes_per_user_day=0.05,
            read_kb=0.5,
            write_kb=0.5,
            record_bytes=500,
            retention_years=5,
        ),
        WebWorkload(
            name="Mini YouTube Video Streaming (50M DAU)",
            dau=50_000_000,
            reads_per_user_day=5.0,
            writes_per_user_day=0.02,
            read_kb=50_000.0,   # ~50 MB streamed per watch session avg
            write_kb=100_000.0, # ~100 MB raw upload avg
            record_bytes=100 * 1024 * 1024,
            retention_years=3,
        ),
    ]

    for case in web_cases:
        res = estimate_web(case)
        print(f"\n--- {res.name} ---")
        print(f"  Avg Read QPS : {res.avg_read_qps:,.1f}  | Peak Read QPS : {res.peak_read_qps:,.1f}")
        print(f"  Avg Write QPS: {res.avg_write_qps:,.1f}  | Peak Write QPS: {res.peak_write_qps:,.1f}")
        print(f"  Peak Ingress : {format_bps(res.ingress_bps)} | Peak Egress: {format_bps(res.egress_bps)}")
        print(f"  Raw Storage  : {format_bytes(res.raw_storage_bytes)} | Replicated (3x): {format_bytes(res.replicated_storage_bytes)}")
        print(f"  80/20 Cache  : {format_bytes(res.cache_ram_80_20_bytes)}")
        for b in res.bottlenecks:
            print(f"  [BOTTLENECK] {b}")

    vec = estimate_vector_index(
        VectorWorkload(name="100M Doc RAG Index (1536-d FP32, HNSW M=16)", num_vectors=100_000_000, dim=1536)
    )
    print(f"\n--- {vec.name} ---")
    print(f"  Raw Vectors : {format_bytes(vec.raw_vector_bytes)}")
    print(f"  HNSW Graph  : {format_bytes(vec.hnsw_graph_bytes)}")
    print(f"  Total RAM   : {format_bytes(vec.total_ram_bytes)}")
    for b in vec.bottlenecks:
        print(f"  [BOTTLENECK] {b}")

    llm_cases = [
        LLMWorkload(
            name="Llama-3 8B (GQA=8, FP16, 8k ctx, batch=32) on 80GB H100",
            params_b=8.0, layers=32, kv_heads=8, head_dim=128, seq_len=8192, batch_size=32,
        ),
        LLMWorkload(
            name="BREAK IT: 70B Model WITHOUT GQA (64 KV heads, 32k ctx, batch=16) on 80GB H100",
            params_b=70.0, layers=80, kv_heads=64, head_dim=128, seq_len=32768, batch_size=16,
        ),
        LLMWorkload(
            name="Llama-3 70B WITH GQA (8 KV heads, FP8 weights, 8k ctx, batch=16)",
            params_b=70.0, layers=80, kv_heads=8, head_dim=128, seq_len=8192, batch_size=16,
            weight_bytes=1, kv_bytes=2,
        ),
    ]

    for case in llm_cases:
        res = estimate_llm_serving(case)
        print(f"\n--- {res.name} ---")
        print(f"  Weights VRAM   : {format_bytes(res.weights_vram_bytes)}")
        print(f"  KV / Sequence  : {format_bytes(res.kv_per_seq_bytes)} | KV Batch ({case.batch_size}): {format_bytes(res.kv_batch_bytes)}")
        print(f"  Total VRAM     : {format_bytes(res.total_vram_bytes)} -> Min {case.gpu_vram_gb}GB GPUs: {res.min_gpus_needed}")
        print(f"  Max Batch / GPU: {res.max_batch_on_single_gpu}")
        for b in res.bottlenecks:
            print(f"  [BOTTLENECK] {b}")


if __name__ == "__main__":
    main()
