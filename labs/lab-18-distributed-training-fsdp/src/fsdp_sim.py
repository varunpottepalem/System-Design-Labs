"""FSDP / ZeRO-1/2/3 memory and communication-compute overlap simulator."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class ParallelismProfile:
    strategy: str
    params_b: float
    world_size: int
    weights_gb: float
    grads_gb: float
    optimizer_gb: float
    activation_and_buf_gb: float
    peak_vram_gb: float
    fits_80gb_h100: bool
    compute_ms: float
    comm_ms: float
    step_time_ms: float
    mfu_pct: float


def simulate_parallelism(
    params_b: float,
    world_size: int,
    h100_vram_gb: float = 80.0,
    interconnect_gbps: float = 400.0,
) -> list[ParallelismProfile]:
    """Model DDP vs ZeRO-1 vs ZeRO-2 vs FSDP/ZeRO-3 (no overlap vs prefetch overlap)."""
    # Mixed precision BF16 + FP32 AdamW:
    # Weights = 2 B/param, Grads = 2 B/param, Optimizer (m, v, master fp32) = 12 B/param
    w_total = params_b * 2.0
    g_total = params_b * 2.0
    opt_total = params_b * 12.0

    # Micro-batch activations + temporary AllGather layer buffer (~12–18 GB realistic budget)
    act_base_gb = 14.0 if params_b <= 10.0 else 18.0
    # Compute step time (~6 * P * tokens / (world * effective_tflops))
    # Assume 2048 tokens/rank microbatch at ~450 effective TFLOPS/H100
    tokens_per_step = world_size * 2048
    total_flops = 6.0 * (params_b * 1e9) * tokens_per_step
    cluster_flops_per_ms = world_size * 450e12 / 1000.0
    compute_ms = total_flops / cluster_flops_per_ms

    # Interconnect effective bidirectional collective bandwidth (GB/s)
    # 900 GB/s NVLink inside 8 GPUs vs 50 GB/s (400 Gbps) IB across nodes
    bw_gb_s = 450.0 if world_size <= 8 else (interconnect_gbps / 8.0)

    # Ring AllReduce transfers ~2 * P_bytes; AllGather + ReduceScatter under ZeRO-3 transfers ~3 * W_total
    allreduce_grad_comm_ms = ((2.0 * g_total) / bw_gb_s) * 1000.0
    fsdp_comm_ms = ((w_total + w_total + g_total) / bw_gb_s) * 1000.0

    configs = [
        ("DDP (Replicated)", 1, 1, 1, act_base_gb, allreduce_grad_comm_ms, False),
        ("ZeRO-1 (Shard Optimizer)", 1, 1, world_size, act_base_gb, allreduce_grad_comm_ms, False),
        ("ZeRO-2 (Shard Opt + Grad)", 1, world_size, world_size, act_base_gb, allreduce_grad_comm_ms, False),
        ("FSDP / ZeRO-3 (No Overlap)", world_size, world_size, world_size, act_base_gb + 2.5, fsdp_comm_ms, False),
        ("FSDP / ZeRO-3 (Prefetch Overlap)", world_size, world_size, world_size, act_base_gb + 3.5, fsdp_comm_ms, True),
    ]

    profiles: list[ParallelismProfile] = []
    # Theoretical 100% H100 BF16 peak = 989 TFLOPS/GPU
    ideal_ms = total_flops / (world_size * 989e12 / 1000.0)

    for name, w_div, g_div, opt_div, act_gb, comm_ms, overlap in configs:
        w_gb = w_total / w_div
        g_gb = g_total / g_div
        o_gb = opt_total / opt_div
        peak = w_gb + g_gb + o_gb + act_gb
        fits = peak <= h100_vram_gb

        if overlap:
            # Prefetch AllGather(L+1) overlaps with Compute(L); tiny tail stall for first/last layer
            step_ms = max(compute_ms, comm_ms * 0.92) + comm_ms * 0.08
        else:
            step_ms = compute_ms + comm_ms

        mfu = (ideal_ms / step_ms) * 100.0 if fits else 0.0
        profiles.append(
            ParallelismProfile(
                strategy=name,
                params_b=params_b,
                world_size=world_size,
                weights_gb=round(w_gb, 2),
                grads_gb=round(g_gb, 2),
                optimizer_gb=round(o_gb, 2),
                activation_and_buf_gb=round(act_gb, 2),
                peak_vram_gb=round(peak, 2),
                fits_80gb_h100=fits,
                compute_ms=round(compute_ms, 1),
                comm_ms=round(comm_ms, 1),
                step_time_ms=round(step_ms, 1),
                mfu_pct=round(mfu, 1),
            )
        )

    return profiles
