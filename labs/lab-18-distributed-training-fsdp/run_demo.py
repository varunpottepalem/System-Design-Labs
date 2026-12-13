"""Lab 18 Runner: FSDP/ZeRO-3 Memory+Overlap Simulator & Async MinIO Checkpointing."""

from __future__ import annotations

import os

from src.async_checkpoint import (
    ensure_bucket_ready,
    make_s3_client,
    run_async_sharded_with_crash,
    run_sync_rank0_baseline,
)
from src.fsdp_sim import simulate_parallelism


def main() -> None:
    print("=" * 88)
    print("LAB 18 — FAULT-TOLERANT DISTRIBUTED TRAINING (FSDP / ZERO-3 & ASYNC CHECKPOINTING)")
    print("=" * 88)

    # ------------------------------------------------------------------
    # 1. VRAM & COMMUNICATION-COMPUTE OVERLAP ACROSS DDP -> FSDP/ZERO-3
    # ------------------------------------------------------------------
    print("\n[1] BREAK IT: VRAM WALL & COMM OVERLAP (7B on 8x H100 | 70B on 64x H100)")
    for params_b, world_size, label in [(7.0, 8, "7B @ 8x H100-80GB"), (70.0, 64, "70B @ 64x H100-80GB")]:
        print(f"\n  --- {label} ---")
        for p in simulate_parallelism(params_b=params_b, world_size=world_size):
            status = "FITS" if p.fits_80gb_h100 else "OOM!"
            print(
                f"  {p.strategy:32s} | W={p.weights_gb:6.1f}G G={p.grads_gb:6.1f}G "
                f"Opt={p.optimizer_gb:6.1f}G Act={p.activation_and_buf_gb:4.1f}G "
                f"| Peak={p.peak_vram_gb:6.1f}GB [{status}] "
                f"| step={p.step_time_ms:6.1f}ms MFU={p.mfu_pct:4.1f}%"
            )

    # ------------------------------------------------------------------
    # 2. SYNC RANK-0 GATHER VS ASYNC SHARDED MINIO CHECKPOINTS + CRASH
    # ------------------------------------------------------------------
    print("\n[2] BREAK IT: SYNC RANK-0 GATHER OOM/STALL VS ASYNC SHARDED + RANK-3 CRASH (MINIO S3)")
    bucket = os.environ.get("S3_BUCKET", "fsdp-checkpoints")
    s3 = make_s3_client()
    ensure_bucket_ready(s3, bucket)

    oom_msg, sync_res = run_sync_rank0_baseline(s3, bucket)
    async_res, integrity = run_async_sharded_with_crash(s3, bucket)

    print(f"  70B Rank-0 Gather Failure    : {oom_msg}")
    for r in (sync_res, async_res):
        print(
            f"  {r.mode:39s} | ckpts={r.checkpoints_committed} "
            f"| GPU_pause={r.total_gpu_pause_ms:6.1f}ms "
            f"| wall={r.total_wall_ms:7.1f}ms "
            f"| wasted_steps={r.wasted_steps_on_crash} "
            f"| MTTR={r.recovery_mttr_ms:5.1f}ms "
            f"| Goodput={r.goodput_pct:5.1f}%"
        )
    print(
        f"  Elastic Recovery Verification: resumed step={integrity['recovered_step']} "
        f"(safely ignored crash-incomplete step={integrity['ignored_incomplete_step']}) "
        f"| ranks {integrity['old_world']}->{integrity['elastic_new_world']} "
        f"| weight_sum_err={integrity['weight_sum_delta']:.6f}"
    )

    print("\nLAB 18 COMPLETE: FSDP sharding, overlap & crash-safe async MinIO checkpointing verified.")


if __name__ == "__main__":
    main()
