# Lab 18 — Pattern: Fault-Tolerant Distributed Training (FSDP & Async Checkpointing)

> **Status:** Complete & verified in Docker (`pgsty/minio:latest` + `docker compose --profile tools run --rm --build runner python run_demo.py`).

---

## 1. Problem & Trigger

Frontier model training breaks along two axes once weights exceed a single GPU and clusters scale to hundreds or thousands of accelerators:

1. **Single-GPU VRAM Wall (Model + Optimizer State Explosion):**
   - Training a `70B` parameter model in mixed precision (`FP16/BF16` weights + gradients + `FP32` AdamW states: master weights, momentum `m`, variance `v`) requires **`16 bytes/param` = `1.12 TB`** before activations!
   - Standard **Data Parallelism (DDP)** replicates all `1.12 TB` on every GPU (`OOM` immediately), while naive communication without overlap leaves expensive Tensor Cores idle waiting for collective all-gathers and reduce-scatters (`low MFU / Goodput`).
2. **Cluster Instability & Blocking Checkpoints:**
   - On large GPU clusters (mean time between failures drops linearly with GPU count — e.g., hours on 4,000+ GPUs), frequent checkpointing is mandatory to bound lost work.
   - **Synchronous Rank-0 Gather Checkpointing** copies the entire sharded state to Rank 0 (causing Rank-0 Host/GPU OOM on large models) AND freezes all cluster GPUs for minutes per save (`I/O stall`), slashing **Training Goodput** (useful step time / wall-clock time).
   - When a worker rank crashes mid-epoch, naive recovery either restarts from scratch or waits silently behind blocking timeouts.

---

## 2. Functional Requirements (FRs)

1. **DDP vs. FSDP / ZeRO-3 Memory & Comm-Compute Overlap Simulator:**
   - Simulate parameter/gradient/optimizer memory per rank across **DDP** (`16 bytes/param` replicated), **ZeRO-1** (optimizer sharded), **ZeRO-2** (+ gradients sharded), and **FSDP / ZeRO-3** (weights + gradients + optimizer all sharded `1/N`, fetching layer weights just-in-time via `AllGather` and sharding gradients via `ReduceScatter`).
   - Model **communication-compute overlap**: prefetching layer `L+1` weights (`AllGather`) in parallel with computing layer `L` forward/backward pass so step latency tracks `max(T_compute, T_comm)` instead of `T_compute + T_comm`.
2. **Synchronous Rank-0 Gather vs. Non-Blocking Sharded Async Checkpointing:**
   - **Broken Baseline:** Pause all training ranks, gather `100%` of model shards onto Rank 0, and write one giant monolithic file to object storage (triggering Rank-0 OOM at scale and long training stalls).
   - **Target Pattern:** Each rank snapshots its `1/N` shard into pinned CPU host memory (`~50–100 ms` GPU pause via `cudaMemcpyAsync`), immediately resumes step `t+1`, and a background async uploader streams each rank's shard in parallel to **`MinIO` (S3)** with an atomic checkpoint manifest once all `N` ranks commit.
3. **Fault Injection & Elastic Recovery (`MTTR` & `Goodput`):**
   - Crash Rank 3 mid-epoch (`SIGKILL` / rank exception), detect failure via heartbeat timeout, remap ranks cleanly from the latest committed distributed MinIO checkpoint (`t_ckpt`), and compare **Training Goodput** & **Recovery MTTR** vs. synchronous blocking checkpoints.

---

## 3. Non-Functional Requirements (NFRs) & SLOs

| Metric | Target | Why It Matters |
| :--- | :--- | :--- |
| **Per-Rank Model State Memory** | `<= 16 / N` bytes/param (`FSDP/ZeRO-3` scaling) | Fits 70B+ parameter training inside `80 GB` H100s alongside activations |
| **Checkpoint GPU Pause (Stall)** | `< 200 ms` per checkpoint (pinned CPU copy only) vs. tens of seconds S3 flush | Prevents multi-minute cluster-wide idle gaps during S3 uploads |
| **Training Goodput** | `>= 90%` effective compute utilization even with frequent checkpoints + injected crash | Maximizes useful FLOPs per GPU-hour (`$`) |
| **Checkpoint Atomicity** | Zero half-written manifests read after crash (all `N` shard uploads must ACK before manifest publish) | Guarantees deterministic restart without silent parameter corruption |

---

## 4. Capacity & Bandwidth Math (Back-of-the-Envelope)

Assume training a **7B / 70B Mixed-Precision AdamW** workload across **`N = 8` (1 node)** up to **`N = 64` GPUs (8 nodes)**:

1. **Memory per Parameter Breakdown (Mixed Precision `BF16` + `FP32` AdamW):**
   - Weights (`BF16`): `2 bytes`
   - Gradients (`BF16`): `2 bytes`
   - `FP32` Master Weights: `4 bytes`
   - `FP32` Momentum (`m`) + Variance (`v`): `4 + 4 = 8 bytes`
   - **Total static state = `16 bytes / param`**.
2. **Per-GPU Memory for `7B` vs. `70B` across `N = 8` GPUs (`80 GB` H100):**
   - **7B DDP:** `7B × 16 B = 112 GB/GPU` → **OOM on 80GB H100!**
   - **7B FSDP (ZeRO-3, `N=8`):** `112 GB / 8 = 14 GB/GPU` (+ `~2 GB` temporary active layer `AllGather` buffer + activations) → **Fits easily in 80 GB!**
   - **70B DDP:** `1,120 GB/GPU` → impossible (`14x` over VRAM).
   - **70B FSDP (`N=64` GPUs):** `1,120 GB / 64 = 17.5 GB/GPU` → **Fits cleanly across 8 nodes!**
3. **Checkpoint I/O & Goodput Math (`70B` full checkpoint = `1.12 TB`, or `~1 TB` compressed):**
   - **Sync Rank-0 Gather:** Rank 0 needs `1.12 TB` host/GPU RAM (OOMs typical host if unsharded!) and pushes `1 TB` over one node's NIC (`~25 GB/s` = `40s–100s+` stall) every 30 min → `>5%` pure I/O stall before even counting disk/S3 throttling.
   - **Parallel Sharded Async (`N=64`):** Each rank copies `17.5 GB` shard to pinned DRAM over PCIe Gen5 (`50 GB/s` → `~350 ms` pause!), immediately resumes forward/backward compute on GPU, while 64 workers concurrently upload `17.5 GB` shards to MinIO/S3 in the background with **near-zero GPU stall**.

---

## 5. Data Model & Checkpoint Layout (`MinIO` / S3)

```text
s3://fsdp-checkpoints/run-001/
  ├── step-00010/
  │     ├── rank-0.shard   (layers owned by rank 0, params + adam_m + adam_v + rng_state)
  │     ├── rank-1.shard
  │     ├── ...
  │     └── _MANIFEST.json   # Written LAST only when all N rank shards + sha256 checksums succeed
  └── step-00020/
        └── rank-0.shard     # Incomplete crash window (no _MANIFEST.json -> safely ignored on restart!)
```

### Simulator Abstractions (`src/fsdp_sim.py`, `src/async_checkpoint.py`)
```text
ClusterConfig (model_params_b, num_ranks, gpu_vram_gb=80.0, pcie_gbps=50.0, s3_rank_gbps=1.5)
FSDPSimulator
  └── calculates per-rank VRAM across DDP / ZeRO-1 / ZeRO-2 / FSDP-ZeRO-3 + step overlap efficiency

CheckpointCoordinator
  ├── save_sync_rank0(step, rank_states)      # Collects all shards onto rank 0 -> OOM check + full stall
  ├── save_async_sharded(step, rank_states)   # Short pinned-CPU snapshot + background MinIO parallel upload
  └── recover_latest(world_size)              # Loads newest step containing valid _MANIFEST.json
```

---

## 6. Architecture Diagram

```text
                  ┌──────────────────────────────────────────────────────┐
                  │         FSDP / ZeRO-3 Training Cluster (N Ranks)      │
                  │  Each Rank owns 1/N of Weights, Grads & AdamW States  │
                  │  Stream 1 (Compute): Forward / Backward Layer L       │
                  │  Stream 2 (NCCL)   : Prefetch AllGather Layer L+1     │
                  └───────────┬─────────────────────────────┬────────────┘
                              │ Every K steps:              │ Rank 3 Crashes!
                              │ Fast Pinned-CPU Copy (~ms)  │
                              ▼                             ▼
                  ┌──────────────────────┐      ┌────────────────────────┐
                  │ Async Background     │      │ Elastic Recovery Mgr   │
                  │ Uploader Threads     │      │ • Detects missing HB   │
                  │ (Non-blocking GPU)   │      │ • Reads _MANIFEST.json │
                  └───────────┬──────────┘      │ • Re-shards & Resumes  │
                              │ Parallel PUT    └───────────┬────────────┘
                              ▼                             │
                  ┌─────────────────────────────────────────▼────────────┐
                  │               MinIO S3 Distributed Store             │
                  │  step-0010/rank-{0..N-1}.shard  +  _MANIFEST.json    │
                  └──────────────────────────────────────────────────────┘
```

---

## 7. Key Decisions & Tradeoffs

| Decision | Chosen Pattern | Alternative Rejected | Tradeoff & Why |
| :--- | :--- | :--- | :--- |
| **Parallelism Strategy** | **FSDP / ZeRO-3 (All-sharded + Overlap)** | DDP (replicated) or ZeRO-1/2 alone | Eliminates `O(Params)` redundancy per GPU so 7B–70B+ models fit in 80GB H100s. Trades extra intra-step NCCL collectives (`AllGather` + `ReduceScatter`), which are hidden via asynchronous layer prefetching over NVLink/InfiniBand. |
| **Checkpoint Architecture** | **Per-Rank Async Sharded Snapshots + Commit Manifest** | Synchronous Rank-0 Gather Single-File Save | Avoids Rank-0 OOM (`1.12 TB` gather explosion) and shrinks GPU training stall from seconds/minutes down to milliseconds. Tradeoff: requires deterministic manifest commit + resharding utility if world size `N` changes on restart. |
| **Crash Consistency** | **Two-Phase `_MANIFEST.json` Commit Marker** | Overwriting a mutable `latest.pt` in place | An incomplete upload (`rank-3` crashed mid-PUT) leaves no manifest, so recovery automatically falls back to the last complete `step-k` checkpoint with zero silent partial-weight corruption. |

---

## 8. Implementation & Verified "Break It" Output

### Files Built
- [`docker-compose.yml`](docker-compose.yml) — Launches `pgsty/minio:latest` object storage alongside the Python `runner` service.
- [`src/fsdp_sim.py`](src/fsdp_sim.py) — Memory (`W + G + Opt + Act`) and step-time (`compute` vs. `AllGather/ReduceScatter` overlap) profiles across `DDP`, `ZeRO-1`, `ZeRO-2`, and `FSDP (ZeRO-3)` for 7B (`8x H100`) and 70B (`64x H100`).
- [`src/async_checkpoint.py`](src/async_checkpoint.py) — Real S3 checkpoint writer/reader against MinIO contrasting Sync Rank-0 Gather vs. Parallel Per-Rank Async Sharded Checkpoints with atomic `_MANIFEST.json`, injected Rank-3 crash, and `8 -> 7` elastic resharding.
- [`run_demo.py`](run_demo.py) — Orchestrates both experiments inside Docker.

### Reproduce
```bash
docker compose -f labs/lab-18-distributed-training-fsdp/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-18-distributed-training-fsdp/docker-compose.yml --profile tools down -v
```

### Observed Output
```text
[1] BREAK IT: VRAM WALL & COMM OVERLAP (7B on 8x H100 | 70B on 64x H100)

  --- 7B @ 8x H100-80GB ---
  DDP (Replicated)                 | W=  14.0G G=  14.0G Opt=  84.0G Act=14.0G | Peak= 126.0GB [OOM!] | step= 253.4ms MFU= 0.0%
  ZeRO-1 (Shard Optimizer)         | W=  14.0G G=  14.0G Opt=  10.5G Act=14.0G | Peak=  52.5GB [FITS] | step= 253.4ms MFU=34.3%
  ZeRO-2 (Shard Opt + Grad)        | W=  14.0G G=   1.8G Opt=  10.5G Act=14.0G | Peak=  40.2GB [FITS] | step= 253.4ms MFU=34.3%
  FSDP / ZeRO-3 (No Overlap)       | W=   1.8G G=   1.8G Opt=  10.5G Act=16.5G | Peak=  30.5GB [FITS] | step= 284.5ms MFU=30.6%
  FSDP / ZeRO-3 (Prefetch Overlap) | W=   1.8G G=   1.8G Opt=  10.5G Act=17.5G | Peak=  31.5GB [FITS] | step= 198.6ms MFU=43.8%

  --- 70B @ 64x H100-80GB ---
  DDP (Replicated)                 | W= 140.0G G= 140.0G Opt= 840.0G Act=18.0G | Peak=1138.0GB [OOM!] | step=7511.5ms MFU= 0.0%
  ZeRO-1 (Shard Optimizer)         | W= 140.0G G= 140.0G Opt=  13.1G Act=18.0G | Peak= 311.1GB [OOM!] | step=7511.5ms MFU= 0.0%
  ZeRO-2 (Shard Opt + Grad)        | W= 140.0G G=   2.2G Opt=  13.1G Act=18.0G | Peak= 173.3GB [OOM!] | step=7511.5ms MFU= 0.0%
  FSDP / ZeRO-3 (No Overlap)       | W=   2.2G G=   2.2G Opt=  13.1G Act=20.5G | Peak=  38.0GB [FITS] | step=10311.5ms MFU= 8.4%
  FSDP / ZeRO-3 (Prefetch Overlap) | W=   2.2G G=   2.2G Opt=  13.1G Act=21.5G | Peak=  39.0GB [FITS] | step=8400.0ms MFU=10.4%

[2] BREAK IT: SYNC RANK-0 GATHER OOM/STALL VS ASYNC SHARDED + RANK-3 CRASH (MINIO S3)
  70B Rank-0 Gather Failure    : Rank 0 OOM gathering 1120.0 GB across 64 ranks (host DRAM=256 GB)
  Sync Rank-0 Gather (Blocking S3)        | ckpts=4 | GPU_pause= 882.2ms | wall= 1851.8ms | wasted_steps=0 | MTTR=  0.0ms | Goodput= 48.6%
  Async Sharded + Elastic Reshard (MinIO) | ckpts=2 | GPU_pause= 111.5ms | wall= 1618.0ms | wasted_steps=7 | MTTR= 62.2ms | Goodput= 55.6%
  Elastic Recovery Verification: resumed step=10 (safely ignored crash-incomplete step=15) | ranks 8->7 | weight_sum_err=0.002744
```

### Key Takeaways Observed
1. **Why FSDP Overlap + HSDP Matter:** On 70B @ 64 GPUs, `DDP` (`1138 GB`), `ZeRO-1` (`311 GB`), and `ZeRO-2` (`173 GB`) all OOM; only `FSDP/ZeRO-3` (`39 GB`) fits. Without overlap on 7B, FSDP is *slower* than ZeRO-2 (`284.5 ms` vs `253.4 ms`); adding prefetch overlap beats ZeRO-2 (`198.6 ms`, `43.8%` MFU). Notice also on 64 GPUs across `400 Gbps` IB that FSDP communication dominates (`MFU = 10.4%`), motivating **3D Parallelism / HSDP** (`TP=8` NVLink intra-node + FSDP/DP inter-node).
2. **Async Sharded Checkpoints Beat Sync Even With a Crash:** Sync Rank-0 Gather paused GPUs for `882.2 ms` (`48.6%` Goodput even with 0 crashes) and OOMs on 70B (`1,120 GB > 256 GB` DRAM). Async Sharded paused GPUs for only `111.5 ms` (`7.9x` less pause) and cleanly rejected incomplete `step-15` (missing `_MANIFEST.json` after Rank-3 died), recovering in `62.2 ms` onto `7` elastic ranks (`55.6%` Goodput despite discarding `7` steps).

---

## 9. Interview Debrief

1. **When to combine 3D Parallelism (`TP` + `PP` + `DP/FSDP` / `HSDP`) instead of pure FSDP:** Pure FSDP over cross-node InfiniBand stalls once `AllGather` dominates small micro-batches (`MFU = 10.4%` above). Real frontier runs keep **Tensor Parallelism (`TP = 8`)** inside the `900 GB/s` NVLink domain (splitting attention heads + MLPs per layer), optionally **Pipeline Parallelism (`PP`)** across groups for deep models, and **FSDP / HSDP** (`Hybrid_Shard`) across nodes or replicas with large micro-batch gradient accumulation so communication amortizes behind compute.
2. **Pairing FSDP with Activation Checkpointing:** FSDP shrinks parameter/optimizer VRAM, leaving **activations** (`O(batch × seq_len × layers × hidden)`) as the dominant memory consumer at long context (`32K–128K`). Selective Activation Checkpointing discards intermediate activations during forward pass and recomputes them during backward (`~33%` extra compute, cutting activation VRAM by `3–5x`!).
3. **Detecting Silent Data Corruption (SDC):** Hardware bit-flips (HBM ECC misses or bad Tensor Core ALUs) won't throw CUDA exceptions — they poison weights and gradients silently. Mitigate with: (a) deterministic canary/checksum micro-tests on node startup & periodic gradient norm spikes (`grad_norm` Z-score guard), (b) skipping optimizer update + rolling back 1 checkpoint on sudden unexplained `loss_spike`, and (c) retaining rolling immutable `N-3` MinIO checkpoints before garbage collection.
4. **Elastic Resharding (`64 -> 56` GPUs):** With distributed tensor metadata (`_MANIFEST.json` storing parameter slice offsets / `DTensor` placements) or FSDP `FlatParameter` chunks, new rank `i` fetches only the byte ranges intersecting its new slice `[offset_i, offset_{i+1})` directly via HTTP `Range` GETs from MinIO — plus scales batch size / gradient accumulation (`grad_accum`) dynamically so the global token batch size (`total_tokens_per_step`) remains identical and training dynamics don't drift.
