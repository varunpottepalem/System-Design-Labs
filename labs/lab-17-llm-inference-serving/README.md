# Lab 17 — Pattern: Scaling LLM Inference (Disaggregated Prefill/Decode, PagedAttention & Multi-LoRA)

> **Status:** Complete & verified in Docker (`docker compose --profile tools run --rm --build runner python run_demo.py`).

---

## 1. Problem & Trigger

Modern LLM serving fails when treated like a standard stateless HTTP microservice. Three structural GPU hardware bottlenecks collide under mixed multi-tenant traffic:

1. **Prefill vs. Decode Interference (Head-of-Line Blocking):**
   - **Prefill** processes all input prompt tokens in parallel (`O(L)` compute per step, high arithmetic intensity) — it is **compute-bound** (Tensor Core FLOPS).
   - **Decode** generates 1 output token per step per active sequence while reading the entire KV cache (`O(S)` memory reads for 1 token) — it is **HBM memory-bandwidth-bound**.
   - Co-locating both on the same GPU pool causes a single 8,192-token prompt arriving mid-batch to stall every active decode user for hundreds of milliseconds, spiking **TPOT** (Time Per Output Token) and breaking streaming smoothness.
2. **Contiguous KV-Cache Fragmentation:**
   - Pre-allocating a contiguous KV buffer for `max_seq_len` (e.g., 32K tokens) wastes **60%–80% of HBM VRAM** on internal fragmentation and reserved empty slots, artificially capping max concurrent batch size (which caps decode throughput).
   - Identical system prompts / RAG preambles across requests are recomputed repeatedly from scratch instead of reused.
3. **Multi-Tenant Fine-Tune Memory Bloat:**
   - Loading dedicated full-weight copies per customer fine-tune (e.g., 140 GB FP16 for 70B) makes multi-tenant serving economically impossible. Serving dozens of LoRA adapters (`~50–200 MB` each) requires dynamic hot-swapping or grouped SGMV/batched adapter execution without stalls or OOM eviction thrashing.

---

## 2. Functional Requirements (FRs)

1. **Disaggregated PD Serving Router & KV Transfer:**
   - Route incoming requests to a **Prefill Pool** for prompt ingestion + first-token KV generation, model RDMA/NVLink KV-cache transfer latency, and hand off execution to a **Decode Pool** under continuous (iteration-level) batching.
   - Support a toggleable **Co-located** baseline mode on the exact same GPU FLOP/HBM budget to reproduce Head-of-Line (HoL) blocking.
2. **PagedAttention Virtual KV-Cache Manager:**
   - Partition GPU KV memory into fixed-size physical blocks (e.g., `block_size = 16` tokens) mapped via per-request **Block Tables** (virtual → physical blocks), allocating blocks dynamically as tokens generate and freeing them immediately on completion or preemption.
3. **Prefix Caching (Content-Addressed KV Sharing):**
   - Hash aligned token prefixes (`system_prompt + shared_context`) with Copy-on-Write / reference-counted physical blocks so repeat prefixes skip prefill compute and share HBM memory across concurrent requests.
4. **Dynamic Multi-Tenant LoRA Batching:**
   - Maintain a bounded GPU LoRA slot cache with LRU/pinning over base weights; batch heterogeneous requests (`base + LoRA_A + LoRA_B`) in the same decode iteration while accounting for adapter swap/eviction overhead and cache miss penalties.

---

## 3. Non-Functional Requirements (NFRs) & SLOs

| Metric | Target (70B FP16 / 8x H100-class Simulation Budget) | Why It Matters |
| :--- | :--- | :--- |
| **TTFT (Time To First Token)** | P95 `<= 350 ms` (with prefix hit `< 120 ms`) | Perceived responsiveness before first streamed token |
| **TPOT (Time Per Output Token)** | P95 `<= 35 ms/tok` (isolated from 8k prefill spikes) | Human reading speed (~15–30 tok/s smooth streaming) |
| **KV-Cache Utilization** | `>= 90%` active efficiency (`< 10%` internal waste vs. `> 60%` contiguous waste) | Directly multiplies max concurrent batch size & decode tokens/s |
| **Multi-LoRA Throughput Overhead** | `< 15%` degradation at 16 active adapters vs. single-model batching | Keeps multi-tenant fine-tunes cost-effective without dedicated replicas |
| **Prefix Cache Hit Savings** | `>= 70%` prefill FLOP reduction on repeated system/RAG prompts | Cuts prefill cluster GPU count and TTFT tail |

---

## 4. Capacity & Hardware Physics Math (Back-of-the-Envelope)

Assume an **8× H100-80GB SXM** reference node servicing a **Llama-3-70B (FP16)** model (`80` layers, `GQA = 8` KV heads, `head_dim = 128`, `hidden = 8192`):

1. **Static Weight Footprint:**
   - Parameters: `70B × 2 bytes = 140 GB` across `TP = 8` GPUs (`17.5 GB/GPU` weights).
   - Remaining HBM per node for KV cache + activations + LoRA slots: `8 × 80 GB − 140 GB − ~20 GB scratch = 480 GB` KV capacity (`~60 GB/GPU`).
2. **KV-Cache Size per Token (with GQA-8):**
   - `2 (K+V) × 80 layers × 8 KV_heads × 128 dim × 2 bytes (FP16) = 327,680 bytes ≈ 320 KB/token`.
   - With `block_size = 16 tokens`: `1 physical block = 5.0 MB` across the TP group (`640 KB/GPU`).
   - Total KV capacity: `480 GB / 320 KB ≈ 1.50 million tokens` concurrently cached across the node (`~96,000` KV blocks).
3. **Why Contiguous Pre-Allocation Starves Concurrency vs. PagedAttention:**
   - Contiguous reservation at `max_seq_len = 16,384`: `16,384 × 320 KB = 5.0 GB/request` → capped at **`96` concurrent sequences** (`~70%+` wasted when average request is `1,200` tokens).
   - PagedAttention (allocated on demand, average `1,200` tokens + average half-block waste `8 tokens = 2.5 MB`): `1,200 × 320 KB = 375 MB/request` → up to **`~1,280` concurrent sequences** (**`13×` concurrency capacity**, less `10–15%` preemption headroom).
4. **Arithmetic Intensity Crossover (Compute vs. Memory Bandwidth):**
   - Per H100: `989 TFLOPS FP16` Tensor Core vs. `3.35 TB/s` HBM3 bandwidth → ridge point `= 989 / 3.35 ≈ 295 FLOPs/byte`.
   - **Prefill** (`L = 2048` tokens): batch matrix multiply reuses weights `2048×` → arithmetic intensity `≈ 2048 FLOPs/byte` (`>> 295`, **compute-bound**).
   - **Decode** (`B = 1`, 1 token): reads `140 GB` weights + KV cache for `2 × 70B FLOPs` → intensity `≈ 1 FLOP/byte` (`<< 295`, **bandwidth-bound**). Batching `B = 64` decode requests lifts efficiency nearly `64×` for the same weight read cost.
5. **Disaggregated KV Transfer Overhead (RDMA / InfiniBand):**
   - For a `4,096`-token prompt: `KV payload = 4,096 × 320 KB ≈ 1.28 GB`.
   - Over `400 Gbps` (`50 GB/s`) RoCEv2/InfiniBand RDMA: transfer latency `≈ 25.6 ms` — fast enough to overlap per-layer (`layer-wise pipelined KV streaming`) so TTFT remains bounded while decode workers never experience prefill stalls.

---

## 5. Data Model & Scheduler State

### Logical Request & KV Block Table (`src/kv_paged_attention.py`)
```text
Request (req_id, tenant_id, adapter_id, prompt_tokens[], max_new_tokens, arrival_ms)
  ├── block_table: list[int]          # Logical block idx -> Physical GPU Block ID
  ├── prefix_matched_blocks: int      # Read-only shared prefix blocks (ref_count >= 1)
  └── generated_tokens: int

PhysicalBlockPool (total_blocks, block_size=16)
  ├── free_blocks: deque[int]
  ├── blocks[block_id]: { ref_count: int, content_hash: str | None, last_access_ts }
  └── prefix_index: dict[str, int]    # hash(prefix_block_k, parent_hash) -> block_id
```

### Disaggregated Cluster & Multi-LoRA State (`src/pd_disaggregated.py`, `src/lora_batcher.py`)
```text
PrefillWorker (pool_id, compute_tflops, queue_policy=FIFO/Chunked)
  └── emits KVTransferEvent(req_id, num_blocks, ready_ms)

DecodeWorker (pool_id, hbm_bw_gbps, max_batch_tokens, kv_pool)
  └── Continuous Batching loop: per tick steps all active requests, allocates 1 new block every 16 tokens,
      preempts/recomputes lowest-priority request if OOM

LoRASlotManager (max_loaded_adapters, load_latency_ms)
  └── active_slots: OrderedDict[adapter_id, LRU metadata]
      Groups batch steps by adapter_id (SGMV model) or pays slot eviction + H2D/VRAM load delay on miss
```

---

## 6. Architecture Diagram

```text
                    Incoming LLM Requests (Mixed 128-tok chat + 8K RAG + Tenant LoRAs)
                                                  │
                                                  ▼
                              ┌───────────────────────────────────────┐
                              │     Disaggregated PD & Prefix Router  │
                              │  1. Hash aligned 16-tok prefix blocks │
                              │  2. Route miss tokens -> Prefill Pool │
                              └───────────┬───────────────────────────┘
                                          │
                  Prefix Cache Hit        │       Prefill Miss Tokens
            (Skip Prefill FLOPs)          ▼
                  │          ┌─────────────────────────────┐
                  │          │   Prefill Pool (Compute)    │
                  │          │  High TFLOPS, isolated from │
                  │          │  decode SLA jitter          │
                  │          └──────────────┬──────────────┘
                  │                         │ Async RDMA KV Transfer
                  │                         │ (~25 ms / 4K tokens)
                  └─────────────────────────┼──────────────────────────┐
                                            ▼                          ▼
                             ┌──────────────────────────────────────────────┐
                             │       Decode Pool (HBM-Bandwidth Bound)      │
                             │  • Continuous Iteration-Level Batching       │
                             │  • PagedAttention Block Tables (16 tok/blk)  │
                             │  • Shared Prefix Copy-on-Write Block Pool    │
                             │  • Multi-LoRA Slot Cache + Batched Adapters  │
                             └──────────────────────────────────────────────┘
```

---

## 7. Key Decisions & Tradeoffs

| Decision | Chosen Pattern | Alternative Rejected | Tradeoff & Why |
| :--- | :--- | :--- | :--- |
| **Prefill / Decode Topology** | **Disaggregated PD Pools** | Co-located Unified Workers (or simple Chunked Prefill alone) | Disaggregation completely isolates Decode TPOT from 8K-token prefill HoL stalls and lets Prefill scale for compute while Decode scales for HBM bandwidth/capacity. Costs RDMA KV transfer latency (`~20–30 ms`) and cluster capacity tuning (`P:D` ratio). |
| **KV-Cache Memory Layout** | **PagedAttention (`block_size=16`)** | Contiguous `max_seq_len` pre-allocation | PagedAttention cuts KV waste from `>60%` down to `< half block (8 tokens/req)`, yielding ~`4–13×` batch concurrency. Tradeoff: non-contiguous attention kernel indirection overhead (`~2–5%`) and block-table metadata complexity. |
| **Shared Prompt Handling** | **Radix / Block-Hash Prefix Caching (Ref-counted)** | Recompute every request's system prompt | Eliminates redundant prefill compute and deduplicates KV VRAM for system prompts/few-shot/RAG chunks. Requires strict **block alignment** and deterministic eviction (LRU over `ref_count == 0` cached blocks). |
| **Multi-Tenant Fine-Tuning** | **Shared Frozen Base + Dynamic LoRA Slot Cache (SGMV-style batching)** | Separate model replica per tenant OR naive serialized adapter switching | Keeps memory bounded (`~1%` overhead per adapter) while batching multiple tenants on one GPU pool. Cache thrashing occurs if active unique adapters exceed `max_loaded_adapters` without adapter-aware request scheduling/affinity. |

---

## 8. Implementation & Verified "Break It" Output

### Files Built
- [`src/kv_paged_attention.py`](src/kv_paged_attention.py) — Contiguous baseline vs. PagedAttention (`block_size=16`) + Blake2b content-addressed Prefix Cache.
- [`src/pd_disaggregated.py`](src/pd_disaggregated.py) — Heap-based discrete-event GPU cluster simulator comparing 4 co-located GPUs vs. `2P + 2D` disaggregated pools over modeled 400 Gbps RDMA KV transfer.
- [`src/lora_batcher.py`](src/lora_batcher.py) — Zipf tenant adapter stream comparing Dedicated full replicas vs. Uncached 1-slot serial swap vs. 16-slot LRU SGMV grouped batching.
- [`run_demo.py`](run_demo.py) — Orchestrates all three benchmarks inside [`docker-compose.yml`](docker-compose.yml).

### Reproduce
```bash
docker compose -f labs/lab-17-llm-inference-serving/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-17-llm-inference-serving/docker-compose.yml --profile tools down -v
```

### Observed Output
```text
[1] BREAK IT: CONTIGUOUS KV WASTE VS PAGEDATTENTION + PREFIX CACHE
  Contiguous (max_seq=8K)     : admitted=18/120 | rejected=102 | max_conc=18 | VRAM_waste=81.81%
  PagedAttention (No Cache)  : admitted=120/120 | max_conc=60 | internal_frag=0.49% | prefill_saved=0.0%
  PagedAttention + Prefix Cache: admitted=120/120 | max_conc=60 | internal_frag=0.49% | matched_blks=7424/9609 | prefill_saved=77.71%

[2] BREAK IT: PREFILL-DECODE HEAD-OF-LINE BLOCKING VS DISAGGREGATED PD (4 GPUs)
  Co-located (4 unified GPUs)        | TTFT P50/P95= 28.6/ 357.1ms | TPOT P50/P95/P99=17.3/ 31.1/374.0ms | TPOT>35ms= 2.16% |  811.3 tok/s
  Disaggregated (2P+2D)              | TTFT P50/P95= 22.7/ 406.8ms | TPOT P50/P95/P99=18.2/ 22.1/ 22.4ms | TPOT>35ms= 0.00% |  797.0 tok/s
  Disaggregated (2P+2D+PrefixCache)  | TTFT P50/P95= 21.9/ 363.7ms | TPOT P50/P95/P99=17.9/ 22.2/ 22.4ms | TPOT>35ms= 0.00% |  820.8 tok/s

[3] MULTI-TENANT FINE-TUNES: DEDICATED VS NAIVE SWAP VS CACHED SGMV LORA
  Single-Model Ceiling (1 shared model)        | VRAM= 140.0GB | hit=100.0% | step=14.50ms | 1103.4 tok/s
  Dedicated Full Replicas (48 tenants x 140GB) | VRAM=6720.0GB | hit=100.0% | swaps=  0 | step=14.50ms |    0.0 tok/s (overhead=100.0%)
  Naive Uncached LoRA Swap (1 slot, serialized) | VRAM= 140.2GB | hit= 13.4% | swaps=693 | step=136.00ms |  117.7 tok/s (overhead=89.3%)
  Cached SGMV Multi-LoRA (16-slot LRU, batched) | VRAM= 142.4GB | hit= 75.5% | swaps=196 | step=20.86ms |  766.9 tok/s (overhead=30.5%)
```

### Key Takeaways Observed
1. **KV Fragmentation:** Contiguous reservation (`max_seq=8K`) rejected `102/120` requests (`81.81%` VRAM wasted), whereas PagedAttention admitted `120/120` with `0.49%` internal fragmentation, and Prefix Caching saved `77.71%` of prefill tokens (`7,424 / 9,609` blocks matched).
2. **HoL Isolation:** On identical 4-GPU budgets, Co-located GPUs hit `TPOT P99 = 374.0 ms` (`2.16%` SLO violations) whenever an 8K prompt stalled active chat batches. Disaggregated `2P+2D` dropped `TPOT P99` to `22.4 ms` (`0.00%` violations), and Prefix Caching compensated for RDMA KV transfer latency (`TTFT P95: 406.8 ms -> 363.7 ms`) while lifting total throughput to `820.8 tok/s`.
3. **Multi-LoRA Economics:** Dedicated 70B replicas for 48 tenants would need `6,720 GB` VRAM (OOM). Caching 16 hot adapters (`142.4 GB` total VRAM, `75.5%` hit rate) delivered `766.9 tok/s` (`6.5x` faster than uncached serial swapping at `117.7 tok/s`).

---

## 9. Interview Debrief

1. **Why batching scales Decode linearly while Prefill saturates quickly:** Decode reads all weights (`140 GB`) from HBM to multiply against 1 token vector per request (`~1 FLOP/byte` << H100 `295 FLOPs/byte` ridge point). Batching `B` requests amortizes that single HBM weight read across `B` tokens. Prefill already processes `L` tokens in parallel (`O(L)`), saturating Tensor Cores on a single 1K–2K prompt.
2. **Chunked Prefill (Sarathi-Serve) vs. Disaggregated PD (DistServe / Mooncake):** Chunked Prefill caps prefill chunk size (e.g., 512 tokens) piggybacked onto decode steps, avoiding dedicated RDMA KV transfer and idle pool imbalance, **but** forces Prefill and Decode to share identical TP/PP parallelism and still causes residual `~25–40 ms` decode interference + KV-pool contention. Disaggregated PD optimizes TP/parallelism independently per phase (`Prefill = high TP for low TTFT`, `Decode = higher DP / memory capacity`) at the cost of RDMA KV transfer (`~25 ms/4K`) and dynamic `P:D` autoscaling.
3. **Speculative Decoding + FP8 Quantization:** Speculative decoding (small draft model proposes `K` tokens verified in one parallel target forward pass) raises Decode's arithmetic intensity from `1` toward `K` FLOPs/byte — turning memory-bound latency into nearly free throughput gains when Decode batches are small. FP8 cuts both weight & KV bandwidth by `2x`, halving Decode step time and doubling max KV batch concurrency inside PagedAttention.
4. **Dynamic `P:D` Sizing:** Ratio follows token workload balance `P_time / D_time`: long-prompt RAG QA shifts nodes toward **Prefill** (`3P:1D`), while short-prompt reasoning/code generation shifts nodes toward **Decode** (`1P:3D`), rebalanced asynchronously via stateless worker draining or checkpointless weight reload.
