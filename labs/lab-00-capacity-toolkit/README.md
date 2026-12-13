# Lab 0 — Back-of-the-Envelope, Bandwidth & GPU/VRAM Sizing Toolkit

## 1. The Problem & Bottleneck
In System Design interviews (Backend, Data Engineering, ML, and GenAI), guessing hardware ("just put it in Redis" or "use a GPU cluster") without back-of-the-envelope math fails immediately. You cannot justify **sharding**, **CDNs**, **cache tiers**, **vector quantization**, or **disaggregated LLM serving** unless numbers prove a single node will melt.

---

## 2. Full HLD & Design Brief

### Functional Requirements (FRs)
1. **Web / API Capacity Estimator:** Convert DAU, requests/user/day, read:write ratio, payload sizes, and retention years into Avg/Peak QPS, 5-year storage (with replication), Ingress/Egress bandwidth, and 80/20 Cache RAM.
2. **ML & Vector Index Sizing:** Compute sparse embedding table RAM (`num_ids * dim * bytes`) and HNSW vector index RAM (`num_vectors * (dim * bytes + M * 2 * 4)`).
3. **LLM Inference & KV-Cache VRAM Sizing:** Compute model weight VRAM + per-request & batched KV-cache VRAM (`2 * layers * kv_heads * head_dim * seq_len * batch * dtype_bytes`) and flag when a single 80GB H100 GPU OOMs.
4. **Bottleneck Advisor:** Automatically flag single-node saturation limits (DB write QPS, NIC bandwidth, single-GPU VRAM) and recommend the exact scaling pattern (Labs 1–19).

### Non-Functional Requirements (NFRs)
* **Latency:** <10ms local CLI execution.
* **Portability:** Zero third-party dependencies (pure Python 3 stdlib) so it runs everywhere.
* **Clarity:** Print both exact metrics and interview-friendly rounded rules of thumb.

### Data Model
* `WebWorkload`: `name, dau, reads_per_user_day, writes_per_user_day, read_kb, write_kb, record_bytes, retention_years, replication_factor, peak_multiplier`
* `VectorWorkload`: `name, num_vectors, dim, dtype_bytes, hnsw_m`
* `LLMWorkload`: `name, params_b, layers, kv_heads, head_dim, seq_len, batch_size, weight_bytes, kv_bytes, gpu_vram_gb`

### Architecture
```text
  [CLI / Interview Presets]
             │
             ├──► [Web & Storage Engine] ──► QPS, Storage, Bandwidth, 80/20 Cache RAM
             ├──► [Vector & ML Engine]   ──► Embedding RAM, HNSW Graph Overhead
             └──► [LLM & VRAM Engine]    ──► Weights + KV-Cache VRAM, Max Concurrency
                        │
                        ▼
               [Bottleneck Advisor] ──► Flags Single-Node Limits -> Maps to Pattern Labs
```

### Decisions & Tradeoffs
* **Binary (`1024`) vs. Decimal (`1000`) & `86,400` vs. `10^5`:** Interviews favor fast mental math (`10^5` sec/day, `1000` bytes/KB), while real capacity planning uses exact `86,400` and `1024`. The toolkit computes exact values cleanly and explains the mental-math shortcut.
* **80/20 Cache Rule:** Caching 100% of data wastes RAM on cold tail records; sizing for 20% of daily read working set captures ~80% of traffic.
* **GQA Awareness in KV-Cache:** Modern models (Llama-3 70B) use Grouped-Query Attention (`8` KV heads instead of `64` Q heads), shrinking KV-cache $8\times$. Ignoring GQA causes wildly wrong VRAM estimates.

---

## 3. How to Run
```bash
.venv/bin/python labs/lab-00-capacity-toolkit/run_demo.py
```

### Verified Run Insights (What the Math Proves)
* **URL Shortener (100M DAU, 100:1 Read:Write):** `5,787` avg / `17,361` peak read QPS, `4.15 TB` raw (`12.45 TB` 3x replicated), `47.68 GB` 80/20 cache RAM → *triggers Lab 1 read-scaling*.
* **Mini YouTube (50M DAU):** `3.56 Tbps` peak egress, `305.94 PB` 3-year replicated storage → *proves mathematically why app servers can never proxy video (triggers Lab 1 CDN + Lab 4 Presigned URLs)*.
* **100M RAG Vectors (1536-d FP32, HNSW M=16):** `572.20 GB` raw + `11.92 GB` HNSW graph = `584.13 GB` RAM → *proves why you must shard or quantize (INT8/PQ)*.
* **Break-It LLM Case (70B without GQA, 32k ctx, batch=16):** `80.00 GB` KV-cache **per request** (`1.38 TB` total = 20 GPUs) vs. **Llama-3 70B with GQA + FP8 weights + 8k ctx:** drops to `2.50 GB` KV/request (`105.19 GB` total = 2 GPUs).

---

## 4. Interview Debrief (Numbers Every Engineer Must Know)
* **Seconds/day:** $86{,}400 \approx 10^5$ (so $100\text{M req/day} \approx 1{,}157\text{ QPS}$, mental shortcut $\approx 1{,}000\text{ QPS}$).
* **Single-Node Rules of Thumb:**
  * Postgres Primary writes: ~5k–10k simple TPS (drops fast with indexes/locks).
  * Redis single instance: ~100k ops/sec, ~25–100 GB RAM practical cap.
  * Standard Cloud VM NIC: 10 Gbps ($\approx 1.25\text{ GB/s}$).
  * 1x NVIDIA H100 GPU: 80 GB HBM3, ~3.35 TB/s memory bandwidth.
* **Latency Numbers:** L1/RAM ~100ns, Same-AZ Redis ~0.5ms, SSD random read ~100$\mu$s, Same-region DB roundtrip ~1–3ms, Cross-continent ~100–150ms.
