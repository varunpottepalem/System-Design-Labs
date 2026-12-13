# Complete Lab-by-Lab Mastery Guide

This guide walks you step-by-step through **all 20 Labs (`Lab 0`–`Lab 19`) and 5 Capstones (`Capstone 1`–`Capstone 5`)**: why each problem exists, how the solution works under the hood, which files to read, how to run and inspect live behavior, and what to look for in the output.

> **Golden Study Rule:** For every lab, **read its `README.md` (the HLD brief) first** before looking at any Python code. Understand the Problem, FRs/NFRs, Capacity Math, Data Model, and Tradeoffs — then run the lab and watch the failure ("Break It") happen live.

---

## 0. One-Time Setup & Interactive Exploration Toolkit

### Prerequisites & Setup
```bash
cp .env.example .env    # Optional: set GROQ_API_KEY for live LLM mode in Lab 19 & Capstone 5
make setup              # Creates .venv and installs workspace deps
make help               # Lists all Makefile targets
```

### Universal Ways to Explore Any Stack Live
By default, `make lab-XX` or `make capstone-XX` spins up containers, runs everything, and automatically tears down (`down -v`). Whenever you want to **pause and explore internals yourself**:

1. **Keep the stack running:**
   ```bash
   make up-capstone-01    # Works for any lab-01..19 or capstone-01..05
   ```
2. **Inspect Postgres / Redis / Redpanda (Kafka) directly inside Docker:**
   ```bash
   docker compose -f <dir>/docker-compose.yml exec postgres psql -U sysdesign -d <db>
   docker compose -f <dir>/docker-compose.yml exec redis redis-cli KEYS "*"
   docker compose -f <dir>/docker-compose.yml exec redpanda rpk topic list
   docker compose -f <dir>/docker-compose.yml logs -f
   ```
3. **Open Jaeger (`:16686`) & Prometheus (`:9090`) UIs in your browser (any Capstone):**
   ```bash
   docker run --rm --network <capstone-dir-name>_default -p 16686:16686 -p 9090:9090 \
     alpine/socat sh -c "socat TCP-LISTEN:16686,fork TCP:jaeger:16686 & socat TCP-LISTEN:9090,fork TCP:prometheus:9090 & wait"
   ```
4. **Clean up when finished:** `make down-<name>` (or `make down-all` to stop everything).

---

## Phase 0: The Interview Capacity Foundation

### Lab 0 — Back-of-the-Envelope Capacity, Bandwidth & GPU/VRAM Sizing
* **What You Learn:** How to convert vague prompts (`"100M DAU"`, `"70B LLM at 32k context"`) into concrete QPS, RAM, bandwidth, and GPU counts in 3 minutes — and spot the exact bottleneck that dictates which architecture pattern you need.
* **Read First:** [labs/lab-00-capacity-toolkit/README.md](./labs/lab-00-capacity-toolkit/README.md) · [cheatsheet.md](./labs/lab-00-capacity-toolkit/cheatsheet.md)
* **Inspect Code:** [estimator.py](./labs/lab-00-capacity-toolkit/estimator.py) · [run_demo.py](./labs/lab-00-capacity-toolkit/run_demo.py)
* **Run & Try It:**
  ```bash
  make lab-00
  ```
* **What to Look For:**
  * *URL Shortener (`100M DAU`, `100:1` R/W):* `5,787` avg / `17,361` peak QPS, `47.68 GB` 80/20 cache → flags why you need read scaling (Lab 1).
  * *Mini YouTube (`50M DAU`):* `3.56 Tbps` peak egress → proves API servers can never stream video bytes (CDN + Presigned S3, Lab 4).
  * *100M Vectors (`1536-d FP32`):* `584.13 GB` RAM → proves why HNSW needs sharding or SQ8/PQ quantization (Lab 14/15).
  * *70B LLM without GQA (`32k` ctx, `batch=16`):* `80 GB` KV-cache **per request** (`1.38 TB` = `20` GPUs) vs. GQA-8 + FP8 weights (`105.19 GB` = `2` GPUs).
* **Try Tweaking:** Edit batch size, context length, or DAU in `run_demo.py` and re-run to test different interview scenarios.

---

## Phase 1: Core Scaling Patterns

### Lab 1 — Pattern: Scaling Reads
* **Problem Solved:** A single database server melts under heavy read QPS (`Seq Scan`), stale replicas confuse writers (`replication lag`), and hot keys expiring simultaneously cause **thundering herds**.
* **Patterns Built:** Nginx edge proxy caching + L7 round-robin, Postgres streaming Primary/Replica + intentional `300-400 ms` lag, Composite B-Tree index, L1 in-memory LRU + L2 Redis + **Singleflight** request coalescing.
* **Read & Inspect:** [README.md](./labs/lab-01-scaling-reads/README.md) · [src/app.py](./labs/lab-01-scaling-reads/src/app.py) · [src/cache.py](./labs/lab-01-scaling-reads/src/cache.py)
* **Run & Try It:**
  ```bash
  make lab-01
  ```
* **What to Look For ("Break It" vs. Fix):**
  1. Dropping the composite index forces `Seq Scan` (`8.3 ms` on 100k rows) vs. `Index Scan` (`0.06 ms`, **~138x faster**).
  2. Immediate read on `postgres-replica` after Primary write returns **STALE** old value; `consistency=strong` routes the writer to Primary (**Read-Your-Own-Writes**).
  3. **80-concurrency Cache Stampede:** Naive Cache-Aside sends `40` duplicate queries straight to Postgres; Singleflight coalesces `38` waiters down to just `2` DB hits (`1` per app replica).

### Lab 2 — Pattern: Scaling Writes & Hot Keys
* **Problem Solved:** Naive `hash(key) % N` reshuffles `~75%` of data on shard resize, celebrity accounts melt a single shard (`hot key`), and uncompacted logs fill disks.
* **Patterns Built:** Consistent Hashing Ring (`100` virtual nodes), Scatter-Gather tail latency demo, Append-Only WAL/LSM compaction, Salted Hot-Key split writes + Copy-Reads + Redpanda write smoothing, Dynamo-style Quorum `(N, W, R)` + Read Repair.
* **Read & Inspect:** [README.md](./labs/lab-02-scaling-writes-hotkeys/README.md) · [consistent_hash.py](./labs/lab-02-scaling-writes-hotkeys/src/consistent_hash.py) · [hotkey.py](./labs/lab-02-scaling-writes-hotkeys/src/hotkey.py) · [write_smoother.py](./labs/lab-02-scaling-writes-hotkeys/src/write_smoother.py) · [quorum_sim.py](./labs/lab-02-scaling-writes-hotkeys/src/quorum_sim.py)
* **Run & Try It:**
  ```bash
  make lab-02
  ```
* **What to Look For:**
  1. Adding a 4th shard moves **74.5%** of 10k keys under modulo vs. **27.3%** with Consistent Hashing.
  2. WAL compaction shrinks `25,070 B -> 750 B` (**97% space saved**).
  3. Celebrity writes hit 100% on `shard-3` until `salt_buckets=16` spreads load cleanly; Redpanda buffers a `32,758/s` write spike and drains steadily at `1,198/s`.
  4. Under `N=3, W=2, R=1`, reading a lagging replica returns stale data; `W=2, R=2` (`W + R > N`) guarantees strong read + triggers Read Repair.

### Lab 3 — Pattern: Dealing with Contention
* **Problem Solved:** Flash sales oversell limited tickets under default `READ COMMITTED`, abandoned carts trap inventory forever, retries double-charge, and GC pauses defeat naive Redis locks.
* **Patterns Built:** Optimistic CAS (`WHERE version = v`), Pessimistic `SELECT ... FOR UPDATE`, `SERIALIZABLE` SQLSTATE `40001` retry loop, Atomic `hold_expires_at` TTL holds, Idempotency Key table, Storage **Fencing Tokens**.
* **Read & Inspect:** [README.md](./labs/lab-03-dealing-with-contention/README.md) · [booking.py](./labs/lab-03-dealing-with-contention/src/booking.py) · [dist_lock.py](./labs/lab-03-dealing-with-contention/src/dist_lock.py)
* **Run & Try It:**
  ```bash
  make lab-03
  ```
* **What to Look For:**
  1. 30 concurrent workers racing for `stock=1` without locks sell the same ticket to **6 winners** (`OVERSOLD=True`); CAS, `FOR UPDATE`, and `SERIALIZABLE` all guarantee `winners=1`.
  2. Idempotency replay returns cached `200_SOLD` (`replayed=True`), while reusing the key with a different payload rejects with `422_KEY_PAYLOAD_MISMATCH`.
  3. **Zombie Worker:** Worker A pauses `550 ms` past Redis `400 ms` lock TTL, wakes up with `fence_token=1`, and is **rejected** by Postgres (`token < 2`).

### Lab 4 — Pattern: Handling Large Blobs & Media Pipelines
* **Problem Solved:** Proxying multi-MB/GB uploads through FastAPI workers causes API OOM and slow synchronous timeouts; unreliable mobile networks drop full uploads.
* **Patterns Built:** Presigned MinIO `PUT` + Multipart chunked/resumable uploads (`ETag` part resume), Postgres asset metadata, Redpanda async ABR transcoding worker (`1080p / 720p / 360p` + `master.m3u8`).
* **Read & Inspect:** [README.md](./labs/lab-04-handling-large-blobs/README.md) · [s3_helpers.py](./labs/lab-04-handling-large-blobs/src/s3_helpers.py) · [transcoder_worker.py](./labs/lab-04-handling-large-blobs/src/transcoder_worker.py)
* **Run & Try It:**
  ```bash
  make lab-04
  ```
* **What to Look For:** Simulated mid-upload failure aborts part 2, resumes cleanly without re-uploading completed parts, and completes asynchronously via Redpanda workers.

### Lab 5 — Pattern: Counting at Scale & Probabilistic Structures
* **Problem Solved:** Updating a single DB row (`UPDATE views = views + 1`) serializes writers under lock contention, while tracking millions of unique visitors in `set()` eats gigabytes of RAM.
* **Patterns Built:** Sharded (16-way) + windowed counters, Mergeable **HyperLogLog** + Redis `PFADD/PFCOUNT`, **Count-Min Sketch** heavy hitters, **Bloom Filter** cache-penetration shield.
* **Read & Inspect:** [README.md](./labs/lab-05-counting-at-scale/README.md) · [counters.py](./labs/lab-05-counting-at-scale/src/counters.py) · [probabilistic.py](./labs/lab-05-counting-at-scale/src/probabilistic.py)
* **Run & Try It:**
  ```bash
  make lab-05
  ```
* **What to Look For:**
  1. Sharded + batched counters boost throughput **9.9x** (`3,118 -> 30,870 ops/s`) with exact `sum=1500`.
  2. HLL tracks `51,890` unique IDs in **`4.0 KB`** (`0.25%` error) vs. `4,623.2 KB` for exact `set()` (**1,156x smaller**).
  3. Bloom Filter rejects **98.79%** of bogus DB miss probes in `23.4 KB` with `0` false negatives.

### Lab 6 — Pattern: Async Jobs, Fan-Out & Real-Time Transport
* **Problem Solved:** Sync API requests block on slow tasks, failing jobs jam worker pools, celebrity posts blow up write fan-out (`20M` followers), and polling burns bandwidth.
* **Patterns Built:** Redpanda retries + jitter + Dead-Letter Queue (`async-jobs-dlq`), HMAC webhooks, **Hybrid Celebrity Fan-Out/Fan-In**, Long Polling vs. SSE vs. WebSockets over Redis Pub/Sub.
* **Read & Inspect:** [README.md](./labs/lab-06-async-fanout-realtime/README.md) · [app.py](./labs/lab-06-async-fanout-realtime/src/app.py) · [worker.py](./labs/lab-06-async-fanout-realtime/src/worker.py)
* **Run & Try It:**
  ```bash
  make lab-06
  ```
* **What to Look For:** Poison-pill job routes to `async-jobs-dlq` after 3 retries without blocking normal jobs; Hybrid Fan-Out cuts celebrity post write latency **209x** (`48.24 ms -> 0.23 ms`) while reader merge stays `0.32 ms`.

### Lab 7 — Pattern: Special Indexes & Proximity Search
* **Problem Solved:** `LIKE '%term%'` does full table scans, subtree DFS typeahead is too slow per keystroke, and single Geohash prefix lookups miss nearby drivers sitting `67m` across a grid boundary.
* **Patterns Built:** Inverted Index + **BM25**, Cached Top-K **Trie**, Geohash + **8-neighbor expansion**, Adaptive Quadtree, Redis `GEOSEARCH`.
* **Read & Inspect:** [README.md](./labs/lab-07-special-indexes-geo/README.md) · [inverted_index.py](./labs/lab-07-special-indexes-geo/src/inverted_index.py) · [trie.py](./labs/lab-07-special-indexes-geo/src/trie.py) · [geo_index.py](./labs/lab-07-special-indexes-geo/src/geo_index.py)
* **Run & Try It:**
  ```bash
  make lab-07
  ```
* **What to Look For:**
  1. BM25 searches 10k docs in `1.32 ms` (**13.9x faster** than linear scan).
  2. Cached Top-K Trie drops typeahead lookup from `9.43 ms` to **`0.0036 ms`** (**2,631x faster**).
  3. Geohash single-cell lookup returns `[]` on a border driver `67m` away; 8-neighbor expansion finds them immediately.

---

## Phase 2: Production Microservices, Durability & Resilience *(Strict TDD)*

### Lab 8 — Pattern: Microservices Boundaries, API Gateway & Discovery
* **Patterns Built:** DB-per-service isolation (`users_db`, `orders_db`), Redis TTL Heartbeat Service Registry ([shared/discovery.py](./shared/discovery.py)), JWT auth Gateway, Parallel API Composition (`asyncio.gather`), JSON log correlation (`X-Trace-Id` via [shared/logging_utils.py](./shared/logging_utils.py)).
* **Read & Inspect:** [README.md](./labs/lab-08-microservices-gateway/README.md) · [gateway/app.py](./labs/lab-08-microservices-gateway/services/gateway/app.py)
* **Run & Try Chaos:**
  ```bash
  make lab-08
  ```
  *Chaos drill (`SIGKILL orders-2`):* Follow Section 7 in [Lab 8 README](./labs/lab-08-microservices-gateway/README.md) to kill one `orders` replica mid-flight and watch Gateway failover cleanly with `10/10` 200 OKs.

### Lab 9 — Pattern: Multi-Step Durable Workflows (Outbox & Saga)
* **Patterns Built:** Atomic Postgres `outbox_events` inside the order transaction + `FOR UPDATE SKIP LOCKED` relay → Redpanda → Orchestrated **Saga** (`reserve -> charge -> confirm`, with automatic `release` **compensation** on payment decline).
* **Read & Inspect:** [README.md](./labs/lab-09-durable-workflows-saga/README.md) · [orders/app.py](./labs/lab-09-durable-workflows-saga/services/orders/app.py) · [orchestrator/app.py](./labs/lab-09-durable-workflows-saga/services/orchestrator/app.py)
* **Run & Try Chaos:**
  ```bash
  make lab-09
  ```
  *Chaos drill (Stop Redpanda mid-checkout):* Follow Section 7 in [Lab 9 README](./labs/lab-09-durable-workflows-saga/README.md) to stop Redpanda, create orders safely in Postgres, restart Redpanda, and verify outbox drain completes cleanly.

### Lab 10 — Pattern: Handling Failure & Resilience (Bulkhead, Circuit Breaker, Metrics)
* **Patterns Built:** Atomic Redis Lua Token Bucket, State-Machine **Circuit Breaker** (`CLOSED -> OPEN -> HALF_OPEN`), Per-Route **Bulkheads** ([shared/resilience.py](./shared/resilience.py)), Upstream Deadlines, `prom/prometheus` scraping `/metrics`.
* **Read & Inspect:** [README.md](./labs/lab-10-resilience-tracing/README.md) · [edge_api/app.py](./labs/lab-10-resilience-tracing/services/edge_api/app.py) · [shared/resilience.py](./shared/resilience.py)
* **Run & Try Chaos:**
  ```bash
  make lab-10
  ```
  *What to Notice (`scripts/chaos_cascade.py`):* When `payments` hangs for `3,000 ms`, Bulkhead B caps checkout waiting at `3` slots + `300 ms` timeout while Bulkhead A keeps `/api/catalog` `20/20` healthy (`P99 = 56.9 ms`).

### Lab 11 — Pattern: Distributed Coordination, Snowflake IDs & Fencing
* **Patterns Built:** 64-bit Snowflake generator with clock-rollback guard (`id_gen`), Redis TTL Lease Leader Election + strictly monotonic **Fencing Token** checked inside Postgres (`leader_worker`).
* **Read & Inspect:** [README.md](./labs/lab-11-coordination-snowflake/README.md) · [id_gen/app.py](./labs/lab-11-coordination-snowflake/services/id_gen/app.py) · [leader_worker/app.py](./labs/lab-11-coordination-snowflake/services/leader_worker/app.py)
* **Run & Try Chaos:**
  ```bash
  make lab-11
  ```
  *Chaos drill (`SIGKILL` active leader):* See [Lab 11 README](./labs/lab-11-coordination-snowflake/README.md) to kill the elected leader, verify standby election, and verify stale token rejection in Postgres.

---

## Phase 3: Large-Scale Data Engineering Patterns

### Lab 12 — Pattern: Reliable Ingestion & Lakehouse Hygiene
* **Problem Solved:** Polling `updated_at` misses hard deletes, dirty events corrupt warehouses, duplicates inflate KPIs, and micro-batch streaming creates thousands of tiny Parquet files (`small-files problem`).
* **Patterns Built:** Log-based **CDC** (`INSERT`/`UPDATE`/`DELETE`) → Redpanda → Quarantine Quality Gate + **MinHash LSH** near-dedup → **Medallion** (`Bronze -> Silver SCD Type 2 -> Gold`) in MinIO Parquet + **Bin-Packing Compaction** queried by DuckDB.
* **Read & Inspect:** [README.md](./labs/lab-12-lakehouse-cdc-compaction/README.md) · [medallion_pipeline.py](./labs/lab-12-lakehouse-cdc-compaction/src/medallion_pipeline.py) · [compactor.py](./labs/lab-12-lakehouse-cdc-compaction/src/compactor.py)
* **Run & Try It:**
  ```bash
  make lab-12
  ```
* **What to Look For:** Negative-price `p4` quarantines cleanly, near-duplicate `p2/p1` drops via MinHash, hard-delete closes `p3` (`is_current=False`), and compacting `120` Parquet files into `1` speeds up DuckDB **83.1x** (`199.7 ms -> 2.4 ms`).

### Lab 13 — Pattern: Stateful Stream-Stream Joins & Skew Mitigation
* **Problem Solved:** Out-of-order late ad clicks arrive after impressions, unbounded RocksDB-style join windows OOM RAM, and viral campaigns (`flash_sale = 80%` traffic) melt Partition 1 while 3 other partitions sit idle.
* **Patterns Built:** Event-Time Watermarks + Disk-Backed SQLite WAL State Store with TTL eviction + **Dynamic Key Salting** (`#0..3`) with two-stage partial aggregation on 4-partition Redpanda.
* **Read & Inspect:** [README.md](./labs/lab-13-stream-joins-skew/README.md) · [stream_join.py](./labs/lab-13-stream-joins-skew/src/stream_join.py) · [salting.py](./labs/lab-13-stream-joins-skew/src/salting.py)
* **Run & Try It:**
  ```bash
  make lab-13
  ```
* **What to Look For:** Naive partitioning sends `82.5%` (`330/400`) of events to one partition; salting balances load down (`47.7%` peak on `P=4`, illustrating $S \gg P$ tuning) while attributing `200/200` joins.

---

## Phase 4: Tier-1 ML System Design Patterns

### Lab 14 — Pattern: Eliminating Training-Serving Skew & Scaling Sparse IDs
* **Problem Solved:** Offline AUC looks great (`0.89`) while online models crash (`0.56`) due to **temporal leakage** or slightly mismatched feature formulas (**Training-Serving Skew**), and terabyte embedding tables blow up RAM.
* **Patterns Built:** Shared Feature Registry powering **DuckDB `ASOF JOIN`** offline + **Redis** sub-ms KV Store online; Feature Hashing + **INT8 Quantization** + **LFU** Cold-ID Eviction.
* **Read & Inspect:** [README.md](./labs/lab-14-feature-store-sparse-ids/README.md) · [feature_store.py](./labs/lab-14-feature-store-sparse-ids/src/feature_store.py) · [sparse_embeddings.py](./labs/lab-14-feature-store-sparse-ids/src/sparse_embeddings.py)
* **Run & Try It:**
  ```bash
  make lab-14
  ```
* **What to Look For:** Temporal leak inflates offline AUC (`0.887`) then collapses online (`0.559`); window-definition skew collapses AUC (`0.515`); Unified Registry + `ASOF` restores `0.927` (`0.072 ms` Redis serve); INT8 + LFU cuts embedding RAM **18.8x** (`0.99998` cosine retention).

### Lab 15 — Pattern: Multi-Stage Ranking, Sampling Bias & Calibration
* **Problem Solved:** Deep scorers break `< 50 ms` SLAs across millions of items, optimizing clicks alone promotes clickbait, and popularity-biased negative sampling ruins **`eCPM = pCTR * Bid`**.
* **Patterns Built:** **FAISS Two-Tower** (Flat vs. IVF ANN) → **MMoE Multi-Objective Utility** ($w_1 P(\text{Click}) + w_2 P(\text{Watch}) - w_3 P(\text{Hide})$) + Diversity/Position Bias → **`logQ` Bias Correction + Platt Calibration (ECE)**.
* **Read & Inspect:** [README.md](./labs/lab-15-ranking-calibration/README.md) · [retrieval.py](./labs/lab-15-ranking-calibration/src/retrieval.py) · [ranker_mmoe.py](./labs/lab-15-ranking-calibration/src/ranker_mmoe.py) · [calibration.py](./labs/lab-15-ranking-calibration/src/calibration.py)
* **Run & Try It:**
  ```bash
  make lab-15
  ```
* **What to Look For:** Click-only ranking fills `10/10` top slots with clickbait (`MMoE + Diversity` drops it to **`0/10`**); biased downsampling breaks probabilities (`ECE = 0.2459`, `eCPM MAE = $1.32`), which `logQ` + Platt fixes (`ECE = 0.0048`, `MAE = $0.03`).

### Lab 16 — Pattern: Online Adaptation, Delayed Feedback & Safe ML Rollouts
* **Problem Solved:** Concept drift breaks yesterday's batch model (`AUC = 0.427`), training on unobserved conversions pulls probabilities too low (`delayed labels`), and global metrics hide mobile-only bugs (**Slice ECE trap**).
* **Patterns Built:** Redpanda Delayed-Join Online SGD Updater, **Shadow Isolation** + Static A/B vs. **Thompson-Sampling MAB**, **PSI / KS Drift** & **Slice ECE**.
* **Read & Inspect:** [README.md](./labs/lab-16-online-ml-rollouts/README.md) · [online_learner.py](./labs/lab-16-online-ml-rollouts/src/online_learner.py) · [model_router.py](./labs/lab-16-online-ml-rollouts/src/model_router.py) · [drift_monitor.py](./labs/lab-16-online-ml-rollouts/src/drift_monitor.py)
* **Run & Try It:**
  ```bash
  make lab-16
  ```
* **What to Look For:** Online Delayed-Join recovers shifted AUC (`0.427 -> 0.912`); Thompson MAB slashes regret **96.6%** (`90.0 -> 3.1`); PSI fires (`1.01 > 0.25`) before labels arrive; global `ECE = 0.059` masks broken `mobile_slice_ECE = 0.407`.

---

## Phase 5: Frontier AI & GPU Infrastructure

### Lab 17 — Pattern: Scaling LLM Inference (Disaggregated PD, PagedAttention & Multi-LoRA)
* **Problem Solved:** Contiguous KV buffers reject 85% of bursts, 8K-token prefills freeze active decode users (**Head-of-Line blocking**), and 48 per-tenant 70B fine-tunes need `6.7 TB` VRAM.
* **Patterns Built:** Discrete-event GPU simulator contrasting **Contiguous vs. PagedAttention + Prefix Cache**, **Co-located vs. Disaggregated `2P+2D` PD** (modeled RDMA KV transfer), and **16-Slot LRU SGMV Multi-LoRA**.
* **Read & Inspect:** [README.md](./labs/lab-17-llm-inference-serving/README.md) · [kv_paged_attention.py](./labs/lab-17-llm-inference-serving/src/kv_paged_attention.py) · [pd_disaggregated.py](./labs/lab-17-llm-inference-serving/src/pd_disaggregated.py) · [lora_batcher.py](./labs/lab-17-llm-inference-serving/src/lora_batcher.py)
* **Run & Try It:**
  ```bash
  make lab-17
  ```
* **What to Look For:**
  1. Contiguous KV rejects `102/120` requests (`81.8%` VRAM wasted); PagedAttention admits `120/120` (`0.49%` frag) + Prefix Cache saves `77.7%` prefill FLOPs.
  2. Co-located GPUs spike `TPOT P99 = 374.0 ms` behind 8K prompts; Disaggregated `2P+2D` locks `TPOT P99 = 22.4 ms` (`0.00%` violations).
  3. Cached Multi-LoRA hits `766.9 tok/s` (`+2.4 GB` VRAM) vs. `117.7 tok/s` naive serial swapping (**6.5x faster**).

### Lab 18 — Pattern: Fault-Tolerant Distributed Training (FSDP & Async Checkpointing)
* **Problem Solved:** `70B` mixed-precision + AdamW state (`1,120 GB`) OOMs DDP/ZeRO-1/ZeRO-2, blocking Rank-0 gather checkpoints OOM host DRAM or stall GPUs, and node crashes discard hours of progress.
* **Patterns Built:** `DDP` / `ZeRO-1` / `ZeRO-2` / `FSDP (ZeRO-3)` VRAM + Prefetch-Overlap simulator; real **MinIO S3** Parallel Sharded Async Checkpoints + `_MANIFEST.json` atomic commit + injected **Rank-3 crash** & **`8 -> 7` Elastic Resharding**.
* **Read & Inspect:** [README.md](./labs/lab-18-distributed-training-fsdp/README.md) · [fsdp_sim.py](./labs/lab-18-distributed-training-fsdp/src/fsdp_sim.py) · [async_checkpoint.py](./labs/lab-18-distributed-training-fsdp/src/async_checkpoint.py)
* **Run & Try It:**
  ```bash
  make lab-18
  ```
* **What to Look For:** Async sharded cuts GPU pause **7.9x** (`882.2 ms -> 111.5 ms`), ignores crash-corrupted `step-15` (missing manifest), recovers cleanly in `62.2 ms` onto `7` ranks, and still beats crash-free Sync Goodput (`55.6%` vs `48.6%`).

### Lab 19 — Pattern: Enterprise ACL-RAG, Cascaded Safety & Agentic Runtimes
* **Problem Solved:** Post-filtering vector search returns `0` docs to restricted users (`recall starvation`), calling LLM judges on every chat is too slow/expensive, global caches leak Admin secrets to Interns, and agents loop infinitely.
* **Patterns Built:** **Pre-Filtered `pgvector` + BM25 RRF**, **3-Tier Safety Funnel** (Regex → TF-IDF ML → LLM Judge), **ACL-Scoped Redis Semantic Cache + TPM Bucket**, **Postgres-Checkpointed Agent** + Loop Guard + **DPO Eval Harness**.
* **Read & Inspect:** [README.md](./labs/lab-19-acl-rag-safety-agents/README.md) · [acl_rag.py](./labs/lab-19-acl-rag-safety-agents/src/acl_rag.py) · [safety_cascade.py](./labs/lab-19-acl-rag-safety-agents/src/safety_cascade.py) · [ai_gateway.py](./labs/lab-19-acl-rag-safety-agents/src/ai_gateway.py) · [agent_runtime.py](./labs/lab-19-acl-rag-safety-agents/src/agent_runtime.py)
* **Run & Try It:**
  ```bash
  make lab-19
  ```
* **What to Look For:** Post-filter returns `0` chunks while Pre-filter returns `5` with `admin_leaks=0`; Safety saves `55.6%` Judge calls (`8.27 ms` avg); Admin→Eng semantic cache isolation blocks leaks (`False`) while paraphrases speed up **22x**; crashed agent resumes at step 2 & runaway tool halts at step 2.

---

## Phase 6: End-to-End Production Capstones *(Strict TDD + Chaos + 3-Pillar Observability)*

Every Capstone combines multiple labs into a production multi-service stack with **Nginx L7 LB**, **Prometheus metrics**, **Jaeger distributed OTLP tracing**, **trace-correlated JSON logs**, strict **Pytest** integration suites, and **`SIGKILL` chaos tests**.

| Capstone | Services & Infrastructure | Run Tests | Run Chaos (`SIGKILL`) | Key Things to Verify in Code & Traces |
| :--- | :--- | :--- | :--- | :--- |
| **[Capstone 1: URL Shortener + Analytics](./capstones/capstone-01-url-shortener/README.md)** | `nginx`, `shortener-svc`, `2x redirect-svc`, `analytics-worker`, `postgres`, `redis`, `redpanda`, `prometheus`, `jaeger` | `make capstone-01` | `make chaos-capstone-01` | Snowflake+Base62, Lua Token Bucket `429`, `302` Singleflight (`30` reqs → `<=2` DB hits), `__NULL__` neg cache, Redpanda→HLL/CMS/DuckDB, Jaeger trace `redirect-svc → analytics-worker` |
| **[Capstone 2: Mini YouTube / Media Platform](./capstones/capstone-02-media-platform/README.md)** | `nginx`, `upload-api`, `transcode-worker`, `minio`, `postgres`, `redis`, `redpanda`, `prometheus`, `jaeger` | `make capstone-02` | `make chaos-capstone-02` | Presigned direct-to-MinIO upload (`0` bytes proxied by API), Redpanda manual-commit ABR (`360p/720p/1080p`), SSE live `READY` push, GIN FTS search, cached manifest, Jaeger trace `upload-api → transcode-worker` |
| **[Capstone 3: Payment Ledger & Fraud ML](./capstones/capstone-03-payment-fraud/README.md)** | `nginx`, `payment-gateway`, `outbox-relay`, `settlement-worker`, `postgres`, `redis`, `redpanda`, `prometheus`, `jaeger` | `make capstone-03` | `make chaos-capstone-03` | 50-way concurrent hot-wallet CAS drain (exact cent conservation), Shadow ML exception isolation, Transactional Outbox + Compensating Saga, delayed chargeback SGD, 3-hop Jaeger trace `payment-gateway → outbox-relay → settlement-worker` |
| **[Capstone 4: TikTok/Meta Feed & Ad Auction](./capstones/capstone-04-recsys-ads/README.md)** | `nginx`, `feed-api`, `ranking-svc`, `stream-worker`, `redis`, `redpanda`, `prometheus`, `jaeger` | `make capstone-04` | `make chaos-capstone-04` | DuckDB `ASOF` parity, Hybrid Celebrity Fan-In, `faiss-cpu` Two-Tower + MMoE (`0` clickbait top-3), `logQ+Platt` `eCPM` auction, `8`-way skewed Redpanda salting, Redis outage `fallback_priors` degradation, Jaeger HTTP + Redpanda traces |
| **[Capstone 5: Enterprise AI Assistant Cluster](./capstones/capstone-05-enterprise-ai/README.md)** | `nginx`, `ai-gateway`, `rag-agent-svc`, `pgvector`, `redis`, `prometheus`, `jaeger` | `make capstone-05` | `make chaos-capstone-05` | TPM `429`, 3-Tier Safety Cascade, Tenant+ACL Semantic Cache, Pre-filtered `pgvector`+BM25 RRF (`0` Admin leaks), Postgres Agent crash resume + loop halt, Disaggregated PD check, Groq/Mock LLM, Jaeger trace `ai-gateway → rag-agent-svc` |

---

## 7. Quick Role-Based Interview Prep Tracks

- **Backend / Distributed Systems SWE:** `lab-00` → `lab-01` → `lab-02` → `lab-03` → `lab-05` → `lab-06` → `lab-08` → `lab-09` → `lab-10` → `lab-11` → `capstone-01` → `capstone-02` → `capstone-03`
- **Data / Streaming Platform Engineer:** `lab-00` → `lab-02` → `lab-05` → `lab-06` → `lab-12` → `lab-13` → `lab-14` → `capstone-01` → `capstone-04`
- **Tier-1 ML / RecSys / Ads Engineer:** `lab-00` → `lab-05` → `lab-06` → `lab-13` → `lab-14` → `lab-15` → `lab-16` → `capstone-03` → `capstone-04`
- **Frontier AI / LLM / GPU Infra Engineer:** `lab-00` → `lab-01` → `lab-07` → `lab-10` → `lab-17` → `lab-18` → `lab-19` → `capstone-05`
