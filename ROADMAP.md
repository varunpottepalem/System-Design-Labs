# Practical System Design Mastery Roadmap (AI-Executable Blueprint)

> **Purpose of This Document:** This file is a complete, self-contained specification designed to be executed directly with an AI coding assistant. Any AI session reading this file has everything required to design, scaffold, test, break, and debrief every lab and capstone consistently.

---

## 1. Core Philosophy & Learning Contract

1. **Problem → Pattern Driven:** Real interviews test *when a system hits a specific bottleneck, which pattern solves it and at what tradeoff*—not isolated tool trivia.
2. **Mandatory HLD-First Gate (Every Lab & Capstone):** Before writing **any** code, the AI must present and walk through:
   * **The Problem & Trigger:** Where and why a naive architecture fails.
   * **FRs & NFRs:** Functional scope, latency SLOs (p50/p95/p99), throughput (QPS/TPS), availability, consistency model (CAP/PACELC), durability.
   * **Capacity Estimation:** Avg/Peak QPS, storage growth (5-year + replication), ingress/egress bandwidth, cache RAM (80/20), and ML/LLM memory (embedding tables, HNSW RAM, KV-cache VRAM).
   * **Data Model & State Layout:** Entities, SQL/NoSQL schemas, composite/special indexes, partition keys, or feature/embedding schemas.
   * **Architecture Diagram:** Clear ASCII/Mermaid diagram covering **Write Path**, **Read Path**, and **Async Path**.
   * **Decisions & Tradeoffs ("Why?"):** Explicitly defend *why* each technology, consistency level, and pattern was chosen over alternatives (latency vs. consistency, write amplification, memory vs. accuracy, SPOFs, operational complexity).
3. **Code Abstraction & TDD Policy (Strictly Scoped):**
   * **Pattern & Simulation Labs (Phase 0, Phase 1, Phases 3–5):** Keep Python implementations **clean and abstracted** around the core mechanics. **Skip heavy TDD ceremonies**—use lightweight verification scripts and chaos/load benchmarks to observe the failure and verify the fix quickly.
   * **Microservices Labs & Capstones (Phase 2 & Phase 6):** Switch to **production-grade code + strict TDD (`Red → Green → Refactor`)**:
     1. Write failing `pytest` unit, API contract, concurrency, and failure tests **first** (`RED`).
     2. Implement real service boundaries (`FastAPI` + `uvicorn`), DB-per-service isolation, structured JSON logging with `X-Trace-Id`, timeouts, `/health/live` & `/health/ready` probes, graceful shutdown, and idempotency/outbox reliability until tests pass (`GREEN`).
     3. Refactor cleanly while keeping tests green.
4. **Break It on Purpose (Mandatory in Every Lab):** Every lab must include an explicit chaos/load command that triggers the failure mode *before* (or contrasting against) the pattern fix (e.g., cache stampede, double-spend race, hot-key shard melt, replication lag stale read, stream skew OOM, training-serving skew, logQ calibration drift, prefill-decode HoL blocking).
5. **Interview Debrief (End of Every Lab):** Summarize when to use it, bottlenecks, failure modes, real-world equivalents, and common Staff/Senior interview trap questions.
6. **Single-Branch Git & Self-Contained `README.md` Policy:**
   * Work strictly on the single `main` branch (no feature/phase branches).
   * Commit cleanly at the end of every phase (tagged `phase-0`, `phase-1`, etc.).
   * Put **all** deep learning material (FRs, NFRs, capacity math, schemas, diagrams, tradeoffs, chaos failure observations, and interview debriefs) inside each lab's `README.md` and index them in the root `README.md` for end-to-end review.

---

## 2. Repository Structure & Conventions

```text
System Design Practical/
├── ROADMAP.md                      # This master specification & progress tracker
├── .gitignore                      # Ignore .venv, __pycache__, .env, *.db, local data volumes
├── .env.example                    # GROQ_API_KEY=..., default local endpoints
├── Makefile                        # Optional convenience targets (test, up, down, lint)
├── shared/                         # Reusable open-source helpers (logging, trace_id, groq_client)
│   ├── __init__.py
│   ├── logging_utils.py            # Structured JSON logger with trace_id propagation
│   └── llm_client.py               # Free Groq API client (via GROQ_API_KEY) + offline deterministic fallback
├── labs/
│   ├── lab-00-capacity-toolkit/
│   ├── lab-01-scaling-reads/
│   ├── ...
│   └── lab-19-enterprise-ai-rag-safety-agents/
└── capstones/
    ├── capstone-01-url-shortener/
    ├── capstone-02-media-platform/
    ├── capstone-03-payment-fraud/
    ├── capstone-04-recsys-ads/
    └── capstone-05-enterprise-ai/
```

### Standard Per-Lab Layout
* **Pattern/Simulation Labs:** `README.md` (HLD brief + diagram + debrief), `docker-compose.yml` (when infra containers are used), `src/` (clean abstracted modules), `run_demo.py` (normal vs. break-it scenario).
* **Microservices & Capstones:** `README.md`, `docker-compose.yml`, `services/<service_name>/` (each with `Dockerfile`, `app.py`, `db.py`, `requirements.txt`), `tests/` (`pytest` suite written **before** implementation), `scripts/chaos_test.py`.

---

## 3. Free & Open-Source + Docker Stack Matrix

*Note: Zero paid cloud services. Everything runs locally via Python 3 + Docker (`docker compose` or `/Applications/Docker.app/Contents/Resources/cli-plugins/docker-compose`).*

| Layer | Open-Source Tool / Docker Image | Used In |
| :--- | :--- | :--- |
| **App & Microservices** | Python 3, `fastapi`, `uvicorn`, `httpx`, `pydantic`, `pytest`, `pytest-asyncio` | All Labs & Capstones |
| **Relational & Vector DB** | `postgres:16-alpine`, `pgvector/pgvector:pg16`, `sqlite3` (stdlib) | Labs 1, 3, 8, 9, 12, 19, Capstones |
| **Cache, Locks & Pub/Sub** | `redis:7-alpine` (or `valkey/valkey:7-alpine`) | Labs 1, 2, 3, 5, 6, 10, 14, 19, Capstones |
| **Edge / L7 Reverse Proxy** | `nginx:alpine` or `envoyproxy/envoy:v1.31-latest` | Labs 1, 8, 10, Capstones |
| **Object Storage (S3)** | `pgsty/minio:latest` (or `chrislusf/seaweedfs`) | Labs 4, 12, 18, Capstone 2 |
| **Streaming / Log Broker** | `redpandadata/redpanda:latest` (Kafka-API compatible, lightweight) | Labs 6, 9, 12, 13, 16, Capstones |
| **Analytics & Lakehouse** | `duckdb`, `pyarrow` (Parquet), local Iceberg-style manifest tables | Labs 12, 13, Capstones 1, 4 |
| **Observability** | `prom/prometheus`, `jaegertracing/all-in-one` (OpenTelemetry OTLP) | Labs 8, 10, Capstones |
| **ML & AI (Local + Groq)** | `numpy`, `scikit-learn`, `faiss-cpu`, Groq API (`GROQ_API_KEY` env var) + offline mock/Ollama fallback | Labs 14–19, Capstones 3–5 |

### Security & Secrets Rule
* Never hardcode `GROQ_API_KEY` or DB passwords in tracked files. Load via `.env` (gitignored) and provide `.env.example`.
* `shared/llm_client.py` must automatically fall back to a deterministic local simulator if `GROQ_API_KEY` is unset so tests and offline runs always succeed.

---

## 4. The 3 Interview Execution Playbooks

* **Backend / Microservices HLD (5 Steps):** FRs/NFRs (CAP/PACELC) → Back-of-the-Envelope Math → API & Data Model → Read/Write/Async Architecture → Problem-Pattern Deep Dives & SPOFs.
* **Data Engineering HLD (5 Steps):** Volume/Velocity/SLA → Ingestion (Log CDC vs. Event Stream + Dedup) → Storage (Lakehouse / Parquet / Medallion + Compaction) → Stateful Processing (Stream-Stream Joins, Watermarks, Skew Salting, RocksDB TTL) → Serving, Quality Gates & Lineage.
* **ML & AI System Design (6 Steps):** Latency/VRAM SLA → Task Framing (Classification / Multi-Objective Ranking / GenAI) + Offline (AUC, GAUC, NDCG, ECE) & Online Metrics → Data, Labels & Feature Store (Point-in-Time + Delayed Attribution) → Sparse Embeddings, Negative Sampling + logQ Correction, Calibration → Serving (Two-Stage Funnel, Online Learning, PD Disaggregation, LoRA) → Drift (PSI/ECE), Exploration & Feedback Loops.

---

## 5. Detailed Lab-by-Lab Specification

### Phase 0: The Interview & Capacity Foundation

- [x] **Lab 0: Back-of-the-Envelope, Bandwidth & GPU/VRAM Sizing Toolkit**
  * **Problem Solved:** Converting vague interview scale ("100M DAU", "10k QPS 70B LLM") into hard QPS, storage, bandwidth, cache RAM, and VRAM numbers in 3 minutes.
  * **Docker / Stack:** Python 3 CLI (`rich` or stdlib `argparse`/`dataclasses`).
  * **Deliverables:** `labs/lab-00-capacity-toolkit/estimator.py`, `cheatsheet.md`.
  * **Verification:** Validate sample capacity calculations for Twitter-scale read/write, YouTube blob bandwidth, and 70B FP16 KV-cache sizing (`2 * layers * kv_heads * head_dim * seq_len * batch * bytes`).
  * **Interview Debrief:** Power-of-2 bytes, 86,400 sec/day ($\approx 10^5$), peak-to-avg multipliers ($3\times\text{–}5\times$), latency numbers every engineer should know.

---

### Phase 1: Core Scaling Patterns *(Abstracted Code + Chaos Verification; No Heavy TDD)*

- [x] **Lab 1: Pattern — Scaling Reads**
  * **Problem Solved:** A single DB slows down and melts under 100:1 read-heavy traffic, unindexed scans, or viral cache thundering herds.
  * **Patterns Built:** DB B-Tree/Composite Indexing + CDN/Edge caching layer + L7 Reverse Proxy (Round-Robin / Least-Conn / Health Checks) + Postgres Primary/Read-Replica (replication lag) + L1/L2 Cache-Aside + Singleflight & Jittered TTL (Stampede defense).
  * **Docker / Stack:** `nginx:alpine`, `postgres:16-alpine` (primary + replica), `redis:7-alpine`, Python FastAPI app.
  * **Deliverables:** `docker-compose.yml`, `src/app.py`, `src/cache.py`, `run_demo.py`.
  * **Break It:** (1) Query unindexed column vs. composite index; (2) Read immediately after write to observe replica lag; (3) Expire a hot key under 100 concurrent requests to trigger a **Cache Stampede**, then enable Singleflight + Jitter.
  * **Interview Debrief:** L4 vs. L7 LB, Cache-Aside vs. Read/Write-Through vs. Write-Back, replication lag fixes (read-your-own-writes routing), cache invalidation tradeoffs.

- [x] **Lab 2: Pattern — Scaling Writes & Hot Keys**
  * **Problem Solved:** A single primary DB hits write/disk I/O limits, naive `hash % N` breaks during scaling, cross-shard queries fail, and a celebrity hot key melts one shard.
  * **Patterns Built:** Consistent Hashing with Virtual Nodes + **Scatter-Gather** cross-shard queries + **Queue-based Write Smoothing** + Append-only WAL/LSM storage engine (sequential I/O + compaction) + Hot-Key Mitigation (Local Cache, Copy-Reads, Split-Writes/Salted Shards) + Leaderless Quorum ($N=3, W=2, R=2$).
  * **Docker / Stack:** Python 3 + `redpandadata/redpanda` (write smoothing) + `redis:7-alpine` / local storage files.
  * **Deliverables:** `src/consistent_hash.py`, `src/wal_lsm.py`, `src/quorum_sim.py`, `src/hotkey.py`, `run_demo.py`.
  * **Break It:** Add/remove a shard with `mod N` vs. Consistent Hashing (% keys moved); hammer one celebrity key to overload Shard 0, then enable Copy-Reads + Split-Writes; test stale reads when $W + R \le N$.
  * **Interview Debrief:** B-Tree vs. LSM write amplification, Scatter-Gather p99 tail latency, cross-shard ACID loss, CAP/PACELC.

- [x] **Lab 3: Pattern — Dealing with Contention**
  * **Problem Solved:** Concurrent users double-book the same seat/balance, hold inventory indefinitely, or client retries create duplicate charges.
  * **Patterns Built:** DB Isolation Levels (Read Committed vs. Serializable) + Optimistic Locking (CAS `version`) + Pessimistic Locking (`SELECT ... FOR UPDATE`) + **TTL Reservation Holds** (auto-expiry) + Distributed Lock Leases with Fencing Tokens (Redis) + Idempotency Keys.
  * **Docker / Stack:** `postgres:16-alpine`, `redis:7-alpine`, Python async workers.
  * **Deliverables:** `docker-compose.yml`, `src/booking.py`, `src/dist_lock.py`, `run_demo.py`.
  * **Break It:** Fire 50 concurrent workers to buy the last 1 seat without locks (observe oversell); simulate a GC pause expiring a Redis lock and show **Fencing Tokens** rejecting the zombie writer.
  * **Interview Debrief:** Optimistic vs. pessimistic tradeoffs under high vs. low contention, Ticketmaster 10-min seat holds, why Redis Redlock alone isn't safe without fencing tokens.

- [x] **Lab 4: Pattern — Handling Large Blobs & Media Pipelines**
  * **Problem Solved:** Streaming large images/videos through API servers exhausts app memory and bandwidth.
  * **Patterns Built:** Object Storage (`MinIO` S3) + decoupled Metadata DB (`Postgres`) + **Presigned URLs** (direct client upload/download bypassing API servers) + **Chunked/Multipart Resumable Uploads** + Async **Transcoding DAG** (HLS/ABR chunking simulation).
  * **Docker / Stack:** `pgsty/minio:latest`, `postgres:16-alpine`, `redpandadata/redpanda`, Python API + worker.
  * **Deliverables:** `docker-compose.yml`, `src/api.py`, `src/uploader_client.py`, `src/transcoder_worker.py`, `run_demo.py`.
  * **Break It:** Kill the client mid-multipart upload and resume from the last uploaded part without re-uploading completed chunks; compare API server memory when proxying vs. Presigned URLs.
  * **Interview Debrief:** Presigned URL security/TTL, multipart ETags, Adaptive Bitrate Streaming (ABR), CDN edge caching of video segments.

- [x] **Lab 5: Pattern — Counting at Scale & Probabilistic Structures**
  * **Problem Solved:** Real-time "likes/views/unique visitors" cause massive DB row-lock contention and memory blowups.
  * **Patterns Built:** Sharded Write Counters + Memory-Buffered Windowed Batching + **HyperLogLog** (cardinality), **Count-Min Sketch** (Top-K heavy hitters), and **Bloom Filter** (set membership).
  * **Docker / Stack:** `redis:7-alpine`, `postgres:16-alpine`, Python benchmark runner.
  * **Deliverables:** `docker-compose.yml`, `src/counters.py`, `src/probabilistic.py`, `run_demo.py`.
  * **Break It:** Benchmark 10k concurrent increments on a single Postgres row vs. 16 sharded counters + windowed flush; track 1M unique IDs in a Python `set()` vs. HyperLogLog (memory & error % comparison).
  * **Interview Debrief:** Exact vs. approximate tradeoffs, HyperLogLog standard error ($1.04/\sqrt{m}$), Bloom filter false positives vs. zero false negatives.

- [x] **Lab 6: Pattern — Async Jobs, Fan-Out & Real-Time Transport**
  * **Problem Solved:** Slow jobs block HTTP threads, celebrity posts break naive feeds, and naive polling wastes bandwidth.
  * **Patterns Built:** Worker Pool + Exponential Backoff + Jitter + Dead Letter Queue (DLQ) + **Job Status Polling & Webhooks** + **Hybrid Fan-Out** (Write vs. Read with celebrity threshold) + **Long Polling / SSE / WebSockets + Redis Pub/Sub** live push.
  * **Docker / Stack:** `redis:7-alpine`, `redpandadata/redpanda`, Python FastAPI + WebSocket/SSE clients.
  * **Deliverables:** `docker-compose.yml`, `src/jobs.py`, `src/fanout.py`, `src/realtime.py`, `run_demo.py`.
  * **Break It:** Simulate a 10M-follower celebrity post under pure Fan-out-on-Write (observe write amplification) vs. Hybrid Fan-Out; inject poison-pill jobs to verify DLQ isolation.
  * **Interview Debrief:** Polling vs. Long Polling vs. SSE vs. WebSockets (stateful connection RAM & sticky L7 routing), at-least-once delivery & idempotent consumers.

- [x] **Lab 7: Pattern — Special Indexes & Proximity Search**
  * **Problem Solved:** Standard B-Tree SQL queries fail on full-text search, autocomplete, and "find nearby" spatial queries.
  * **Patterns Built:** **Inverted Index** (BM25 scoring) + **Trie** (top-K prefix typeahead) + **Geohash / Quadtree / H3 grid intuition** (moving-object proximity search with frequent location updates).
  * **Docker / Stack:** Python 3 + `redis:7-alpine` (GEO / sorted sets comparison).
  * **Deliverables:** `src/inverted_index.py`, `src/trie.py`, `src/geo_index.py`, `run_demo.py`.
  * **Break It:** Trigger Geohash boundary edge cases (two nearby points in adjacent cells) and verify neighbor-cell expansion fixes it; benchmark high-frequency driver updates on Quadtree vs. Geohash/H3.
  * **Interview Debrief:** Geohash vs. Quadtree vs. H3 vs. PostGIS R-Tree tradeoffs, read-heavy vs. write-heavy spatial indexing, Trie memory vs. prefix-cache DB.

---

### Phase 2: Microservices, Durable Workflows & Production Resilience
*(MANDATORY: Production-Grade Multi-Service Code + Strict `Red → Green → Refactor` TDD)*

- [x] **Lab 8: Pattern — Microservices Boundaries, API Gateway & Service Discovery**
  * **Problem Solved:** Splitting a monolith cleanly without creating a coupled "distributed monolith" or cross-DB joins.
  * **Patterns Built:** Production `gateway` + `users` + `orders` FastAPI microservices with separate Postgres DBs (DB-per-Service), Heartbeat Service Registry (or Consul/Redis registry), JWT Auth at Gateway, API Composition, `/health/live` & `/health/ready`, structured JSON logs + `X-Trace-Id`.
  * **Docker / Stack:** `docker-compose.yml` (`nginx:alpine` or custom FastAPI gateway, `postgres:16-alpine` isolated DBs, `redis:7-alpine`, `jaegertracing/all-in-one`).
  * **Deliverables:** `services/{gateway,users,orders,registry}/`, `tests/test_contracts.py`, `tests/test_discovery.py`, `docker-compose.yml`.
  * **TDD Targets (Write First):** JWT auth rejection (401), gateway API composition aggregating user+orders, automatic deregistration when a service stops heartbeating, Trace-ID propagation across hops.
  * **Break It:** Kill one replica of `orders` mid-traffic and verify readiness probe + discovery removes it with zero failed requests.
  * **Interview Debrief:** Modular monolith vs. microservices, eliminating cross-DB foreign keys, BFF pattern.

- [x] **Lab 9: Pattern — Multi-Step Durable Workflows (Outbox, Partitioned Log & Saga)**
  * **Problem Solved:** Dual-writes (DB + Kafka) lose events on crash, and multi-service transactions fail halfway through.
  * **Patterns Built:** **Transactional Outbox + CDC Relay** + Redpanda/Kafka **Partitioned Log with Consumer Groups** + **Orchestrated Saga** (`order` → `reserve_inventory` → `charge_payment` → compensating rollbacks on failure).
  * **Docker / Stack:** `docker-compose.yml` (`postgres:16-alpine`, `redpandadata/redpanda`, `orders`, `inventory`, `payments`, `saga-orchestrator`).
  * **Deliverables:** `services/{orders,inventory,payments,orchestrator}/`, `tests/test_outbox.py`, `tests/test_saga.py`.
  * **TDD Targets (Write First):** Outbox atomicity when broker is down, duplicate event idempotency, happy-path checkout, partial-failure compensation (payment fails → inventory released + order cancelled).
  * **Break It:** Crash the orchestrator or Redpanda mid-checkout; bring it back up and verify eventual consistency without double-charging or leaked inventory.
  * **Interview Debrief:** Dual-write problem, Orchestration vs. Choreography Sagas, Temporal durable execution intuition, why 2PC fails across microservices.

- [x] **Lab 10: Pattern — Handling Failure & Resilience (Rate Limit, Circuit Breaker, Bulkhead & Tracing)**
  * **Problem Solved:** Traffic bursts and slow downstream services trigger cascading outages across all microservices.
  * **Patterns Built:** **Token Bucket / Sliding Window Rate Limiter** (Redis Lua/atomic) + **Timeouts & Deadline Propagation** + **Circuit Breaker (Closed/Open/Half-Open)** + **Bulkheads** (isolated semaphores/pools) + **Prometheus Golden Signals + Jaeger Distributed Tracing**.
  * **Docker / Stack:** `docker-compose.yml` (`redis:7-alpine`, `prom/prometheus`, `jaegertracing/all-in-one`, microservices + chaos proxy).
  * **Deliverables:** `services/`, `shared/resilience.py`, `tests/test_rate_limit.py`, `tests/test_circuit_breaker.py`, `tests/test_bulkhead.py`.
  * **TDD Targets (Write First):** Rate limit 429 headers, breaker tripping after N failures and recovering via Half-Open probe, bulkhead isolating slow endpoint so healthy endpoints keep <50ms p99.
  * **Break It:** Inject 3s downstream hang on `payments` while hitting `catalog` and `checkout`; observe cascading thread exhaustion without resilience, then fast-fail isolation with Circuit Breaker + Bulkhead.
  * **Interview Debrief:** Retry storms & exponential backoff + jitter, deadline propagation, load shedding.

- [x] **Lab 11: Pattern — Distributed Coordination & Unique IDs**
  * **Problem Solved:** Auto-increment IDs bottleneck sharded DBs, and distributed worker clusters risk split-brain.
  * **Patterns Built:** **Snowflake 64-bit ID Generator** (handling clock rollback & sequence exhaustion) + **Lease-Based Leader Election** with fencing tokens across multi-container workers.
  * **Docker / Stack:** `docker-compose.yml` (`redis:7-alpine` / etcd-style lease store + 3 worker containers).
  * **Deliverables:** `services/id_gen/`, `services/leader_worker/`, `tests/test_snowflake.py`, `tests/test_leader_election.py`.
  * **TDD Targets (Write First):** Monotonicity, uniqueness under 10k concurrent calls, clock-drift guard, single leader invariant & automatic failover on lease expiry.
  * **Break It:** Kill the leader container; measure failover time and verify fencing token prevents old leader from committing stale work.
  * **Interview Debrief:** UUIDv4 vs. UUIDv7 vs. Snowflake vs. DB Hi/Lo, split-brain & Raft quorum intuition.

---

### Phase 3: Large-Scale Data Engineering Patterns *(Abstracted Code + Chaos Verification)*

- [x] **Lab 12: Pattern — Reliable Ingestion & Lakehouse Hygiene (Log CDC, MinHash & Compaction)**
  * **Problem Solved:** Query-polling DBs misses hard deletes, duplicate records pollute training/BI, and streaming micro-batches cause the "small files problem".
  * **Patterns Built:** Postgres WAL / Changelog **Log-Based CDC** → **MinHash + LSH** near-duplicate filtering → **Data Quality Gates** (schema/null/range + quarantine DLQ) → Medallion **Bronze → Silver (deduped SCD Type 2) → Gold** Parquet in `MinIO` queried by `DuckDB` → **Small-Files Bin-Packing Compactor**.
  * **Docker / Stack:** `postgres:16-alpine`, `redpandadata/redpanda`, `pgsty/minio:latest`, Python + `duckdb` + `pyarrow`.
  * **Deliverables:** `docker-compose.yml`, `src/cdc_producer.py`, `src/minhash_dedup.py`, `src/medallion_pipeline.py`, `src/compactor.py`, `run_demo.py`.
  * **Break It:** Emit 500 tiny 5KB Parquet files + near-duplicate records + corrupt negative prices; measure DuckDB scan slowdown before vs. after bin-packing compaction to 64MB files and quality-gate quarantine.
  * **Interview Debrief:** Log-based vs. query-based CDC, Lambda vs. Kappa vs. Lakehouse (Iceberg/Delta), SCD Type 2, small-files compaction.

- [x] **Lab 13: Pattern — Stateful Stream-Stream Joins & Skew Mitigation**
  * **Problem Solved:** Joining unbounded streams (Impressions + Clicks + Conversions) causes memory OOMs, drops late events, and melts single partitions on celebrity hot keys.
  * **Patterns Built:** Interval **Stream-Stream Join** backed by disk-spilling LSM/RocksDB-style state with **State TTL** + **Watermarks** + **Dynamic Key Salting** (salted left stream + replicated right stream).
  * **Docker / Stack:** `redpandadata/redpanda`, Python stream workers + local LSM/SQLite state backend.
  * **Deliverables:** `docker-compose.yml`, `src/state_store.py`, `src/stream_join.py`, `src/salting.py`, `run_demo.py`.
  * **Break It:** (1) Send late-arriving conversions before/after watermark cutoff; (2) Send 80% of traffic to `campaign_id=flash_sale` to overload Partition 0, then enable **Dynamic Salting** to flatten partition load.
  * **Interview Debrief:** Watermark latency-vs-completeness tradeoff, RocksDB out-of-core state & TTL, salting cost (right-stream amplification).

---

### Phase 4: Tier-1 ML System Design Patterns *(Abstracted Code + Skew/Bias Experiments)*

- [x] **Lab 14: Pattern — Eliminating Training-Serving Skew & Scaling Sparse IDs**
  * **Problem Solved:** Offline metrics look great while online models silently tank due to feature parity bugs, temporal data leakage, or terabyte-scale categorical embedding tables.
  * **Patterns Built:** Unified **Feature Store** (Offline **Point-in-Time `ASOF` Joins** on DuckDB/Parquet + Online sub-10ms Redis KV Store) + deliberately broken vs. fixed feature parity + **Sparse Embedding Table** (Feature Hashing, INT8 quantization, LFU cold-ID eviction).
  * **Docker / Stack:** `redis:7-alpine`, Python + `duckdb` + `numpy` + `scikit-learn`.
  * **Deliverables:** `docker-compose.yml`, `src/feature_store.py`, `src/sparse_embeddings.py`, `run_demo.py`.
  * **Break It:** (1) Train with a naive SQL join (future leakage) vs. Point-in-Time `ASOF` join; (2) Compute offline window slightly differently from online code to watch online AUC collapse (**Training-Serving Skew**), then unify via Feature Registry.
  * **Interview Debrief:** Point-in-time correctness, MegaKV/Parameter Server embedding sharding, cold-ID eviction vs. hash collisions.

- [x] **Lab 15: Pattern — Multi-Stage Ranking, Sampling Bias Correction & Calibration**
  * **Problem Solved:** Scoring millions of items with deep models breaks <50ms SLAs, popularity negatives break probabilities, and conflicting goals (clicks vs. watch-time vs. hides) clash.
  * **Patterns Built:** **Two-Tower + FAISS ANN Retrieval** → **Multi-Objective MMoE-style Scoring** ($w_1 P(\text{Click}) + w_2 P(\text{Watch}) - w_3 P(\text{Hide})$) → **Diversity & Position-Bias Reranker** + **In-Batch & Hard Negatives with logQ bias correction** + **Platt/Isotonic Calibration (ECE)**.
  * **Docker / Stack:** Python + `numpy` + `scikit-learn` + `faiss-cpu`.
  * **Deliverables:** `src/retrieval.py`, `src/ranker_mmoe.py`, `src/calibration.py`, `run_demo.py`.
  * **Break It:** Train with popularity-biased negatives without logQ correction and inspect Expected Calibration Error (ECE) destroying `eCPM = pCTR * Bid`; apply logQ correction + Platt calibration to restore accurate probabilities.
  * **Interview Debrief:** Meta Ads calibration, YouTube/TikTok multi-objective Pareto tuning, hard vs. random negative blending, position bias.

- [x] **Lab 16: Pattern — Online Adaptation, Delayed Feedback & Safe ML Rollouts**
  * **Problem Solved:** Daily batch retraining misses viral trends, fraud/conversion labels arrive hours/days late, and bad models risk live revenue.
  * **Patterns Built:** Hybrid Batch + **Online FTRL-style Streaming Updater** + **Delayed Attribution Join** (importance-weighted unobserved positives) + **Shadow / Canary / A/B / Thompson-Sampling MAB Router** + **PSI / KS-test Drift & Slice ECE Monitoring**.
  * **Docker / Stack:** `redpandadata/redpanda`, `redis:7-alpine`, Python + `numpy` + `scikit-learn`.
  * **Deliverables:** `docker-compose.yml`, `src/online_learner.py`, `src/model_router.py`, `src/drift_monitor.py`, `run_demo.py`.
  * **Break It:** Shift live feature distribution (concept + covariate drift) and delay ground-truth fraud labels by T ticks; watch PSI alert fire before delayed labels arrive, and compare static A/B regret vs. Thompson-Sampling MAB.
  * **Interview Debrief:** Avoiding echo chambers (exploration traffic), delayed chargeback evaluation, shadow vs. canary vs. MAB tradeoffs.

---

### Phase 5: Frontier AI & GPU Infrastructure Patterns *(Abstracted Simulators + Groq/OSS)*

- [x] **Lab 17: Pattern — Scaling LLM Inference (Disaggregated PD, PagedAttention & Multi-LoRA)**
  * **Problem Solved:** Co-locating compute-bound Prefill and memory-bound Decode causes Head-of-Line blocking, contiguous KV allocation wastes VRAM, and per-tenant fine-tunes bloat memory.
  * **Patterns Built:** Discrete-event GPU cluster simulator contrasting **Co-located vs. Disaggregated Prefill & Decode (PD)** pools (TTFT vs. TPOT), **PagedAttention KV-cache block tables**, **Prefix Caching**, and **Dynamic Multi-Tenant LoRA** batching.
  * **Docker / Stack:** Python `asyncio` / `simpy`-style simulator (zero GPU required, accurate FLOP/bandwidth cost model).
  * **Deliverables:** `src/kv_paged_attention.py`, `src/pd_disaggregated.py`, `src/lora_batcher.py`, `run_demo.py`.
  * **Break It:** Mix long-prompt (8k token) requests with short decode requests on a co-located worker to watch TPOT spike (**HoL blocking**); split into Prefill & Decode pools and enable PagedAttention + Prefix Caching to measure throughput gain.
  * **Interview Debrief:** Compute-bound Prefill vs. memory-bandwidth-bound Decode, KV-cache RDMA transfer, Speculative Decoding, FP8 quantization.

- [x] **Lab 18: Pattern — Fault-Tolerant Distributed Training (FSDP & Async Checkpointing)**
  * **Problem Solved:** Frontier models exceed single-GPU VRAM, and node crashes on 4,000+ GPU clusters stall training if checkpointing blocks.
  * **Patterns Built:** **FSDP / ZeRO-3** parameter/gradient/optimizer sharding + communication-compute overlap simulator + **Non-Blocking Sharded Checkpointing & Elastic Rank Recovery** (`MinIO` / local sharded storage).
  * **Docker / Stack:** Python multi-process / async cluster simulator + `pgsty/minio:latest` (sharded checkpoint store).
  * **Deliverables:** `docker-compose.yml`, `src/fsdp_sim.py`, `src/async_checkpoint.py`, `run_demo.py`.
  * **Break It:** Crash Rank 3 mid-epoch while simulating Rank-0 gather OOM vs. per-rank async sharded checkpointing + elastic topology remap (MTTR comparison).
  * **Interview Debrief:** DP vs. TP (NVLink) vs. PP vs. FSDP/ZeRO-3, NCCL all-gather/reduce-scatter overlap, silent data corruption & goodput.

- [x] **Lab 19: Pattern — Enterprise ACL-RAG, Cascaded Safety & Agentic Runtimes**
  * **Problem Solved:** Post-filtered RAG leaks/starves recall on permissions, raw LLM judges are too slow/expensive for every message, and long-running agents lose state or loop infinitely.
  * **Patterns Built:** **Pre-Filtered ACL Hybrid RAG** (`pgvector` + BM25 + RRF + Reranker), **Cascaded Safety Funnel** (Hash → Fast Classifier → Groq/Local LLM Judge → Active Learning Queue), **Semantic Cache + Token Rate Limiting (TPM)**, **SQLite/Postgres-Checkpointed Agent Runtime**, and **Preference Flywheel + Eval Harness**.
  * **Docker / Stack:** `pgvector/pgvector:pg16`, `redis:7-alpine`, Python + `shared/llm_client.py` (Groq API via `GROQ_API_KEY` + offline fallback).
  * **Deliverables:** `docker-compose.yml`, `src/acl_rag.py`, `src/safety_cascade.py`, `src/ai_gateway.py`, `src/agent_runtime.py`, `src/evals.py`, `run_demo.py`.
  * **Break It:** Query as a restricted user where top-10 vector results belong to Admin (demonstrate **post-filter recall starvation** vs. pre-filtered bitset/SQL index); flood paraphrased prompts to measure Semantic Cache TTFT/cost drop; inject an infinite-loop tool call to trigger step-budget checkpointing.
  * **Interview Debrief:** Pre-filter vs. post-filter HNSW recall tradeoffs, token economics (RPM/TPM), prompt injection defense, RLHF/DPO feedback loops.

---

### Phase 6: End-to-End Interview Capstones
*(MANDATORY: Full 5/6-Step Interview HLD + Production-Grade Multi-Service Docker Code + Strict `Red → Green → Refactor` TDD + Chaos Tests)*

- [ ] **Capstone 1 (Core Scaling): URL Shortener + Real-Time Analytics**
  * *Combines Labs 0, 1, 2, 5, 10, 11.* Snowflake/Base62 IDs, Nginx L7 LB, Postgres + Redis L1/L2 + Singleflight, Token Bucket Rate Limiter, Redpanda async click stream + HyperLogLog/Count-Min Sketch + DuckDB analytics.
- [ ] **Capstone 2 (Blobs + Async + CDN): Mini YouTube / Photo Sharing Platform**
  * *Combines Labs 0, 1, 4, 6, 7, 10.* Presigned MinIO multipart uploads, Postgres metadata, Redpanda transcoding worker DAG, adaptive chunk simulation, search index, WebSocket/SSE upload status notifications.
- [ ] **Capstone 3 (Contention + Microservices + Fraud ML): Payment Ledger & Real-Time Fraud Platform**
  * *Combines Labs 0, 3, 8, 9, 10, 13, 14, 16.* API Gateway, Double-entry Postgres ledger with CAS + Idempotency Keys, Transactional Outbox + compensating Saga, Online Feature Store (Redis velocity features), Shadow/Canary Fraud scorer + Delayed Chargeback join.
- [ ] **Capstone 4 (Tier-1 RecSys / Ads): TikTok/Meta Multi-Objective Feed & Ad Auction**
  * *Combines Labs 0, 6, 12, 13, 14, 15, 16.* Skew-salted event streams, Feature Store with Point-in-Time joins, Hybrid Celebrity Fan-Out, Two-Tower FAISS Retrieval → MMoE Scoring → logQ/Platt Calibrated `eCPM` Auction, Thompson-Sampling MAB + Drift alerts.
- [ ] **Capstone 5 (Frontier AI Platform): Multi-Tenant Enterprise AI Assistant & Inference Cluster**
  * *Combines Labs 0, 1, 8, 10, 17, 18, 19.* AI Gateway (TPM rate limit + Semantic Cache + Cascade fallback), Pre-filtered ACL Hybrid RAG (`pgvector` + BM25 + RRF), Cascaded Safety Funnel, Checkpointed Tool-Calling Agent (Groq API + offline fallback), Disaggregated PD/LoRA simulator, Prometheus + Jaeger + Eval suite.
