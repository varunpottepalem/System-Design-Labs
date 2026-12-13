# Practical System Design

Hands-on System Design mastery across **Backend/Microservices HLD**, **Data Engineering**, **Tier-1 ML/RecSys**, and **Frontier AI Infrastructure** using **100% Free & Open-Source tools + Docker** (plus optional Groq API via `GROQ_API_KEY`).

* **Hands-On Manual:** [GUIDE.md](./GUIDE.md) *(Step-by-step guide to running labs, inspecting Postgres/Redis/Redpanda, Jaeger traces, Prometheus metrics & chaos tests)*
* **Master Blueprint & Progress:** [ROADMAP.md](./ROADMAP.md)
* Git Policy: Single `main` branch with clean commits at each phase milestone; every lab's full HLD brief, tradeoffs, chaos observations, and interview debrief live in its own `README.md`.

## Quick Setup
```bash
python3 -m venv .venv
source .venv/bin/activate
cp .env.example .env
make help
```

### Run Any Lab or Capstone in One Command ([Makefile](./Makefile))
* **Run & auto-clean a single lab:** `make lab-00` through `make lab-19`, or `make capstone-01` through `make capstone-05`
* **Leave a stack running to inspect:** `make up-capstone-01` (stop with `make down-capstone-01` or `make down-all`)
* **Run Capstone `SIGKILL` chaos tests:** `make chaos-capstone-01` through `make chaos-capstone-05`
* **Run the entire curriculum sequentially:** `make verify-all`

## Labs Index (Read Each `README.md` for Full HLD + Tradeoffs + Debrief)
* **Phase 0 — Foundation:** [Lab 0 — Capacity, Bandwidth & GPU/VRAM Sizing Toolkit](./labs/lab-00-capacity-toolkit/README.md)
* **Phase 1 — Core Scaling Patterns:**
  * [Lab 1 — Pattern: Scaling Reads](./labs/lab-01-scaling-reads/README.md) *(Nginx Edge + L7 LB, Postgres Primary/Replica + Lag, Composite Indexing, L1/L2 + Singleflight)*
  * [Lab 2 — Pattern: Scaling Writes & Hot Keys](./labs/lab-02-scaling-writes-hotkeys/README.md) *(Consistent Hashing, Scatter-Gather, WAL/LSM Compaction, Salted Hot Keys, Redpanda Smoothing, Quorum)*
  * [Lab 3 — Pattern: Dealing with Contention](./labs/lab-03-dealing-with-contention/README.md) *(Isolation Levels, Optimistic CAS, Pessimistic FOR UPDATE, TTL Holds, Idempotency, Fencing Tokens)*
  * [Lab 4 — Pattern: Handling Large Blobs & Media Pipelines](./labs/lab-04-handling-large-blobs/README.md) *(Presigned Multipart Resumable Uploads to MinIO + Redpanda Async ABR Transcoding)*
  * [Lab 5 — Pattern: Counting at Scale & Probabilistic Structures](./labs/lab-05-counting-at-scale/README.md) *(Sharded + Windowed Counters, HyperLogLog, Count-Min Sketch, Bloom Filter)*
  * [Lab 6 — Pattern: Async Jobs, Fan-Out & Real-Time Transport](./labs/lab-06-async-fanout-realtime/README.md) *(Redpanda Backoff/DLQ, Webhooks, Hybrid Celebrity Fan-Out, Long Poll/SSE/WebSockets)*
* **Phase 2 — Microservices, Durable Workflows & Resilience (Production Code + Strict TDD):**
  * [Lab 8 — Pattern: Microservices Boundaries, API Gateway & Service Discovery](./labs/lab-08-microservices-gateway/README.md) *(DB-per-Service, Redis Heartbeat Registry, JWT Gateway, Parallel API Composition, SIGKILL Failover)*
  * [Lab 9 — Pattern: Multi-Step Durable Workflows (Outbox, Partitioned Log & Saga)](./labs/lab-09-durable-workflows-saga/README.md) *(Atomic Outbox + Redpanda Relay, Idempotent Inventory/Payments, Orchestrated Saga + Broker Outage Recovery)*
  * [Lab 10 — Pattern: Handling Failure & Resilience (Rate Limit, Circuit Breaker, Bulkhead & Tracing)](./labs/lab-10-resilience-tracing/README.md) *(Redis Lua Token Bucket, Circuit Breaker, Bulkheads, Deadlines & Prometheus)*
  * [Lab 11 — Pattern: Distributed Coordination & Unique IDs](./labs/lab-11-coordination-snowflake/README.md) *(64-bit Snowflake IDs, Clock Rollback Guard, Redis Lease Election & Postgres Fencing)*
* **Phase 3 — Large-Scale Data Engineering Patterns:**
  * [Lab 12 — Pattern: Reliable Ingestion & Lakehouse Hygiene](./labs/lab-12-lakehouse-cdc-compaction/README.md) *(Log CDC, MinHash LSH Dedup, Quality Gates, Medallion SCD2, Compaction)*
  * [Lab 13 — Pattern: Stateful Stream-Stream Joins & Skew Mitigation](./labs/lab-13-stream-joins-skew/README.md) *(Watermarks, Disk State TTL, Redpanda 4-Partition Skew & Dynamic Salting)*
* **Phase 4 — Tier-1 ML System Design Patterns (Meta / Google / TikTok Scale):**
  * [Lab 14 — Pattern: Eliminating Training-Serving Skew & Scaling Sparse IDs](./labs/lab-14-feature-store-sparse-ids/README.md) *(DuckDB ASOF Joins, Parity Registry + Redis, INT8 + LFU Sparse Embeddings)*
  * [Lab 15 — Pattern: Multi-Stage Ranking, Sampling Bias Correction & Calibration](./labs/lab-15-ranking-calibration/README.md) *(FAISS Two-Tower, MMoE Utility, Diversity/Position Bias, logQ + Platt ECE)*
  * [Lab 16 — Pattern: Online Adaptation, Delayed Feedback & Safe ML Rollouts](./labs/lab-16-online-ml-rollouts/README.md) *(Redpanda Delayed-Join Online SGD, Shadow/MAB Regret, PSI/KS Drift & Slice ECE)*
* **Phase 5 — Frontier AI & GPU Infrastructure Patterns:**
  * [Lab 17 — Pattern: Scaling LLM Inference (Disaggregated PD, PagedAttention & Multi-LoRA)](./labs/lab-17-llm-inference-serving/README.md) *(PagedAttention + Prefix Cache, Disaggregated PD vs HoL Blocking, Multi-LoRA SGMV Batching)*
  * [Lab 18 — Pattern: Fault-Tolerant Distributed Training (FSDP & Async Checkpointing)](./labs/lab-18-distributed-training-fsdp/README.md) *(DDP vs FSDP/ZeRO-3 Overlap, Async MinIO Sharded Checkpoints & 8->7 Elastic Recovery)*
  * [Lab 19 — Pattern: Enterprise ACL-RAG, Cascaded Safety & Agentic Runtimes](./labs/lab-19-acl-rag-safety-agents/README.md) *(Pre-Filtered pgvector+BM25 RRF, 3-Tier Safety Cascade, ACL Semantic Cache + TPM, Checkpointed Agent)*
* **Phase 6 — End-to-End Interview Capstones *(Strict TDD + Multi-Service Docker + Chaos Tests)*:**
  * [Capstone 1 — URL Shortener + Real-Time Analytics](./capstones/capstone-01-url-shortener/README.md) *(Nginx + Shortener + 2x Singleflight Redirect + Redpanda HLL/CMS/DuckDB, strict TDD 8/8 + SIGKILL Chaos Verified)*
  * [Capstone 2 — Mini YouTube / Photo Sharing Platform](./capstones/capstone-02-media-platform/README.md) *(Presigned MinIO + Redpanda ABR Worker + SSE + FTS + Cached Manifest, strict TDD 2/2 + SIGKILL Chaos Verified)*
  * [Capstone 3 — Payment Ledger & Real-Time Fraud Platform](./capstones/capstone-03-payment-fraud/README.md) *(CAS Double-Entry + Outbox + Saga + Redis Velocity + Shadow/Online Fraud ML, strict TDD 4/4 + SIGKILL Chaos Verified)*
  * [Capstone 4 — TikTok/Meta Multi-Objective Feed & Ad Auction](./capstones/capstone-04-recsys-ads/README.md) *(FAISS Two-Tower + Hybrid Fan-In + MMoE + logQ/Platt eCPM + Salted Redpanda + PSI Drift, strict TDD 6/6 + Redis Chaos Verified)*
  * [Capstone 5 — Multi-Tenant Enterprise AI Assistant & Inference Cluster](./capstones/capstone-05-enterprise-ai/README.md) *(AI Gateway TPM/Safety/ACL-Cache + Pre-Filtered pgvector RAG + Checkpointed Agent + PD Sim + Prometheus, strict TDD 5/5 + Redis Chaos Verified)*
