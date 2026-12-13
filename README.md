# Practical System Design

Hands-on System Design mastery across **Backend/Microservices HLD**, **Data Engineering**, **Tier-1 ML/RecSys**, and **Frontier AI Infrastructure** using **100% Free & Open-Source tools + Docker** (plus optional Groq API via `GROQ_API_KEY`).

* Master Blueprint & Progress: [ROADMAP.md](./ROADMAP.md)
* Git Policy: Single `main` branch with clean commits at each phase milestone; every lab's full HLD brief, tradeoffs, chaos observations, and interview debrief live in its own `README.md`.

## Quick Setup
```bash
python3 -m venv .venv
source .venv/bin/activate
cp .env.example .env
```

## Labs Index (Read Each `README.md` for Full HLD + Tradeoffs + Debrief)
* **Phase 0 — Foundation:** [Lab 0 — Capacity, Bandwidth & GPU/VRAM Sizing Toolkit](./labs/lab-00-capacity-toolkit/README.md)
* **Phase 1 — Core Scaling Patterns:**
  * [Lab 1 — Pattern: Scaling Reads](./labs/lab-01-scaling-reads/README.md) *(Nginx Edge + L7 LB, Postgres Primary/Replica + Lag, Composite Indexing, L1/L2 + Singleflight)*
  * [Lab 2 — Pattern: Scaling Writes & Hot Keys](./labs/lab-02-scaling-writes-hotkeys/README.md) *(Consistent Hashing, Scatter-Gather, WAL/LSM Compaction, Salted Hot Keys, Redpanda Smoothing, Quorum)*
  * [Lab 3 — Pattern: Dealing with Contention](./labs/lab-03-dealing-with-contention/README.md) *(Isolation Levels, Optimistic CAS, Pessimistic FOR UPDATE, TTL Holds, Idempotency, Fencing Tokens)*
  * [Lab 4 — Pattern: Handling Large Blobs & Media Pipelines](./labs/lab-04-handling-large-blobs/README.md) *(Presigned Multipart Resumable Uploads to MinIO + Redpanda Async ABR Transcoding)*
  * [Lab 5 — Pattern: Counting at Scale & Probabilistic Structures](./labs/lab-05-counting-at-scale/README.md) *(Sharded + Windowed Counters, HyperLogLog, Count-Min Sketch, Bloom Filter)*
  * [Lab 6 — Pattern: Async Jobs, Fan-Out & Real-Time Transport](./labs/lab-06-async-fanout-realtime/README.md) *(Redpanda Backoff/DLQ, Webhooks, Hybrid Celebrity Fan-Out, Long Poll/SSE/WebSockets)*
  * [Lab 7 — Pattern: Special Indexes & Proximity Search](./labs/lab-07-special-indexes-geo/README.md) *(Inverted Index/BM25, Cached Top-K Trie, Geohash 8-Neighbor Fix, Quadtree & Redis GEO)*
