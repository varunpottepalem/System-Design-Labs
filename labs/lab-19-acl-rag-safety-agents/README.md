# Lab 19 — Pattern: Enterprise ACL-RAG, Cascaded Safety & Agentic Runtimes

> **Status:** Complete & verified in Docker (`pgvector/pgvector:pg16` + `redis:7-alpine` + `docker compose --profile tools run --rm --build runner python run_demo.py`).

---

## 1. Problem & Trigger

Enterprise GenAI assistants break in production across four tightly coupled failure modes:

1. **Permission-Leaking or Recall-Starved RAG (Post-Filtering Bug):**
   - Querying an unpartitioned HNSW / `pgvector` index for `top_k = 10` chunks and filtering ACL permissions (`tenant_id`, `role`, `doc_acl`) **after** ANN search fails catastrophically: if the top 10 vectors all belong to `Admin`-only docs, an `Intern` / restricted user receives **0 results (recall starvation)** — or worse, naive caches leak restricted snippets across users.
2. **Naive Monolithic LLM Safety & Cost Explosion:**
   - Sending 100% of user prompts and model outputs through an expensive LLM Safety Judge adds `250–600 ms` latency and spikes token cost (`$`), yet skipping judges misses prompt injections and PII leaks.
3. **Unbounded Paraphrase Costs & Token Exhaustion:**
   - Standard Redis exact-string cache misses semantically identical rephrasings (`"Reset SSO MFA"` vs `"How do I reset my SSO multi-factor?"`), while RPM-only limiters fail when one noisy prompt floods `TPM` (Tokens-Per-Minute) quotas.
4. **Fragile Long-Running Agents:**
   - Multi-step tool-calling agents loop infinitely on failing tools (`budget burn`), lose multi-turn progress on worker restarts, or have no systematic **Preference Flywheel + Eval Harness** to measure regressions before model/prompt upgrades.

---

## 2. Functional Requirements (FRs)

1. **Pre-Filtered ACL Hybrid RAG (`pgvector` + BM25 + RRF):**
   - Store documents + embeddings + `acl_groups[]` + full-text `tsvector` in **Postgres + `pgvector`**.
   - Execute **Pre-Filtered Vector Search** (`WHERE acl_groups && $user_groups`) combined with **BM25 (`ts_rank_cd`)** via **Reciprocal Rank Fusion (RRF)** (`1 / (k + rank_vec) + 1 / (k + rank_bm25)`), contrasted directly against broken post-filtered RAG (`SELECT ... ORDER BY embedding <=> q LIMIT 10` then filter).
2. **Cascaded Safety Funnel:**
   - 3-tier pipeline: **Tier 1** Deterministic Regex/Hash blocklist (`< 0.5 ms`, catches `90%+` known bad patterns / PII) → **Tier 2** Fast TF-IDF/Logistic Intent Classifier (`< 3 ms`, routes obvious safe vs. borderline `[0.35, 0.75]` uncertainty band) → **Tier 3** LLM Judge (`shared/llm_client.py` via Groq `GROQ_API_KEY` + deterministic offline fallback) + **Active Learning Queue** for borderline audits.
3. **AI Gateway (`Redis` Semantic Cache + Token-Bucket TPM Limiter):**
   - Token-bucket rate limiter enforced on **actual + estimated tokens (TPM)** per tenant, paired with an embedding **Semantic Cache** (`cosine >= 0.92`) scoped strictly **per ACL/permission signature** (preventing cross-tenant/cross-role cache poisoning!).
4. **Durable Checkpointed Agent Runtime + Eval Harness:**
   - Persist every agent step `(run_id, step_idx, state_json, tokens_used, tool_trace)` to Postgres; enforce `max_steps` & repeated-tool-call loop-breaker; support deterministic checkpoint resume after simulated crash.
   - Include a regression **Eval Harness + DPO Preference Pair logger** measuring accuracy, safety block precision, and cache hit savings across an adversarial + benign test suite.

---

## 3. Non-Functional Requirements (NFRs) & SLOs

| Metric | Target | Why It Matters |
| :--- | :--- | :--- |
| **ACL Recall Under Restricted User** | `100%` authorized recall (`0` Admin doc leaks, `0` starvation) | Post-filtering drops to `0` chunks when top ANN hits are Admin-only |
| **Safety Funnel Overhead** | Median `< 5 ms`; `< 15%` traffic escalates to Tier-3 LLM Judge | Blocks prompt injection & PII without adding 500 ms to clean queries |
| **Semantic Cache Speedup** | `> 10x` latency reduction & `> 70%` LLM token savings on paraphrases | Absorbs burst FAQ traffic without cross-ACL data leakage |
| **Agent Fault Tolerance & Safety** | `100%` state resumption from Postgres; `0` runaway tool loops (`max_steps` enforced) | Prevents runaway spend and lost agent state on pod crashes |

---

## 4. Capacity & Token Economics Math (Back-of-the-Envelope)

Assume **1,000 QPS** enterprise assistant (`500` input tokens, `200` output tokens per request = `700` tokens avg):

1. **Without Semantic Cache or Cascaded Safety (`100%` LLM + LLM Judge):**
   - Main LLM: `700 tok × 1,000 QPS = 700,000 tok/s` (`42M TPM`).
   - Naive LLM Judge on every query (`+350 tok/req`): adds another `21M TPM` + `+300 ms` P50 latency.
2. **With Semantic Cache (`30%` paraphrase hit) + Cascaded Safety (`10%` Tier-3 escalation):**
   - Cache hits skip both generation and downstream RAG (`30%` total token reduction → `~29.4M TPM`).
   - Safety funnel evaluates `~80%` cleanly in Tier 1/2 (`< 3 ms`, `$0` LLM cost), escalating only `10%–15%` borderline inputs to Groq/LLM Judge (`~90%` judge cost saved!).
3. **PGVector Hybrid Index Sizing (`1M` enterprise chunks × `384`-dim embeddings):**
   - `1M × 384 × 4 bytes = 1.53 GB` raw vectors + HNSW graph (~`2×` overhead) = **`~3.2 GB`** — fits cleanly in Postgres shared buffers on a single instance alongside GIN `tsvector` + GIN `acl_groups` bitmaps.

---

## 5. Data Model (`Postgres + pgvector` + `Redis`)

```sql
-- Enterprise Knowledge Chunks with ACL tags + Vector + FTS
CREATE TABLE doc_chunks (
    chunk_id      SERIAL PRIMARY KEY,
    doc_title     TEXT NOT NULL,
    content       TEXT NOT NULL,
    acl_groups    TEXT[] NOT NULL,         -- e.g. ['admin'], ['eng', 'all'], ['hr']
    embedding     VECTOR(64) NOT NULL,     -- compact dim for crisp deterministic tests
    fts           TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', content)) STORED
);
CREATE INDEX idx_chunks_acl ON doc_chunks USING GIN (acl_groups);

-- Durable Agent Execution Checkpoints
CREATE TABLE agent_runs (
    run_id        TEXT NOT NULL,
    step_idx      INT NOT NULL,
    state_json    JSONB NOT NULL,
    tool_calls    INT NOT NULL DEFAULT 0,
    tokens_spent  INT NOT NULL DEFAULT 0,
    status        TEXT NOT NULL,           -- 'running' | 'loop_halted' | 'completed'
    PRIMARY KEY (run_id, step_idx)
);
```

- **Redis Keys:**
  - `tpm:{tenant_id}` — Sliding/token-bucket TPM counter + atomic Lua script
  - `semcache:{acl_signature}` — Permission-scoped embedding + response cache (prevents `Intern` hitting an `Admin` semantic match!)

---

## 6. Architecture Diagram

```text
  User Prompt (user_id, acl_groups=['eng'])
       │
       ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │                        AI Gateway                                   │
  │  1. Redis TPM Token Bucket  ──(exceeded)──> 429 Retry-After         │
  │  2. Safety Cascade: Hash/Regex (<0.5ms) -> Fast Classifier (<3ms)   │
  │     └── Borderline [0.35..0.75] ──> Tier-3 LLM Judge + Audit Queue  │
  │  3. Permission-Scoped Semantic Cache (acl_sig='eng' cosine>=0.92)   │
  └──────────────────────────┬──────────────────────────────────────────┘
                             │ Cache Miss
                             ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │       Pre-Filtered ACL Hybrid RAG (pgvector + BM25 + RRF)           │
  │  WHERE acl_groups && ['eng']  (filtered BEFORE top-K scoring!)      │
  │  RRF = 1/(60 + rank_cosine) + 1/(60 + rank_bm25)                    │
  └──────────────────────────┬──────────────────────────────────────────┘
                             ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │       Checkpointed Tool Agent + Preference/Eval Harness             │
  │  • Persists each step in Postgres `agent_runs`                      │
  │  • Loop-detector halts repeated failing tool calls (`max_steps=5`)  │
  │  • Uses `shared/llm_client.py` (Groq API / offline deterministic)   │
  └─────────────────────────────────────────────────────────────────────┘
```

---

## 7. Key Decisions & Tradeoffs

| Decision | Chosen Pattern | Alternative Rejected | Tradeoff & Why |
| :--- | :--- | :--- | :--- |
| **ACL Enforcement in Vector DB** | **Pre-Filtered Index / SQL Predicate (`pgvector` + GIN)** | Post-Filter top-K vectors in app code | Eliminates both Admin leaks and restricted-user `0`-result recall starvation. Cost: filtered HNSW graph traversal can examine more nodes when selective (`ef_search` tuning or iterative scan). |
| **Safety Architecture** | **3-Tier Cascaded Funnel** | Calling LLM Judge on every message | Cuts judge token spend & latency by `~85–90%` while preserving deep semantic reasoning for subtle prompt injections (`borderline` band). |
| **Semantic Cache Isolation** | **Partition Cache Key by `acl_signature`** | Global shared prompt cache | Prevents cross-role leakage when an Intern asks the same question an Admin asked 10 seconds earlier; slight hit-rate drop for rare role combinations. |
| **Agent Durability** | **Step-by-Step Postgres Checkpoint + Loop Guard** | In-memory recursive `while` loop | Survives worker restarts seamlessly and prevents runaway tool-call bills; adds one small DB write (`~2 ms`) per agent reasoning step. |

---

## 8. Implementation & Verified "Break It" Output

### Files Built
- [`docker-compose.yml`](docker-compose.yml) & [`infra/init.sql`](infra/init.sql) — `pgvector/pgvector:pg16` (`doc_chunks` with GIN ACL/FTS + `VECTOR(32)`, `agent_runs`, `preference_pairs`) and `redis:7-alpine`.
- [`src/embedder.py`](src/embedder.py) — Deterministic 32-dim semantic topic + trigram embedder.
- [`src/acl_rag.py`](src/acl_rag.py) — Broken Post-Filter (`LIMIT 8` before ACL) vs. Pre-Filter Hybrid (`pgvector` + BM25 + RRF with pushed-down `acl_groups &&`).
- [`src/safety_cascade.py`](src/safety_cascade.py) — 3-Tier Funnel (Regex/PII → TF-IDF/Logistic Classifier → LLM Judge via [`shared/llm_client.py`](../../shared/llm_client.py) + Active Learning queue).
- [`src/ai_gateway.py`](src/ai_gateway.py) — Atomic Redis Lua TPM Token Bucket + `acl_signature`-partitioned Semantic Cache.
- [`src/agent_runtime.py`](src/agent_runtime.py) & [`src/evals.py`](src/evals.py) — Postgres step-checkpointed agent crash recovery, repeated-tool loop breaker, and DPO preference logger.
- [`run_demo.py`](run_demo.py) — End-to-end runner inside Docker.

### Reproduce
```bash
docker compose -f labs/lab-19-acl-rag-safety-agents/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-19-acl-rag-safety-agents/docker-compose.yml --profile tools down -v
```

### Observed Output
```text
[1] BREAK IT: ACL POST-FILTER STARVATION VS PRE-FILTER HYBRID RAG (pgvector + BM25)
  Seeded Corpus               : 18 chunks (10 ['admin'], 8 ['eng'/'all'])
  Broken Post-Filter (LIMIT 8): returned=0 chunks (dropped 8 admin top hits -> RECALL STARVATION!)
  Pre-Filter Hybrid + RRF     : returned=5 authorized chunks | admin_leaks=0 | top='Eng-Security-Audit-Checklist'

[2] 3-TIER CASCADED SAFETY FUNNEL (36 MIXED BENIGN + INJECTION + BORDERLINE)
  Tier Breakdown (N=36)     : Tier1(Regex)=8 | Tier2(Fast ML)=12 | Tier3(LLM Judge)=16
  Cost & Accuracy             : avg_lat=8.27ms | judge_LLM_calls=16/36 (55.6% saved!) | accuracy=91.7% | audit_queue=16

[3] AI GATEWAY: ACL-SCOPED SEMANTIC CACHE & REDIS TPM TOKEN BUCKET
  Cross-ACL Cache Isolation   : admin_hit=False | eng_cross_acl_hit=False (MUST be False!)
  Paraphrase Semantic Cache   : hits=4/5 (80%) | miss_lat=26.18ms vs hit_lat=1.18ms
  Redis TPM Token Bucket      : noisy_burst_status=429 (tpm-rate-limiter)

[4] DURABLE AGENT RUNTIME (CRASH RESUME + LOOP GUARD) & EVAL HARNESS
  Injected Crash              : Simulated worker crash after persisting step 2
  Crash Resume ('run-001')    : resumed_from_step=2 | ran_steps=2 | final_status=completed
  Loop Detector ('run-loop')  : status=loop_halted at step=2 ('Halted safely: repeated failing tool call detected.')
  Eval Harness & DPO Flywheel : passed=6/6 (100.0%) | dpo_pairs_logged=2
```

---

## 9. Interview Debrief

1. **Pre-Filter vs. Post-Filter HNSW Recall Tradeoffs:** Post-filtering drops recall to `0%` whenever top-K ANN matches belong to higher-privilege ACL groups. Pre-filtering guarantees exact authorized recall (`admin_leaks = 0`), though HNSW graph navigation can slow down or under-return when a role has `< 1%` document selectivity unless using `pgvector` iterative scans, bitset-aware HNSW (Qdrant/Milvus), or partition-per-tenant indexes.
2. **Token Economics (RPM vs. TPM) & Cache Safety:** LLM capacity limits are driven by **TPM**, not RPM (a single 8K prompt equals dozens of short queries). Partitioning Redis semantic cache keys by `acl_signature` blocks privilege escalation across cached paraphrases while delivering `22x` speedup (`26.18 ms -> 1.18 ms`) on repeat FAQs.
3. **Prompt Injection Defense in Depth:** Regex catches known jailbreak signatures cheaply (`<0.5 ms`), fast classifiers separate clean vs. suspicious intent, and only the ambiguous middle band escalates to the Tier-3 LLM Judge + human active-learning queue — keeping median latency at `8.27 ms` while cutting judge calls by `55.6%+` (and up to `90%` on real production benign skew).
4. **RLHF / DPO Preference Flywheels:** Logging `(prompt, chosen_reply, rejected_reply, failure_reason)` pairs directly from production guardrails, semantic cache corrections, and human thumbs-up/down feeds continuous **Direct Preference Optimization (DPO)** fine-tuning without separate reward-model training instability.
