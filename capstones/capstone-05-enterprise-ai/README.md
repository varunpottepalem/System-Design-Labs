# Capstone 5 (Frontier AI Platform) — Multi-Tenant Enterprise AI Assistant & Inference Cluster

> **Status:** Complete & verified with **strict `Red -> Green -> Refactor` TDD**, 6-service Docker stack (`pgvector`, `redis`, `ai-gateway`, `rag-agent-svc`, `nginx`, `prometheus`), and Redis-outage `SIGKILL` chaos tests.
> **Combines Patterns:** Lab 0 (GPU/Token Math) · Lab 1 (Cache/Read Scaling) · Lab 8 (API Gateway) · Lab 10 (Circuit Breakers / Observability) · Lab 17 (Disaggregated PD + PagedAttention + Multi-LoRA Simulator) · Lab 18 (Fault-Tolerant Checkpointing concepts) · Lab 19 (Pre-Filtered ACL Hybrid RAG + Safety Cascade + AI Gateway + Checkpointed Tool Agent + Eval Suite)

---

## Step 1 — Latency / VRAM / Token SLA & Scale Math

- **SLOs:** AI Gateway + Safety Funnel `< 15 ms` median overhead; **TTFT P95 `<= 350 ms`**, **TPOT P95 `<= 35 ms/tok`**, Semantic Cache hit latency `< 10 ms`.
- **Cluster Scale:** `1,000` QPS across enterprise tenants (`48` tenant LoRA fine-tunes, `~30%` paraphrase cache hit rate, `85%+` benign queries filtered before Tier-3 LLM Judge).
- **Hardware Sizing (70B FP16 Inference):** `8× H100-80GB` node (`480 GB` KV HBM pool with `PagedAttention` + `Prefix Caching`, plus `16` hot `150 MB` LoRA slots instead of `48 × 140 GB` separate replicas).

---

## Step 2 — Architecture & Agentic Capabilities

- **Ingress AI Gateway:**
  1. Per-tenant **Redis TPM Token Bucket** (`429` burst guard).
  2. **3-Tier Cascaded Safety Funnel:** Regex/PII → Fast TF-IDF Logistic Classifier → LLM Judge (`shared/llm_client.py` Groq API + deterministic fallback) on borderline prompts only.
  3. **Permission-Scoped (`acl_signature`) Redis Semantic Cache** (zero cross-role leak).
- **Pre-Filtered ACL Hybrid RAG (`pgvector` + BM25 + RRF):** Enforces `acl_groups && user_groups` BEFORE ANN scoring (zero Admin leaks, zero restricted recall starvation).
- **Checkpointed Tool Agent + Eval Suite:** Step-by-step Postgres persistence (`agent_runs`), repeated-tool loop breaker, and automated DPO preference logging.
- **Disaggregated PD + Multi-LoRA Scheduler:** Models GPU cluster routing separating 8K RAG prefill bursts from active streaming decode requests (`0.00%` TPOT SLO violations).

---

## Step 3 — Architecture Diagram

```text
  Tenant User (acl_groups=['eng'], tenant_lora='acme-v2')
       │
       ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │                     AI Gateway Service (:8001)                       │
  │  Redis TPM Limiter -> 3-Tier Safety Cascade -> ACL Semantic Cache    │
  └──────────────────────────┬───────────────────────────────────────────┘
                             │ Cache Miss / Clean
                             ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │        ACL Hybrid RAG + Checkpointed Agent Service (:8002)           │
  │  • pgvector Pre-Filtered ANN + BM25 RRF (`WHERE acl_groups && ...`)  │
  │  • Postgres `agent_runs` Checkpoint + Loop Guard + Groq/Mock LLM     │
  └──────────────────────────┬───────────────────────────────────────────┘
                             │ Inference Scheduling Dispatch
                             ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │       GPU Cluster Inference & Telemetry Engine (PD + LoRA + Eval)    │
  │  • Disaggregated 2P+2D Pool + Paged KV + 16-Slot Multi-LoRA          │
  │  • Prometheus `/metrics` + Eval Suite + Postgres DPO Flywheel        │
  └──────────────────────────────────────────────────────────────────────┘
```

---

## Step 4 — Production Services, Strict TDD & Chaos Verification

### Services & Layout Built
- [`docker-compose.yml`](docker-compose.yml), [`nginx/nginx.conf`](nginx/nginx.conf), [`infra/init.sql`](infra/init.sql), [`infra/prometheus.yml`](infra/prometheus.yml) — Orchestrates `pgvector/pgvector:pg16`, `redis:7-alpine`, `ai-gateway`, `rag-agent-svc`, `nginx:alpine`, `prom/prometheus:latest`, and `tester`.
- [`services/ai_gateway/`](services/ai_gateway/) — [`app.py`](services/ai_gateway/app.py) (Redis Lua TPM Token Bucket + 3-Tier [`safety.py`](services/ai_gateway/safety.py) Cascade + Tenant/ACL-scoped Semantic Cache [`embedder.py`](services/ai_gateway/embedder.py) + Prometheus `/metrics`), plus graceful Redis failure bypass.
- [`services/rag_agent_svc/app.py`](services/rag_agent_svc/app.py) — Pre-filtered `pgvector` + Postgres BM25 RRF (`WHERE acl_groups &&`), Groq/offline [`shared/llm_client.py`](../../shared/llm_client.py), Postgres `agent_runs` crash-resumable loop + loop-breaker, and DPO `preference_pairs` logger.
- [`services/inference_sim/scheduler.py`](services/inference_sim/scheduler.py) — Co-located HoL baseline vs. Disaggregated `2P+2D` scheduler check integrated into `/v1/evals/run`.
- [`tests/`](tests/) — [`test_unit_ai_platform.py`](tests/test_unit_ai_platform.py) & [`test_integration_enterprise_ai.py`](tests/test_integration_enterprise_ai.py) written **before** implementation.
- [`scripts/chaos_test.py`](scripts/chaos_test.py) — Kills Redis (`SIGKILL`) mid-query stream to prove zero Admin leaks, active Safety blocking, graceful fallback `200 OK`, and Semantic Cache auto-recovery after Redis restarts.

### Strict TDD & Chaos Results Observed
1. **RED Phase (`pytest` before service implementation):**
   - `docker build -f tests/Dockerfile ... && pytest tests/test_unit_ai_platform.py` → failed cleanly with `ModuleNotFoundError: No module named 'services.ai_gateway'`.
2. **GREEN Phase (`docker compose --profile test run --rm tester pytest -v`):**
   - **`5 passed in 0.96s`**: Safety Cascade Tier-1 regex & Tier-2 ML isolation (`tier3_calls == 0`), Disaggregated PD eliminating Co-located HoL `TPOT P99` spikes (`<= 35 ms`, `0.0%` violations), Pre-filtered `pgvector`+BM25 zero-leak recall, Tenant+ACL Semantic Cache cross-role isolation (`admin` cached → `eng` miss) + paraphrase hits + `429` TPM bucket, Postgres Agent crash-after-step-2 resume (`resumed_from_step == 2`) + `loop_halted`, `/metrics`, and `100%` Eval+DPO suite.
3. **CHAOS Phase (`SIGKILL redis` + Recovery):**
   - Outage (`redis` DEAD): `CHAOS OUTAGE PHASE OK: 10/10 RAG queries=200 OK (0 admin leaks) & injection blocked while Redis DEAD!`
   - Recovery (`start redis`): `CHAOS RECOVERY PHASE OK: Redis Semantic Cache automatically recovered (cache_hit=True)!`

### Reproduce
```bash
docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml up -d --build
docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test run --rm --build tester pytest -v
docker compose -f capstones/capstone-05-enterprise-ai/docker-compose.yml --profile test down -v
```
