# Hands-On Field Guide — How to Work With & Try Everything

A practical manual for running, breaking, inspecting, and studying every lab (`Lab 0`–`Lab 19`) and production capstone (`Capstone 1`–`Capstone 5`) in this repository.

---

## 1. Prerequisites & First-Time Setup

1. **Install Prerequisites:**
   - **Docker Desktop** (or Docker Engine + Compose v2 with BuildKit enabled). Make sure Docker is running before executing `make` targets.
   - **Python 3.12+** (only needed for `Lab 0`, `Lab 1` host driver, and local edits).
2. **Initialize Workspace:**
   ```bash
   cp .env.example .env       # Optional: add GROQ_API_KEY for live LLM calls in Lab 19 & Capstone 5
   make setup                 # Creates .venv and installs editable package
   make help                  # Shows all available targets
   ```
   *(If you leave `GROQ_API_KEY` empty in `.env`, [shared/llm_client.py](./shared/llm_client.py) automatically uses a deterministic local simulator so every lab and test works offline.)*

---

## 2. How to Study Any Lab (4-Step Routine)

Do **not** start by reading Python code. Mirror a real System Design interview:

1. **Read the HLD First (`labs/<lab>/README.md` or `capstones/<capstone>/README.md`):**
   - Study **Problem/Trigger → FRs & NFRs (CAP/PACELC) → Capacity Math → Schema/Data Model → Architecture Diagram → Tradeoffs**.
2. **Run & Watch "Break It" Happen:**
   ```bash
   make lab-14        # Example: watch training-serving skew + temporal leakage tank AUC, then fix it
   make capstone-01   # Example: run strict-TDD unit + E2E + Prometheus/Jaeger tests on URL Shortener
   ```
3. **Go Hands-On Inside the Running Stack (`make up-<name>`):**
   - Keep containers alive to inspect Redis keys, Postgres rows, Kafka/Redpanda topics, Prometheus metrics, and Jaeger traces (see **Section 4** below).
4. **Test Yourself with the Interview Debrief:**
   - Try answering the questions at the bottom of each `README.md` out loud before reading the answers.

---

## 3. Complete Command Reference ([Makefile](./Makefile))

### One-Command Run + Auto-Cleanup (`trap ... down -v`)
Every run target spins up the stack, executes the demo or `pytest` suite, and tears down containers, networks, and temporary volumes automatically when finished.

| Group | Command | What It Runs |
| :--- | :--- | :--- |
| **Foundation** | `make lab-00` | Capacity, bandwidth & GPU/VRAM estimator CLI |
| **Read Scaling** | `make lab-01` | Nginx L7 + Postgres Primary/Replica + Redis L1/L2 + Singleflight |
| **Phase 1 Patterns** | `make lab-02` .. `make lab-07` | Hot keys/Redpanda, CAS contention, MinIO blobs, HLL/CMS, DLQ/SSE, Geo/HNSW |
| **Phase 2 Microservices** | `make lab-08` .. `make lab-11` | Gateway/Discovery, Outbox+Saga, Circuit Breaker/Bulkhead/Prometheus, Snowflake+Fencing |
| **Data Engineering** | `make lab-12`, `make lab-13` | CDC+MinHash+SCD2 Lakehouse, Stream Joins+Watermarks+Skew Salting |
| **Tier-1 ML / RecSys** | `make lab-14` .. `make lab-16` | PIT ASOF Feature Store, FAISS Two-Tower+MMoE+logQ/Platt, Online SGD+MAB+PSI |
| **Frontier AI & GPU** | `make lab-17` .. `make lab-19` | Disaggregated PD/Paged KV/Multi-LoRA, FSDP+Async MinIO ckpt, ACL-RAG+Safety+Agents |
| **Capstones (Strict TDD + Observability)** | `make capstone-01` .. `make capstone-05` | Multi-service production stacks verified with Prometheus + Jaeger + structured JSON logs |
| **Chaos (`SIGKILL`)** | `make chaos-capstone-01` .. `05` | Kills live workers/relay/Redis mid-load and verifies zero data loss & recovery |
| **Full Suite** | `make verify-all` | Runs Labs `0..19` and Capstones `1..5` sequentially |
| **Emergency Cleanup** | `make down-all` | Tears down every compose stack and volume across the entire repo |

### Phase 2 Chaos Experiments (`labs/lab-08`–`lab-11`)
For Phase 2's standalone chaos scripts (`scripts/`), see the exact `docker compose` commands inside each lab's `README.md`:
- **Lab 8 (`orders-2` `SIGKILL` failover):** [labs/lab-08-microservices-gateway/scripts/chaos_test.py](./labs/lab-08-microservices-gateway/scripts/chaos_test.py)
- **Lab 9 (Redpanda broker outage + Outbox replay):** [labs/lab-09-durable-workflows-saga/scripts/chaos_outbox.py](./labs/lab-09-durable-workflows-saga/scripts/chaos_outbox.py)
- **Lab 10 (3,000 ms payment hang → Bulkhead + Circuit Breaker):** [labs/lab-10-resilience-tracing/scripts/chaos_cascade.py](./labs/lab-10-resilience-tracing/scripts/chaos_cascade.py)
- **Lab 11 (`SIGKILL` lease leader → Fencing Token failover):** [labs/lab-11-coordination-snowflake/scripts/chaos_failover.py](./labs/lab-11-coordination-snowflake/scripts/chaos_failover.py)

---

## 4. Inspecting a Live Stack (`make up-<name>`)

Because Labs `02–19` and Capstones `01–05` avoid binding host ports (preventing conflicts with ports on your machine), use `docker compose exec` or a `tester`/`runner` shell on the Compose network to poke at internals interactively.

Let's use **Capstone 1** as a concrete walkthrough:

```bash
# 1. Start Capstone 1 in the background
make up-capstone-01
```

### A. Watch Trace-Correlated Structured JSON Logs
```bash
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml logs -f shortener-svc redirect-1 analytics-worker
```
Look for the shared 32-hex `"trace_id"` field across `redirect-1` and `analytics-worker` JSON log lines!

### B. Send Live API Requests & Inspect Headers (`X-Trace-Id`, `X-Cache`)
Run `curl` or Python inside the Compose network via the `tester` container:
```bash
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test run --rm tester python -c '
import httpx
r = httpx.post("http://nginx:8080/v1/shorten", json={"long_url": "https://example.com"}, headers={"X-Tenant-Id": "demo"})
print("Shorten:", r.status_code, r.headers.get("X-Trace-Id"), r.json())
code = r.json()["short_code"]
g = httpx.get(f"http://nginx:8080/{code}", follow_redirects=False)
print("Redirect:", g.status_code, g.headers.get("X-Cache"), g.headers.get("X-Trace-Id"))
'
```

### C. Inspect Postgres, Redis, and Redpanda (Kafka) Directly
```bash
# Postgres: check committed links & idempotency keys
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml exec postgres \
  psql -U sysdesign -d shortener_db -c "SELECT short_code, tenant_id, long_url FROM short_links LIMIT 5;"

# Redis: check cached URLs, HLL unique visitors, and rate-limit buckets
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml exec redis \
  redis-cli KEYS "*"

# Redpanda (Kafka): list topics & consume click events with embedded _trace context
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml exec redpanda \
  rpk topic list
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml exec redpanda \
  rpk topic consume url.clicks --num 3
```

### D. Open Jaeger UI & Prometheus UI in Your Browser (Optional Port Expose)
If you want to click around the live **Jaeger trace waterfall** or **Prometheus graph UI** in your browser for any running Capstone, expose ports temporarily with a small one-line override (change `capstone-01-url-shortener` to whichever capstone is running):

```bash
docker run --rm --network capstone-01-url-shortener_default -p 16686:16686 -p 9090:9090 \
  alpine/socat sh -c "socat TCP-LISTEN:16686,fork TCP:jaeger:16686 & socat TCP-LISTEN:9090,fork TCP:prometheus:9090 & wait"
```
Then open:
- **Jaeger UI:** http://localhost:16686 (select e.g. `redirect-svc` or `payment-gateway` and click **Find Traces** to inspect cross-service + Redpanda waterfalls)
- **Prometheus UI:** http://localhost:9090 (query `http_requests_total`, `http_request_duration_seconds_bucket`, or `async_events_processed_total`)

When you are done exploring:
```bash
make down-capstone-01
```

---

## 5. Study Tracks by Target Interview Role

Pick the sequence tailored to your upcoming interviews:

- **Backend / Distributed Systems SWE:**
  `lab-00` → `lab-01` → `lab-02` → `lab-03` → `lab-05` → `lab-06` → `lab-08` → `lab-09` → `lab-10` → `lab-11` → `capstone-01` → `capstone-02` → `capstone-03`
- **Data / Streaming Platform Engineer:**
  `lab-00` → `lab-02` → `lab-05` → `lab-06` → `lab-12` → `lab-13` → `lab-14` → `capstone-01` → `capstone-04`
- **Tier-1 ML / RecSys / Ads Engineer:**
  `lab-00` → `lab-05` → `lab-06` → `lab-13` → `lab-14` → `lab-15` → `lab-16` → `capstone-03` → `capstone-04`
- **Frontier AI / LLM / GPU Infra Engineer:**
  `lab-00` → `lab-01` → `lab-07` → `lab-10` → `lab-17` → `lab-18` → `lab-19` → `capstone-05`

---

## 6. Testing Live Groq Inference (Lab 19 & Capstone 5)

1. Put your key in `.env` (gitignored):
   ```env
   GROQ_API_KEY=gsk_...
   GROQ_MODEL=llama-3.3-70b-versatile
   ```
2. Export `.env` in your shell and run either stack:
   ```bash
   set -a && source .env && set +a
   make lab-19
   make capstone-05
   ```
   Look for the startup banner switching from `offline-mock` to your live Groq model.

---

## 7. Troubleshooting

- **Stale containers or port conflicts left over:**
  Run `make down-all` to remove every project container, volume, and Compose network.
- **Reclaiming Docker disk space after running many labs:**
  Because all 49 Dockerfiles use BuildKit `--mount=type=cache,target=/root/.cache/pip`, rebuilding is fast, but you can reclaim dangling images anytime with:
  ```bash
  docker system prune -f
  ```
- **Modify code and re-test quickly:**
  Edit any file under `labs/<lab>/` or `capstones/<capstone>/` and re-run `make <target>`. Because [.dockerignore](./.dockerignore) skips `.git`/`.venv` and BuildKit caches pip wheels, code-only rebuilds finish in ~1–3 seconds.
