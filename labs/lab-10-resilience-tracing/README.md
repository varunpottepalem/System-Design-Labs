# Lab 10 — Pattern: Handling Failure & Resilience (Rate Limit, Circuit Breaker, Bulkhead & Tracing)

> **Phase 2 Production Standard:** Separate microservices, Prometheus metrics + Jaeger/OpenTelemetry-style Trace spans, strict timeouts, and **Strict `Red → Green → Refactor` TDD**.

---

## 1. The Problem & Trigger
In a microservices mesh, a single slow or overloaded dependency causes **cascading failure**:
1. **Traffic Spikes / Noisy Neighbors:** Unthrottled clients flood `/checkout`, starving downstream DBs and legitimate users.
2. **No Timeouts + Thread/Pool Exhaustion:** If `payments` hangs for `10s` per request, callers waiting without timeouts exhaust every worker slot/HTTP connection—bringing down **completely unrelated healthy endpoints** like `catalog`!
3. **Retry Storms:** Clients retrying a struggling service simultaneously amplify load $3\times\text{–}10\times$ and prevent recovery.
4. **Blind Debugging:** Without distributed Trace IDs + Golden Signals (`Latency p95/p99, Traffic, Errors, Saturation`), engineers cannot tell *which* hop caused a 500 or latency spike.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Distributed Rate Limiter (Redis Atomic Lua):**
  * **Token Bucket** (allows controlled burst) AND **Sliding Window Counter** per tenant/IP (`X-Tenant-Id`), returning `429 Too Many Requests` with `Retry-After` & `X-RateLimit-Remaining`.
* **Resilience Client Wrapper (`shared/resilience.py`):**
  * **Strict Timeouts & Deadline Propagation:** Downstream calls propagate remaining `X-Deadline-Ms` and abort cleanly on timeout.
  * **Circuit Breaker (`CLOSED -> OPEN -> HALF_OPEN`):** Trips open after $K$ consecutive/windowed failures, fast-fails (`503` or fallback) during cooldown without hitting the struggling dependency, then probes with 1–2 `HALF_OPEN` requests to close cleanly.
  * **Bulkhead Isolation:** Separate bounded `asyncio.Semaphore` pools per dependency/route (`/checkout` max 4 concurrent vs. `/catalog` max 16 concurrent) so a slow `payments` hang **never** starves `catalog`!
* **Observability (`Prometheus` + `Trace Spans`):**
  * Expose `/metrics` in Prometheus text format (`http_requests_total`, `http_request_duration_seconds`, `circuit_breaker_state`) scraped by `prom/prometheus`.
  * Emit structured Trace-ID spans across `edge-api` → `catalog` / `payments-chaos` and collect latency percentiles (`p50/p95/p99`).

### Non-Functional Requirements (NFRs)
* **Cascading Failure Isolation:** When `payments` hangs (`3s`), `/api/catalog` stays `< 50 ms` p99 (`0%` error rate).
* **Fast-Fail Latency:** When breaker is `OPEN`, `/api/checkout` fails/falls back in `< 5 ms` instead of waiting for `500ms` timeout!

---

## 3. Capacity Estimation
* Rate Limiter overhead: `1` atomic Redis Lua call per API request (`< 0.5 ms`, `100k+ ops/s` per Redis shard).
* Bulkhead pool sizing (Little's Law $L = \lambda \cdot W$): if `payments` handles `100 RPS` at `50 ms` normal latency, concurrency $L = 100 \times 0.05 = 5$ slots (set bulkhead `max_concurrent = 10` so a `3s` hang caps waiting requests at `10` instead of exhausting all `200` web workers!).

---

## 4. Data Model & State Machines
* **Token Bucket (Redis Hash `rl:tb:{tenant}`):** `{tokens: float, last_refill_ms: int}` updated atomically via Lua script.
* **Circuit Breaker State:** `CLOSED` → (`failures >= threshold`) → `OPEN` (fast-fail until `opened_at + reset_timeout`) → `HALF_OPEN` (allow `probe_limit` requests; success → `CLOSED`, fail → `OPEN`).
* **Prometheus Metrics:** Counter `requests_total{service,route,status}`, Histogram `request_latency_ms`, Gauge `circuit_state{target}` (`0=CLOSED, 1=OPEN, 2=HALF_OPEN`).

---

## 5. Architecture
```text
  [ Clients / Load & Chaos ]
             │
             ▼
  [ Edge API (:8080) ] ──► [ Redis Atomic Lua Rate Limiter ] (429 + Retry-After)
     │         │
     │         ├── Bulkhead A (16 slots) ─────────────────────────► [ Catalog Service ] (<50ms p99)
     │         └── Bulkhead B (4 slots) ──► [ Timeout + Circuit Breaker ] ──► [ Payments (Chaos Proxy) ]
     │                                              (OPEN = <5ms fast-fail)
     └──► /metrics ◄── [ Prometheus (:9090) ] + Structured Trace Spans (X-Trace-Id)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Redis Atomic Lua Rate Limiter** | Eliminates race conditions between `GET` and `SET` across multiple gateway instances. | Adds `~0.5ms` Redis hop; fail-open vs. fail-closed tradeoff if Redis itself goes down. |
| **Token Bucket** vs. Fixed Window | Allows legitimate short bursts up to `capacity` while enforcing steady `refill_rate`, avoiding boundary 2x spikes. | Slightly more state (`tokens + timestamp`) than fixed-window `INCR`. |
| **Circuit Breaker + Bulkhead** | Bulkhead caps blast radius immediately; Circuit Breaker stops wasting resources & gives downstream time to recover. | False-positive trips during brief transient blips if failure threshold is too sensitive; requires graceful fallback UX. |
| **Deadline Propagation (`X-Deadline-Ms`)** | Prevents downstream from executing expensive DB work after the caller already timed out. | Requires reasonably synchronized monotonic remaining-budget calculation (pass *remaining ms*, never wall-clock timestamps!). |

---

## 7. Strict TDD Execution & How to Run
```bash
# 1. Start Redis, Prometheus, Catalog, Chaos Payments & Resilient Edge API
docker compose -f labs/lab-10-resilience-tracing/docker-compose.yml up -d --build catalog payments edge-api prometheus

# 2. Run strict TDD pytest suite
docker compose -f labs/lab-10-resilience-tracing/docker-compose.yml --profile test run --rm --build tester pytest -v

# 3. Break It: Inject 3000ms hang in payments & measure Bulkhead + Breaker + Prometheus
docker compose -f labs/lab-10-resilience-tracing/docker-compose.yml --profile test run --rm tester python scripts/chaos_cascade.py

# 4. Tear down cleanly
docker compose -f labs/lab-10-resilience-tracing/docker-compose.yml down -v
```

---

## 8. Observed Results (TDD `RED -> GREEN` & Cascading Hang Chaos)
* **TDD RED (Stubs before implementation):** `4 failed in 0.16s`.
* **TDD GREEN (After implementing `shared/resilience.py`, `catalog`, `payments`, `edge-api`):**
```text
tests/test_resilience.py::test_token_bucket_burst_429_and_refill PASSED  [ 25%]
tests/test_resilience.py::test_circuit_breaker_trips_fast_fails_and_recovers PASSED [ 50%]
tests/test_resilience.py::test_bulkhead_isolates_catalog_during_payments_hang PASSED [ 75%]
tests/test_resilience.py::test_prometheus_scrapes_metrics_and_trace_header_propagates PASSED [100%]
============================== 4 passed in 2.92s ===============================
```
* **Cascading Hang Chaos (`payments` hanging 3,000 ms):**
```text
Injecting 3000ms hang into payments...
Checkout (3s hang + 300ms timeout + breaker): codes={503: 11, 504: 1} p50=12.9ms p99=318.34ms
Catalog  (Bulkhead A isolated, 20/20 200 OK): p50=37.71ms p95=56.93ms p99=56.93ms
Prometheus circuit_breaker_state(payments)=2 (1=OPEN)
```

### Key Takeaways From What We Observed
1. **Atomic Token Bucket:** Redis Lua allowed a burst of 5, rejected the 6th with `429` + `Retry-After`, and refilled smoothly at `3 tokens/s`.
2. **Bulkhead + Timeout Isolation:** Even while `payments` hung for `3,000 ms`, `edge-api` capped checkout at `300 ms` + `3` concurrent Bulkhead B slots (`p50=12.9 ms`), leaving `/api/catalog` completely healthy (`20/20 200 OK`, `p99=56.93 ms`).
3. **Prometheus Live Scrape:** Prometheus scraped `/metrics` cleanly (`http_requests_total`, `http_request_duration_seconds`, `circuit_breaker_state`).

---

## 9. Interview Debrief
* **When to Use:** Every production API gateway and service-to-service client (`Envoy`, `Resilience4j`, `Istio`).
* **Common Interview Trap Questions:**
  1. *"Why add jitter to retries when a downstream service recovers?"* → Without jitter, all clients retry at the exact same millisecond (`t+1s, t+2s, t+4s`), creating synchronized **retry storms** that re-crash the recovering service.
  2. *"What happens if Redis goes down for your Rate Limiter?"* → Decide upfront: **fail-open** (allow traffic so an auth/rate-limit Redis outage doesn't take down the entire product, falling back to an in-memory per-pod rate limit) vs. **fail-closed** (strictly for abuse-critical endpoints like login/OTP).
  3. *"Why propagate `X-Deadline-Ms` instead of just relying on client timeouts?"* → If Service A times out at 500ms while Service B already spent 400ms and calls Service C with a fresh 500ms timeout, Service C wastes CPU on a dead request. Subtracting elapsed time propagates the remaining budget!

