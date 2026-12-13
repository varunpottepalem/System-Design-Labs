# Lab 8 — Pattern: Microservices Boundaries, API Gateway & Service Discovery

> **Phase 2 Shift:** Starting with this lab, we switch to **Production-Grade Multi-Service Code + Strict `Red → Green → Refactor` TDD** (`pytest` contracts, auth, discovery, and failure tests written *before* service implementation).

---

## 1. The Problem & Trigger
When a growing monolith is split into separate services, naive implementations fall into three traps:
1. **The "Distributed Monolith" (Shared Database):** Two services reading/writing the same Postgres tables (`JOIN orders ON users.id`) creates hidden schema coupling so teams still cannot deploy independently.
2. **Hardcoded Service IPs/Ports:** When `orders` scales from 1 to 3 replicas or a container crashes and restarts on a new IP, `gateway` keeps sending requests to dead endpoints until manually reconfigured.
3. **Auth & Telemetry Duplication:** Putting JWT verification, CORS, rate checks, and Trace-ID creation inside every backend service duplicates security logic and breaks end-to-end debugging.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Service Registry (`registry`):** Services register `(service_name, instance_id, url)` on startup, send periodic heartbeats, and expire automatically if TTL (`5s`) lapses without a heartbeat.
* **Users Service (`users`):** Owns `users_db` exclusively (`POST /users`, `GET /users/{id}`, `POST /auth/token` issuing signed JWTs).
* **Orders Service (`orders`):** Owns `orders_db` exclusively (`POST /orders`, `GET /orders?user_id=...`); runs as 2 replicas (`orders-1`, `orders-2`).
* **API Gateway (`gateway`):**
  * Validates JWT Bearer tokens at the edge and injects `X-User-Id` downstream.
  * Generates/propagates `X-Trace-Id` across every downstream HTTP hop and emits structured JSON logs (`shared/logging_utils.py`).
  * Performs **API Composition** (`GET /api/users/{id}/profile`) aggregating `users` + `orders` concurrently without any cross-DB join.
  * Uses **Service Discovery** to route across healthy `orders` replicas and skips dead instances.
* **Probes & Lifecycle:** Every service exposes `/health/live` and `/health/ready` and supports graceful shutdown (deregistering cleanly on `SIGTERM`).

### Non-Functional Requirements (NFRs)
* **Strict DB-per-Service Isolation:** Separate Postgres databases (`users_db` and `orders_db`) with zero cross-DB foreign keys or SQL joins.
* **Latency SLOs:** Gateway API composition overhead `< 15 ms` p95 over downstream parallel calls; strict downstream HTTP timeouts (`2.0s`).
* **Fault Tolerance:** Killing `orders-2` removes it via heartbeat expiry / passive failover with zero failed gateway calls.

---

## 3. Capacity Estimation
* Assuming `5,000` peak QPS at Gateway:
  * Gateway performs JWT HMAC/EdDSA verification in-memory (`< 0.1 ms` CPU, zero DB lookup!).
  * `GET /api/users/{id}/profile` fans out 2 parallel internal HTTP calls (`users` + `orders`), keeping total latency `max(T_users, T_orders)` instead of `T_users + T_orders`.
  * Registry stores ~50–500 service instances in Redis (`< 1 MB` RAM); 2s heartbeats = ~250 tiny Redis `SET EX` ops/s.

---

## 4. Data Model & API Contracts
* **`users_db.users`:** `id TEXT PK`, `email TEXT UNIQUE`, `name TEXT`, `created_at TIMESTAMPTZ`.
* **`orders_db.orders`:** `id TEXT PK`, `user_id TEXT NOT NULL` (logical reference only — **no FK** to `users_db`!), `item TEXT`, `amount_cents INT`, `created_at TIMESTAMPTZ`.
* **Registry (Redis):** Key `svc:{service_name}:{instance_id}` → JSON `{url, status}` with `TTL = 5s`.
* **Gateway Auth Header:** `Authorization: Bearer <HS256 JWT>` → verified at Gateway → forwarded as `X-User-Id` + `X-Trace-Id`.

---

## 5. Architecture
```text
                         [ Client + pytest TDD Suite ]
                                      │  (Authorization: Bearer JWT, X-Trace-Id)
                                      ▼
                     [ API Gateway (FastAPI :8080) ]
                      ├─ JWT Verify + Trace-ID Gen + JSON Logs
                      ├─ API Composition (parallel fan-out)
                      └─ Queries Discovery ◄──► [ Redis Service Registry (TTL=5s) ]
                           │                                ▲ (heartbeats)
              ┌────────────┴────────────┐                   │
              ▼                         ▼                   │
    [ Users Service ]        [ Orders-1 & Orders-2 ] ───────┘
            │                           │
            ▼                           ▼
     [ Postgres: users_db ]      [ Postgres: orders_db ]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Database-per-Service** vs. Shared DB | Enables independent schema migrations, independent scaling, and true team autonomy. | Lose SQL `JOIN`s and ACID across `users` + `orders` → must use **API Composition** (reads) and **Sagas/Outbox** (writes, Lab 9). |
| **API Composition at Gateway** vs. Sync Service-to-Service Chains | Parallel fan-out keeps latency `max(T_u, T_o)` and prevents `users` from depending on `orders`. | Gateway holds response-assembly logic; for complex multi-service queries at scale, switch to **CQRS materialized views**. |
| **Stateless JWT at Edge** vs. Session Lookup | Zero DB/Redis roundtrip per request (`<0.1ms`); downstream services trust Gateway-verified identity. | Immediate token revocation before expiry requires a short-TTL + Redis revocation checklist (BFF/Gateway). |
| **Heartbeat TTL Registry (Redis)** | Dead/crashed instances auto-expire within `5s` even on `SIGKILL`. | Brief `<= 5s` window where a dead instance might still be listed until TTL expires (mitigated by `/health/ready` + passive retries). |

---

## 7. Strict TDD Execution & How to Run
```bash
# 1. Start microservices (users, orders-1, orders-2, gateway + isolated Postgres DBs + Redis)
docker compose -f labs/lab-08-microservices-gateway/docker-compose.yml up -d --build users orders-1 orders-2 gateway

# 2. Run strict TDD pytest suite
docker compose -f labs/lab-08-microservices-gateway/docker-compose.yml --profile test run --rm --build tester pytest -v

# 3. Break It: SIGKILL orders-2 and verify zero failed requests + TTL deregistration
docker compose -f labs/lab-08-microservices-gateway/docker-compose.yml kill -s SIGKILL orders-2
docker compose -f labs/lab-08-microservices-gateway/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_test.py

# 4. Tear down cleanly
docker compose -f labs/lab-08-microservices-gateway/docker-compose.yml down -v
```

---

## 8. Observed Results (TDD `RED -> GREEN` & Chaos Output)
* **TDD RED (Stubs before implementation):** `5 failed in 0.08s` (`404 == 200`, `404 == 401`, `404 == 201`).
* **TDD GREEN (After implementing `users`, `orders`, `gateway` + `shared/discovery.py`):**
```text
tests/test_gateway_and_discovery.py::test_gateway_health_probes PASSED [ 20%]
tests/test_gateway_and_discovery.py::test_unauthenticated_and_invalid_jwt_rejected PASSED [ 40%]
tests/test_gateway_and_discovery.py::test_discovery_registry_lists_active_replicas PASSED [ 60%]
tests/test_gateway_and_discovery.py::test_auth_api_composition_and_trace_propagation PASSED [ 80%]
tests/test_gateway_and_discovery.py::test_orders_load_balanced_across_discovered_replicas PASSED [100%]
============================== 5 passed in 0.17s ===============================
```
* **Chaos Test (`SIGKILL orders-2` without graceful deregistration):**
```text
After SIGKILL orders-2: 10/10 gateway calls succeeded (200 OK)!
  served_by=['orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1', 'orders-1']
  discovery orders instances after TTL expiry=['orders-1']
```

### Key Takeaways From What We Observed
1. **True DB-per-Service Isolation:** `users_db` and `orders_db` live in completely separate Postgres servers with zero foreign keys; Gateway aggregates them in parallel via `asyncio.gather`.
2. **Fast Failover During TTL Window:** Even when `orders-2` died via `SIGKILL` (skipping graceful shutdown), Gateway passively failed over to `orders-1` on the fly with **10/10 `200 OK`**, and Redis TTL (`5s`) automatically purged `orders-2` from discovery.

---

## 9. Interview Debrief
* **When to Use:** Independent team scaling, polyglot persistence, isolating blast radius across domains (e.g., Auth/Users vs. Orders/Payments).
* **Real-World Equivalents:** Kong / Envoy / AWS API Gateway, Consul / etcd / Kubernetes CoreDNS (Service Discovery), BFF (Backend for Frontend).
* **Common Interview Trap Questions:**
  1. *"What if `GET /api/users/{id}/profile` needs to join 1,000 orders with user metadata and sort/paginate across both?"* → API Composition breaks for large cross-service joins/pagination! Switch to **CQRS** (emit `UserUpdated` + `OrderCreated` events via Outbox/Kafka into a read-optimized materialized view).
  2. *"What happens if a user's account is banned right after they get a 1-hour JWT?"* → Keep access JWTs short (`5–15 min`) + Refresh Tokens, or maintain a lightweight Redis revocation/blocklist checked at the Gateway for high-risk actions.
  3. *"What if `orders` starts hanging for 30s instead of crashing fast?"* → Simple passive failover isn't enough—you need **Timeouts, Circuit Breakers, and Bulkheads** (Lab 10!).

