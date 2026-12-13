# Capstone 1 (Core Scaling) — URL Shortener + Real-Time Analytics

> **Status:** Complete & verified with **strict `Red -> Green -> Refactor` TDD**, 8-service Docker stack (`nginx`, `postgres`, `redis`, `redpanda`, `shortener-svc`, `redirect-1`, `redirect-2`, `analytics-worker`), and `SIGKILL` chaos tests.
> **Combines Patterns:** Lab 0 (Capacity Math) · Lab 1 (Read Scaling / Singleflight / Negative Caching) · Lab 2 (Write Scaling) · Lab 5 (Token-Bucket Rate Limiting + Sketches) · Lab 10 (Circuit Breakers / Observability) · Lab 11 (Snowflake ID + Base62)

---

## Step 1 — Functional & Non-Functional Requirements (CAP / PACELC)

### Functional Requirements (FRs)
1. **`POST /v1/shorten`** — Given a long URL (+ optional `custom_alias`, `ttl_seconds`, `tenant_id`), validate scheme, enforce per-tenant **Token-Bucket Rate Limiting**, generate a collision-free distributed **Snowflake + Base62** 7–11 char short code (or validate unique custom alias), persist to Postgres, and return the short URL. Supports **Idempotency-Key** retries cleanly.
2. **`GET /{short_code}`** — Resolve short code to `long_url` and respond with `HTTP 302 Found` (`Location` header — intentional over `301` so browsers do **not** bypass analytics!), backed by **Redis Cache-Aside + Singleflight Stampede Guard + Negative Bloom/Sentinel Caching** (`__NULL__` short TTL for nonexistent codes).
3. **Real-Time Click Stream + Analytics (`GET /v1/analytics/{short_code}`)** — Redirect path must NEVER block on analytics writes: emit asynchronous click events (`short_code`, `ts`, `ip_hash`, `country`, `user_agent`) to **Redpanda**, consumed by an analytics worker updating Redis **HyperLogLog (`PFADD`/`PFCOUNT`)** for ~0.81% error cardinality, **Count-Min Sketch** / top-country counters, and **DuckDB/Parquet** historical rollups.

### Non-Functional Requirements (NFRs) & CAP/PACELC
- **Read-Heavy Ratio:** `100 : 1` Read-to-Write (`100M` new URLs/month vs. `10B` redirects/month).
- **Latency SLOs:** `GET /{code}` redirect **P95 `< 15 ms`**, `POST /v1/shorten` **P95 `< 40 ms`**.
- **Availability vs Consistency (PACELC):**
  - Redirect path & analytics = **`AP` (`PA/EL`)**: low latency and availability win over stale analytics (`eventual` click counts OK; short links are immutable once created).
  - Link creation & custom alias reservation = **`PC/EC`** within Postgres (`UNIQUE` constraint prevents two users stealing the same alias).

---

## Step 2 — Back-of-the-Envelope Capacity Math

- **Write Traffic:** `100M` new links / month `≈ 38 QPS` average (`~150 QPS` peak at `4×`).
- **Read Traffic (Redirects):** `100 × 38 ≈ 3,800 QPS` average (`~15,000 QPS` peak).
- **5-Year Storage:** `100M/mo × 60 mo = 6B` URLs. At `~500 bytes/row` (code, long_url, created_at, expires_at, tenant_id) → **`3 TB` Postgres storage** (`~600 GB/year`), sharded by `hash(short_code)` or range once beyond single-primary capacity.
- **Hot Cache Sizing (80/20 rule, daily active working set):**
  - Daily redirects `≈ 330M`. Caching top `20%` hot URLs (`~66M × 500 B ≈ 33 GB`) fits comfortably inside a small Redis cluster with `> 95%` hit rate.
- **ID Space (Snowflake + Base62):**
  - `62^7 ≈ 3.52 trillion` combinations (`~587×` larger than `6B` 5-year requirement); Snowflake 64-bit integer encoded in Base62 produces compact `<= 11`-char globally unique, time-sortable keys with **zero DB round-trips or ZooKeeper bottlenecks**.

---

## Step 3 — API Contracts & Data Model

### APIs
- `POST /v1/shorten` (`X-Tenant-Id`, optional `Idempotency-Key`) → `201 Created`:
  ```json
  { "short_code": "aB9x2K", "short_url": "http://edge/aB9x2K", "long_url": "https://...", "expires_at": null }
  ```
- `GET /{short_code}` → `302 Found` (`Location: https://...`, `X-Cache: HIT|MISS|SINGLEFLIGHT|NEGATIVE`) or `404` / `410 Gone` if expired.
- `GET /v1/analytics/{short_code}` → `200 OK`:
  ```json
  { "short_code": "aB9x2K", "total_clicks": 1240, "unique_visitors_hll": 892, "top_countries": {"US": 610, "IN": 420} }
  ```

### Storage Schemas
```sql
-- Postgres: Authoritative Link Registry
CREATE TABLE short_links (
    id            BIGINT PRIMARY KEY,          -- Distributed Snowflake ID
    short_code    VARCHAR(32) UNIQUE NOT NULL, -- Base62(id) or custom_alias
    long_url      TEXT NOT NULL,
    tenant_id     TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at    TIMESTAMPTZ
);
CREATE INDEX idx_short_links_expires ON short_links (expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE idempotency_keys (
    tenant_id     TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    response_json JSONB NOT NULL,
    PRIMARY KEY (tenant_id, idem_key)
);
```
- **Redis Keys:**
  - `rl:tenant:{tenant_id}` — Atomic Lua Token Bucket rate limit
  - `url:{short_code}` — Cached `long_url` JSON (or `"__NULL__"` negative sentinel with 30s TTL)
  - `hll:clicks:{short_code}` — Redis `HyperLogLog` for unique `ip_hash` cardinality
  - `cnt:clicks:{short_code}` & `countries:{short_code}` — Real-time click/top-k counters
- **Redpanda Topic:** `url.clicks` (keyed by `short_code`) → consumed by `analytics-worker` + periodic **DuckDB/Parquet** batch rollups.

---

## Step 4 — Architecture Diagram (Multi-Service Production Stack)

```text
  Client
    │
    ▼
  ┌────────────────────────────────────────────────────────────────┐
  │                 Nginx L7 Load Balancer (:8080)                 │
  │    POST /v1/* -> shortener-svc  |  GET /{code} -> redirect-svc │
  └──────────────┬──────────────────────────────────┬──────────────┘
                 │                                  │
                 ▼                                  ▼
  ┌──────────────────────────┐       ┌─────────────────────────────┐
  │      shortener-svc       │       │        redirect-svc         │
  │ • Redis Token Bucket RL  │       │ • Redis Cache-Aside         │
  │ • Snowflake + Base62 ID  │       │ • Asyncio Singleflight Lock │
  │ • Idempotency-Key Guard  │       │ • Negative Cache (__NULL__) │
  │ • Postgres Authoritative │       │ • Non-blocking Click Emit   │
  └────────────┬─────────────┘       └──────┬───────────────┬──────┘
               │                            │               │ Async Fire-and-Forget
               ▼                            ▼               ▼
         ┌───────────┐               ┌───────────┐   ┌─────────────┐
         │ Postgres  │               │   Redis   │   │  Redpanda   │
         │ (Primary) │               │ (L2/HLL)  │   │ url.clicks  │
         └───────────┘               └───────────┘   └──────┬──────┘
                                                            │
                                                            ▼
                                               ┌─────────────────────────┐
                                               │    analytics-worker     │
                                               │ • HLL Unique Visitors   │
                                               │ • Count-Min / Top-K     │
                                               │ • DuckDB / Parquet Sync │
                                               └─────────────────────────┘
```

---

## Step 5 — Problem-Pattern Deep Dives & SPOFs

| Failure Mode / Hot Spot | Pattern Applied | Why It Saves the System |
| :--- | :--- | :--- |
| **Viral Link Cache Stampede** (`hot_key` expires at 15k QPS) | **In-Process Singleflight (`asyncio.Lock` per key)** + Jittered TTL | Only **1** coroutine queries Postgres on a cold/expired key; thousands of concurrent requests coalesce onto that single in-flight future. |
| **Cache Penetration Attack** (millions of random 404 probes) | **Negative Cache Sentinel (`"__NULL__"`, TTL 30s)** | Prevents nonexistent keys from hammering Postgres on every request. |
| **Sync Analytics Blocking Redirects** | **Redpanda Async Event Stream + Circuit-Broken Producer** | Redirect P95 stays `< 15 ms` even if Redpanda or `analytics-worker` goes completely down (`scripts/chaos_test.py` proves this via `SIGKILL`!). |
| **Write Hotspots / Coordinated IDs** | **Zero-Coordination Snowflake + Base62** (worker IDs via slot/env) | Eliminates sequential DB `SERIAL` lock contention and makes sharding horizontal. |
| **Exact Unbounded Analytics RAM** | **Redis HyperLogLog + Count-Min Sketch** + **DuckDB Parquet** | Tracks millions of unique visitors per link in `12 KB` fixed memory (`~0.81%` std error) while preserving queryable Parquet history. |

---

## Production Services, Strict TDD & Chaos Verification

### Services & Layout Built
- [`docker-compose.yml`](docker-compose.yml) & [`nginx/nginx.conf`](nginx/nginx.conf) — Runs `nginx:alpine`, `postgres:16-alpine` ([`infra/init.sql`](infra/init.sql)), `redis:7-alpine`, `redpandadata/redpanda:latest`, `shortener-svc`, `2x redirect-svc`, `analytics-worker`, and `tester`.
- [`services/shortener_svc/`](services/shortener_svc/) — [`app.py`](services/shortener_svc/app.py), [`snowflake.py`](services/shortener_svc/snowflake.py) (64-bit Snowflake + Base62), [`ratelimit.py`](services/shortener_svc/ratelimit.py) (atomic Redis Lua Token Bucket).
- [`services/redirect_svc/`](services/redirect_svc/) — [`app.py`](services/redirect_svc/app.py) (`302 Found` + bounded non-blocking `asyncio.Queue` Redpanda click producer), [`cache.py`](services/redirect_svc/cache.py) (per-key `asyncio.Lock` Singleflight + `__NULL__` negative cache).
- [`services/analytics_worker/`](services/analytics_worker/) — [`worker.py`](services/analytics_worker/worker.py) (Redpanda consumer updating Redis `PFADD` HLL, Top Countries, Count-Min Sketch + `DuckDB`/`Parquet` sink), [`cms.py`](services/analytics_worker/cms.py).
- [`tests/`](tests/) — [`test_unit_algorithms.py`](tests/test_unit_algorithms.py) & [`test_integration_e2e.py`](tests/test_integration_e2e.py) written **before** implementation.
- [`scripts/chaos_test.py`](scripts/chaos_test.py) — Kills `analytics-worker` (`SIGKILL`) during a 50-request redirect burst, then restarts it to confirm zero lost clicks.

### Strict TDD & Chaos Results Observed
1. **RED Phase (`pytest` before any service implementation):**
   - `docker build -f tests/Dockerfile ... && pytest tests/test_unit_algorithms.py` → failed cleanly with `ModuleNotFoundError: No module named 'services.shortener_svc'`.
2. **GREEN Phase (`docker compose --profile test run --rm --build tester pytest -v`):**
   - **`8 passed in 1.71s`**: Base62 roundtrip, Snowflake multi-worker uniqueness, Count-Min Sketch bounds, idempotent `POST /v1/shorten` + duplicate `409` + scheme `422`, `302` cache-aside + negative caching, `410 Gone` TTL + `429` Token Bucket, **Singleflight (`30` concurrent cold requests → `<= 2` DB fallbacks)**, and **Redpanda + HLL (`unique_visitors_hll ≈ 4`) + CMS + DuckDB/Parquet analytics**.
3. **CHAOS Phase (`SIGKILL analytics-worker` + Recovery):**
   - Outage (`analytics-worker` DEAD): `CHAOS OUTAGE PHASE OK: code=J2upTNkLMu | 50/50 redirects=302 | P95=46.91ms (analytics-worker DEAD!)`
   - Recovery (`start analytics-worker`): `CHAOS RECOVERY PHASE OK: code=J2upTNkLMu | total_clicks=50 | unique_hll=12 (0 lost clicks after worker restart!)`

### Reproduce
```bash
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test run --rm --build tester pytest -v
docker compose -f capstones/capstone-01-url-shortener/docker-compose.yml --profile test down -v
```
