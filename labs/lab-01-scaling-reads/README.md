# Lab 1 — Pattern: Scaling Reads

## 1. The Problem & Trigger
A read-heavy service (100:1 read:write) starts on **1 app server + 1 Postgres primary**. As traffic scales, four things break it:
1. **Unindexed queries** force $O(N)$ full-table scans that burn DB CPU.
2. **Static/public responses** hit app servers repeatedly instead of an edge/CDN layer.
3. **A single DB node** saturates on read connections/IOPS.
4. **Cache Stampede (Thundering Herd):** When a viral key's cache TTL expires, 100+ concurrent requests miss simultaneously and slam the DB with identical queries.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* `GET /items/{id}` — Fetch item details (hot single-record read path).
* `GET /items?category=X&limit=10` — Filtered & sorted catalog read (indexed vs. unindexed comparison).
* `POST /items` & `PUT /items/{id}` — Create/update item with cache invalidation + read-your-own-writes support.
* `GET /static/banner` — Public cacheable asset served via Edge/CDN cache headers (`Cache-Control`, `ETag`).

### Non-Functional Requirements (NFRs)
* **Workload:** 100:1 Read:Write ratio.
* **Latency SLOs (p95):** Edge/CDN hit `< 5 ms`, L1/L2 Cache hit `< 5 ms`, Indexed DB read `< 20 ms`.
* **Consistency (PACELC):** Eventual consistency (`50–200 ms` replica lag) is acceptable for general reads, **except** a writer must immediately see their own write (**Read-Your-Own-Writes**).
* **Availability:** Stateless app nodes behind L7 health checks; losing 1 app node or Redis restart must not cause downtime.

---

## 3. Capacity Estimation (Back-of-the-Envelope)
Assuming **10M DAU**, 20 reads/user/day, 0.2 writes/user/day, 2 KB read payload, 1 KB row size:
* **Read QPS:** $200\text{M} / 86{,}400 \approx 2{,}315\text{ avg QPS}$ → **~6,950 peak QPS** ($3\times$). *(At 100M DAU: ~70k peak QPS).*
* **Write QPS:** $2\text{M} / 86{,}400 \approx 23\text{ avg QPS}$ → **~70 peak QPS** (1 Postgres primary handles this comfortably).
* **Peak Egress Bandwidth:** $6{,}944 \times 2\text{ KB} \times 8 \approx 111\text{ Mbps}$ (much higher when serving media/images, where CDN offloads 90%+).
* **80/20 Cache RAM:** If 1M catalog items exist at 1 KB each, 20% hot working set = **~200 MB** (fits easily in one Redis node; at 200M daily reads of 2 KB unique payloads, 20% = ~80 GB Redis cluster).

---

## 4. Data Model & Indexing
* **Postgres Table (`items`):**
  * `id BIGINT PK`, `category VARCHAR(64)`, `popularity INT`, `title TEXT`, `updated_at TIMESTAMPTZ`, `version INT`.
* **Composite B-Tree Index:** `CREATE INDEX idx_items_cat_pop ON items(category, popularity DESC);`
  * Avoids both the full-table scan and the in-memory `Sort` node when fetching top items per category.
* **Cache Keys:**
  * Redis (L2): `item:{id}` → JSON payload, `TTL = 30s + random_jitter(0..10s)`.
  * App In-Memory LRU (L1): `item:{id}` → short `TTL = 3s` (absorbs extreme hot-key bursts without network hops).

---

## 5. Architecture (Dockerized Open-Source Stack)
```text
                         [ Client / Load & Chaos Runner ]
                                        │
                                        ▼
                   [ Nginx L7 Reverse Proxy & Edge Cache ]
                     ├── /static/*  ──► Edge Cache Hit (no app hop)
                     └── /items*    ──► Round-Robin / Health Checks
                                  ┌─────┴─────┐
                                  ▼           ▼
                           [ App Node 1 ] [ App Node 2 ]   (L1 LRU + Singleflight)
                                  │     ╲     ╱     │
                    ┌─────────────┘      ╲   ╱      └─────────────┐
                    ▼                     ▼ ▼                     ▼
          [ Redis (L2 Cache) ]    [ Postgres Primary ] ──(lag)──► [ Postgres Replica ]
                                   (Writes + RYOW)               (Normal DB Reads)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Nginx (L7) vs. L4 Load Balancer** | Inspects HTTP paths/headers so `/static/*` caches at the edge, `/health/ready` drops dead backends, and sticky/RYOW headers work. | Slightly higher CPU/memory than L4 packet forwarding. |
| **Composite Index `(category, popularity DESC)`** | Turns $O(N)$ table scan + sort into $O(\log N)$ index scan. | **Write amplification** & extra RAM/disk per insert (worth it at 100:1 read:write). |
| **Cache-Aside + L1/L2** vs. Write-Through | Only requested hot keys enter Redis; L1 absorbs micro-bursts in `<0.1ms`; system survives Redis flush. | Cache miss penalty on cold keys; short L1 TTL (`3s`) trades brief staleness for speed. |
| **Singleflight + Jittered TTL** | Coalesces 100 concurrent misses for the same expired key into **1 DB query**; jitter prevents synchronized expiry spikes. | Requests sharing a singleflight wait on the leader coroutine (bounded by timeout). |
| **Primary vs. Replica Routing (RYOW)** | Offloads 99% of DB reads to replicas while routing a writer's immediate read (`?consistency=strong` / session token) to Primary. | Replica lag causes eventual consistency for other users; adding replicas increases replication bandwidth. |

---

## 7. Implementation & How to Run
* **Stack:** `nginx:alpine` (L7 proxy + edge cache), `2x FastAPI` (`src/app.py`, `src/cache.py`), `redis:7-alpine` (L2 cache), `postgres:16-alpine` Primary + Streaming Read Replica (`recovery_min_apply_delay = 400ms`, seeded with `100,000` rows).
```bash
docker compose -f labs/lab-01-scaling-reads/docker-compose.yml up -d --build
.venv/bin/python labs/lab-01-scaling-reads/run_demo.py
docker compose -f labs/lab-01-scaling-reads/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
Running `.venv/bin/python labs/lab-01-scaling-reads/run_demo.py`:
```text
[1] EDGE CDN CACHE + L7 ROUND-ROBIN LOAD BALANCING
  /static/banner call 1 -> X-Edge-Cache=EXPIRED (app=172.22.0.5:8000)
  /static/banner call 2 -> X-Edge-Cache=HIT (app=None)
  /static/banner call 3 -> X-Edge-Cache=HIT (app=None)
  /health/live L7 Round-Robin -> ['app-2', 'app-1', 'app-2', 'app-1']

[2] DB INDEXING: FULL TABLE SCAN VS COMPOSITE B-TREE INDEX (100k ROWS)
  indexed=false -> plan=Limit -> Sort -> Seq Scan | db_exec=8.3 ms
  indexed=true  -> plan=Limit -> Index Scan | db_exec=0.06 ms

[3] REPLICATION LAG (300ms) VS READ-YOUR-OWN-WRITES (RYOW)
  Wrote to Primary -> version=4 title=Updated-1797159453
  Immediate Replica Read -> source=postgres-replica title=Updated-1797159394 (STALE!)
  Immediate RYOW Read    -> source=postgres-primary title=Updated-1797159453 (FRESH!)

[4] BREAK IT: 80-CONCURRENCY CACHE STAMPEDE (NAIVE VS SINGLEFLIGHT + L1/L2)
  mode=naive | wall=  49.5 ms | total_db_reads=40 | coalesced= 0 | sources={'postgres-replica': 40, 'redis-l2': 40}
  mode=safe  | wall=  41.5 ms | total_db_reads= 2 | coalesced=38 | sources={'postgres-replica': 2, 'singleflight-coalesced': 38, 'l1-memory': 40}
```

### Key Takeaways From What We Observed
1. **Indexing:** Dropping the index forced Postgres into `Seq Scan -> Sort` (`8.3 ms`), whereas the composite `(category, popularity DESC)` index used an `Index Scan` (`0.06 ms` — **~138x faster** on 100k rows, and the gap grows dramatically at 10M+ rows).
2. **Replication Lag:** Physical WAL streaming replication with `400ms` apply delay immediately surfaced a stale read on the replica right after committing to Primary; routing the writer's read (`consistency=strong`) to Primary fixed RYOW without slowing down other users.
3. **Cache Stampede:** Under 80 concurrent requests for a cold key, naive Cache-Aside hit Postgres **40 times** simultaneously. With **L1 LRU + Singleflight**, DB hits dropped to **2** (1 per app container!).

---

## 9. Interview Debrief
* **When to Use:** Any read-heavy workload ($\ge 10:1$ read:write), catalogs, user profiles, feeds, URL shorteners.
* **Real-World Equivalents:** Cloudflare/CloudFront (CDN), Envoy/Nginx/ALB (L7 LB), Memcached/Redis (L2), Guava/Caffeine/in-proc LRU (L1), Postgres/MySQL Read Replicas.
* **Common Interview Trap Questions:**
  1. *"Why did Singleflight still make 2 DB queries across 2 app servers?"* → In-process Singleflight only coalesces per node. To drop $2 \to 1$ globally, pair it with **Consistent Hashing** at the L7 router (Lab 2) or a short **Redis distributed mutex** (`SET key NX PX 500`).
  2. *"What if a malicious user requests millions of non-existent IDs (`GET /items/999999999`)?"* → **Cache Penetration**: cache negative/null sentinel values with a short TTL (`60s`) or place a **Bloom Filter** (Lab 5) in front of the cache.
  3. *"How do you avoid stale reads for ALL requests of a user for 1 second after they edit their profile?"* → Store a short-lived `last_write_ts` cookie/token or LSN watermark; if `now - last_write_ts < max_replica_lag`, route reads to Primary.

