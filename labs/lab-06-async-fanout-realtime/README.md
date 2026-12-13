# Lab 6 — Pattern: Async Jobs, Fan-Out & Real-Time Transport

## 1. The Problem & Trigger
Modern apps break synchronously in three places:
1. **Long-Running Jobs Block HTTP Threads:** Exporting a 50k-row PDF/CSV or sending 1,000 emails inside an HTTP request hits 30s timeouts and exhausts worker pools; failed jobs without a **DLQ** silently vanish or block the queue forever ("poison pills").
2. **Celebrity Fan-Out Explosion:** Pushing a new post to every follower's feed cache (**Fan-out-on-Write**) is fast for normal users (500 followers), but when a celebrity with 10M followers posts, 10M cache writes stall every other user's feed (**celebrity write amplification**).
3. **Inefficient Real-Time Polling:** Naive short polling (`GET /updates` every 1s) wastes 99% of requests on empty responses; apps need **Long Polling**, **Server-Sent Events (SSE)**, or **WebSockets + Pub/Sub**.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Async Job Queue:** `POST /jobs` returns `202 Accepted` with `job_id` immediately; workers process via **Redpanda** with **Exponential Backoff + Jitter** and route failing poison pills to a **Dead Letter Queue (DLQ)**. Clients get results via **Status Polling (`GET /jobs/{id}`)** or **Webhook callback**.
* **Hybrid Social Feed Fan-Out:** Compare **Fan-out-on-Write**, **Fan-out-on-Read**, and **Hybrid** (push to normal users' timelines; pull celebrity posts at read time and merge).
* **Real-Time Transport:** Serve live notifications/updates over **Long Polling**, **SSE (`/events/stream`)**, and **WebSockets (`/ws/{user_id}`)** backed by **Redis Pub/Sub** across stateless app servers.

### Non-Functional Requirements (NFRs)
* **API Responsiveness:** Job submission `< 20 ms` p95 (`202 Accepted`).
* **Delivery Semantics:** At-least-once job execution with idempotent job handling; bounded max retries (`3`) before DLQ quarantine.
* **Connection Scaling:** Pub/Sub decouples which WebSocket/SSE server holds a user's TCP socket from which worker generates the event.

---

## 3. Capacity Estimation (Twitter / Notification Scale)
* **Celebrity Fan-Out Math (100M DAU, 1 celebrity with 20M followers posts):**
  * Pure Fan-out-on-Write: `20M` Redis `LPUSH` ops per tweet (`~400s` at 50k ops/s → minutes of lag!).
  * Hybrid (celebrity threshold = `10,000` followers): `0` fan-out writes on celebrity tweet; readers merge `1` precomputed timeline + `<=5` followed celebrities at read time (`< 5 ms`).
* **WebSocket Connection RAM:** `1M` concurrent connections $\times$ `~20 KB` socket/app buffer $\approx 20\text{ GB}$ RAM → fits across ~10–20 stateful WebSocket gateway nodes behind L7 routing + Redis Pub/Sub.

---

## 4. Data Model
* **Job Record (Redis / Memory):** `job_id`, `payload`, `status` (`QUEUED | RUNNING | RETRYING | COMPLETED | DLQ`), `attempts`, `webhook_url`, `result`.
* **Feed Storage (Redis):**
  * `timeline:{user_id}` (Redis List of post IDs from non-celebrity followees).
  * `posts:{author_id}` (Author's own posts — pulled at read time only for followed celebrities).

---

## 5. Architecture
```text
  [1] ASYNC JOBS + WEBHOOKS:
      Client ──POST /jobs──► [API: 202] ──► [Redpanda jobs] ──► [Workers (Backoff+Jitter)] ──► Webhook / Status
                                                                       └──(max retries)──► [Redpanda DLQ]
  [2] HYBRID FAN-OUT + REAL-TIME PUSH:
      Post ──► (<10k followers) ──► Fan-out-on-Write (Redis timeline:{follower})
           └── (>=10k followers) ─► Stored only on author; merged at read time (Hybrid!)
                                       │
                                       ▼ (live notify)
                                [Redis Pub/Sub] ──► [SSE / WebSocket / Long-Poll Clients]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Exponential Backoff + Jitter + DLQ** | Prevents retry storms when a dependency blips; isolates poison pills so healthy jobs keep flowing. | Poison-pill jobs require manual/automated DLQ replay tooling. |
| **Webhooks vs. Status Polling** | Webhooks eliminate wasted polling traffic for long jobs. | Client must expose an endpoint & handle webhook retries/HMAC verification; polling is simpler for browser clients. |
| **Hybrid Fan-Out** vs. Pure Push/Pull | Gives `<5ms` precomputed reads for 99% of users while avoiding 10M-write storms for celebrities. | Slightly more complex read path (merge timeline + celebrity posts) and dynamic threshold handling when a user crosses 10k followers. |
| **SSE vs. WebSockets vs. Long Polling** | **SSE** is lightweight HTTP/1.1–2 server→client push (auto-reconnects); **WebSockets** give full-duplex binary/text; **Long Polling** works behind strict proxies. | WebSockets & SSE hold long-lived TCP connections (sticky LB / high FD & RAM usage + Pub/Sub backplane required). |

---

## 7. Implementation & How to Run
* **Stack:** `redpandadata/redpanda:latest` (`async-jobs` + `async-jobs-dlq`), `redis:7-alpine` (job state, timelines, Pub/Sub), FastAPI transport/feed server + worker (`src/app.py`, `src/worker.py`).
```bash
docker compose -f labs/lab-06-async-fanout-realtime/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-06-async-fanout-realtime/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] ASYNC JOBS: BACKOFF+JITTER RETRIES, POISON-PILL DLQ, POLLING & WEBHOOKS
  Submitted flaky=5f0a726156 (202) & poison=ee9302c1dd (202)
  Polling flaky job  -> status=COMPLETED attempts=3 (recovered!)
  Webhook received   -> count=1 job=5f0a726156
  Polling poison job -> status=DLQ attempts=3 | Redpanda DLQ=['ee9302c1dd']

[2] BREAK IT: PURE PUSH CELEBRITY FAN-OUT VS HYBRID CELEBRITY FAN-OUT
  Regular user (50 followers)       -> fanout-on-write | writes=50 | write=1.57 ms
  Celebrity PURE PUSH (3k followers)-> fanout-on-write | writes=3000 | write=48.24 ms
  Celebrity HYBRID (3k followers)   -> fanout-on-read (hybrid celebrity skip) | writes=0 | write=0.23 ms
  Reader feed merge (follower-0)    -> pushed=2 + celeb_pulled=2 | read=0.32 ms

[3] REAL-TIME TRANSPORT: LONG POLLING vs SSE vs WEBSOCKETS + REDIS PUB/SUB
  WebSocket received: Order #777 shipped!
  SSE received      : Order #777 shipped!
  LongPoll received : Order #777 shipped!
```

### Key Takeaways From What We Observed
1. **Backoff + Jitter + DLQ:** Transient failures recovered cleanly on attempt 3 and fired the webhook callback, while poison pills moved to `async-jobs-dlq` after 3 attempts without stalling the worker pool.
2. **Hybrid Fan-Out:** Skipping push-fanout for celebrities (`>= threshold`) cut write latency **209x** (`48.24 ms -> 0.23 ms` even at just 3k followers—at 20M followers it avoids minutes of backlog) while reader merge stayed `< 0.4 ms`.
3. **Real-Time Backplane:** Redis Pub/Sub bridged backend events seamlessly to **WebSocket**, **SSE**, and **Long-Polling** clients simultaneously.

---

## 9. Interview Debrief
* **When to Use:** Email/PDF/transcoding jobs, Twitter/Instagram home timelines, WhatsApp/Slack/live sports tickers, webhook delivery platforms.
* **Real-World Equivalents:** Celery / Sidekiq / SQS + DLQ, Redis Pub/Sub + Socket.IO / Centrifugo, Twitter Home Mixer (Hybrid Fan-Out).
* **Common Interview Trap Questions:**
  1. *"What happens if 1 million WebSocket clients reconnect simultaneously after a server deploy?"* → **Thundering Herd on Reconnect**: use jittered exponential reconnect backoff in the client SDK and stagger graceful connection draining on deploy.
  2. *"How does a chat server know WHICH WebSocket gateway node holds User B's open socket?"* → Maintain a `user_id -> gateway_node_id` routing entry in Redis (or subscribe each gateway only to channels of users currently connected to that node via Redis Pub/Sub).
  3. *"What if a user becomes a celebrity gradually (9,999 → 10,001 followers)?"* → Promote them to `is_celebrity=true` and stop future fan-out writes; existing timeline entries naturally age out via `LTRIM` / TTL.

