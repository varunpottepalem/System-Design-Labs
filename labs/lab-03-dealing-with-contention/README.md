# Lab 3 — Pattern: Dealing with Contention

## 1. The Problem & Trigger
When multiple concurrent users or retries mutate the **same scarce resource** (the last concert seat, last flash-sale GPU, or a wallet balance), naive read-modify-write code fails in four classic ways:
1. **Lost Update / Double-Booking Race:** Two workers both read `available_seats = 1`, both pass `if seats >= 1`, and both sell the same seat (**oversell**).
2. **Stuck Inventory:** A user selects a seat and walks away without paying—locking that seat forever unless there's an automatic expiration.
3. **Zombie Writer Under Distributed Locks:** Worker A acquires a Redis lock (`TTL=1s`), stalls in a 1.5s GC pause, the lock expires, Worker B acquires it, and then Worker A wakes up and corrupts state unless **Fencing Tokens** are checked.
4. **Duplicate Charges on Client Retries:** A mobile client times out after the server already charged `$50` and retries the exact same `POST /checkout` request.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* `POST /seats/{id}/hold` — Temporarily hold a seat with a TTL (e.g., 10s in lab / 10m in prod) using contention-safe locking.
* `POST /seats/{id}/confirm` — Confirm purchase (validating hold ownership + **Idempotency-Key** so retries return the original receipt without double-charging).
* `POST /wallets/{id}/debit` — Compare **Naive**, **Pessimistic (`FOR UPDATE`)**, **Optimistic (CAS `version`)**, and **SERIALIZABLE** isolation under 50-worker concurrency.
* `Distributed Lock + Fencing Token` — Acquire lease in Redis with monotonically increasing token; storage rejects stale tokens.

### Non-Functional Requirements (NFRs)
* **Strict Correctness (Zero Oversell / Zero Double-Spend):** Strong consistency (**CP**) on inventory/balance mutations (`available >= 0` invariant must never break).
* **Latency SLOs:** Contention-free hold `< 20 ms` p95; graceful conflict handling (`409 Conflict` or bounded retry with jitter) under high contention.
* **Liveness:** Abandoned holds automatically release back to inventory when TTL expires.

---

## 3. Capacity Estimation (Ticketmaster / Flash-Sale Scale)
* **Peak Event (1M concurrent fans fighting for 20,000 seats):**
  * Seat map reads: ~50k–100k QPS (served via **Lab 1** cache/CDN).
  * Hold/Checkout writes: ~5k–10k QPS concentrated on popular sections (high contention on a small number of rows!).
  * **Storage:** `20,000` seats $\times$ `500 B` $\approx 10\text{ MB}$ per venue (fits easily in a single Postgres partition/Redis instance—the bottleneck is **lock contention**, not storage size!).

---

## 4. Data Model & Isolation Layout
* **Postgres `inventory` table:**
  * `id INT PK`, `stock INT NOT NULL CHECK (stock >= 0)`, `version INT NOT NULL DEFAULT 1`, `fencing_token BIGINT NOT NULL DEFAULT 0`.
* **Postgres `seat_holds` table (TTL Hold State Machine):**
  * `seat_id INT PK`, `status VARCHAR(16)` (`AVAILABLE | HELD | SOLD`), `hold_owner TEXT`, `hold_expires_at TIMESTAMPTZ`, `version INT NOT NULL DEFAULT 1`.
* **Postgres `idempotency_keys` table:**
  * `idem_key TEXT PK`, `request_hash TEXT`, `response_json JSONB`, `created_at TIMESTAMPTZ`.

---

## 5. Architecture
```text
  [50 Concurrent Clients + Retries]
                 │
                 ├──► (1) Idempotency Gate (Postgres / Redis) -> replay cached receipt on retry
                 │
                 ├──► (2) Concurrency Control Strategy:
                 │      ├─ Pessimistic: BEGIN -> SELECT ... FOR UPDATE -> UPDATE -> COMMIT
                 │      ├─ Optimistic : UPDATE ... SET stock=stock-1, version=version+1 WHERE version=$v
                 │      └─ TTL Hold   : UPDATE seat_holds SET status='HELD', expires_at=NOW()+TTL
                 │                       WHERE seat_id=$id AND (status='AVAILABLE' OR expires_at < NOW())
                 │
                 └──► (3) Redis Distributed Lock + Monotonic Fencing Token
                        └─► DB rejects writes if token < row.fencing_token (blocks zombie writers!)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Optimistic CAS (`WHERE version = v`)** vs. Pessimistic Lock | Zero DB lock holding while validating/computing; great for low-to-medium contention. | Under extreme hot-item contention (1,000 workers on 1 seat), retry storms waste CPU → **Pessimistic (`FOR UPDATE`)** or queue serialization wins. |
| **Pessimistic (`SELECT ... FOR UPDATE`)** | Serializes writers cleanly at the DB row without client retry storms. | Holds DB row locks across transaction duration (risks connection-pool exhaustion & deadlocks if lock ordering varies). |
| **DB `expires_at < NOW()` TTL Holds** | Lazy expiration requires **no background cron** to make expired seats immediately bookable again! | Still want periodic cleanup for abandoned rows; requires synchronized DB clock (`NOW()`). |
| **Redis Lock + Fencing Token** vs. Plain `SET NX EX` | Plain Redis locks fail silently during GC pauses/network partitions; fencing tokens let storage reject stale zombie writes. | Requires storage layer to store & compare monotonic `fencing_token`. |
| **Idempotency Keys** | Guarantees `at-most-once` side effects even when clients retry over flaky networks. | Extra storage/lookup on every mutating request; must enforce `request_hash` match to catch buggy key reuse. |

---

## 7. Implementation & How to Run
* **Stack:** `postgres:16-alpine` (with `inventory`, `seat_holds`, `idempotency_keys`), `redis:7-alpine` (leases + monotonic fencing counter), Python runner (`src/booking.py`, `src/dist_lock.py`).
```bash
docker compose -f labs/lab-03-dealing-with-contention/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-03-dealing-with-contention/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] BREAK IT: 30 CONCURRENT WORKERS FIGHTING FOR LAST 1 TICKET (stock=1)
  Naive (no lock)      -> winners= 6 | final_stock= 0 | OVERSOLD=True
  Optimistic CAS       -> winners= 1 | final_stock= 0 | cas_retries=0
  Pessimistic FOR UPD  -> winners= 1 | final_stock= 0 | cas_retries=0
  SERIALIZABLE Isol.   -> winners= 1 | final_stock= 0 | 40001_retries=3

[2] TTL RESERVATION HOLDS & IDEMPOTENCY KEYS
  Alice holds Seat 101 (TTL=0.6s) -> True | Bob immediate attempt -> False (blocked)
  After 0.75s TTL expiry, Bob acquires hold -> True
  Confirm #1 (new)       -> {'status': '200_SOLD', 'seat_id': 101, 'owner': 'bob', 'version': 4, 'replayed': False}
  Confirm #2 (retry)     -> {'owner': 'bob', 'status': '200_SOLD', 'seat_id': 101, 'version': 4, 'replayed': True}
  Confirm #3 (bad reuse) -> {'status': '422_KEY_PAYLOAD_MISMATCH', 'replayed': False}

[3] BREAK IT: GC-STALLED ZOMBIE WRITER ON REDIS LOCK -> BLOCKED BY FENCING TOKEN
  Worker A acquires lock (TTL=400ms, fence_token=1) -> stalls 550ms (GC pause)...
  Worker B acquires lock (fence_token=2) -> DB write accepted=True
  Zombie Worker A wakes up (stale token=1) -> DB write accepted=False (BLOCKED!)
  Without fencing check -> Zombie Worker A overwrites DB accepted=True (CORRUPTED!)
```

### Key Takeaways From What We Observed
1. **Naive Race Condition:** 30 concurrent workers reading `stock=1` under Postgres `READ COMMITTED` resulted in **6 buyers** purchasing the same single ticket!
2. **Optimistic vs. Pessimistic vs. Serializable:** All three guaranteed `winners=1`. Under `SERIALIZABLE`, Postgres aborted conflicting concurrent transactions with SQLSTATE `40001` (`40001_retries=3`), forcing explicit retry loops in the app.
3. **TTL Hold + Idempotency:** Checking `hold_expires_at < NOW()` inside the atomic `UPDATE` immediately freed abandoned inventory without a cron sweeper, and storing `(idem_key, request_hash, response_json)` stopped both duplicate charges and key-reuse bugs.
4. **Fencing Tokens:** Without storage-side `fencing_token < new_token`, a Redis distributed lock failed silently when Worker A paused past TTL (`400ms`). With fencing tokens, Postgres rejected Zombie Worker A cleanly.

---

## 9. Interview Debrief
* **When to Use:** Ticketmaster/Airbnb bookings, flash-sale inventory, double-entry payments/wallets, auction bidding.
* **Real-World Equivalents:** Postgres `SELECT ... FOR UPDATE` / `SERIALIZABLE` SSI, DynamoDB Conditional Writes (`ConditionExpression`), Redis Lua + etcd/ZooKeeper leases with `mod_revision` fencing, Stripe `Idempotency-Key` header.
* **Common Interview Trap Questions:**
  1. *"What happens if 100,000 users try to book the exact same Taylor Swift seat via Optimistic CAS?"* → 99,999 fail and retry in a storm (**livelock / CPU burn**). Switch to **Pessimistic row locking**, **Redis atomic Lua decrement**, or a **Virtual Waiting Room + Single-Partition Queue** (serializing requests).
  2. *"Why isn't `SET lock_key val NX PX 5000` (or even Redlock) sufficient for correctness?"* → A process can pause (GC, OS preemption, network delay) after acquiring the lock and wake up after TTL expiry. Only **Fencing Tokens** verified by the target storage engine guarantee mutual exclusion.
  3. *"What if a user retries `POST /checkout` while the FIRST request is still in-flight?"* → Insert the `idem_key` with state `IN_PROGRESS` first (via unique constraint); return `409 Conflict / Retry-After` to the overlapping retry until the first completes.

