# Lab 9 — Pattern: Multi-Step Durable Workflows (Transactional Outbox, Partitioned Log & Saga)

> **Phase 2 Production Standard:** Separate microservices, DB-per-service isolation, structured JSON logs with `X-Trace-Id`, health checks, and **Strict `Red → Green → Refactor` TDD**.

---

## 1. The Problem & Trigger
Once a monolith splits into `orders`, `inventory`, and `payments` with separate databases, distributed workflows break in two classic places:
1. **The Dual-Write Bug:** `orders` inserts an order row into `orders_db` and then tries to publish `OrderCreated` to Kafka/Redpanda. If the service crashes *between* DB commit and Kafka publish (or Kafka briefly blips), the order exists in Postgres forever while downstream `inventory` and `payments` never hear about it!
2. **Mid-Transaction Failures Across Services:** There is no cross-database `BEGIN ... COMMIT` (and 2PC blocks on coordinator/node outages). If `reserve_inventory` succeeds, then `charge_payment` fails (insufficient funds or card declined), inventory stays permanently locked unless a **Compensating Transaction** (`release_inventory` + `cancel_order`) runs reliably.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Orders Service + Transactional Outbox (`orders`):**
  * `POST /orders` atomically inserts into `orders` AND `outbox_events` inside **one local Postgres transaction**.
  * An **Outbox Relay Worker** polls/claims unpublished outbox rows (`FOR UPDATE SKIP LOCKED`), publishes to **Redpanda** (`order-events` topic, keyed by `order_id` for partition ordering), and marks `published_at`.
  * `POST /orders/{id}/cancel` compensates failed orders (`status = 'CANCELLED'`).
* **Inventory Service (`inventory`):**
  * `POST /inventory/reserve` (idempotent by `order_id`!) deducts stock safely (`CHECK stock >= 0`).
  * `POST /inventory/release` (compensating action, idempotent by `order_id`!) restores stock if payment fails.
* **Payments Service (`payments`):**
  * `POST /payments/charge` (idempotent by `order_id`!) charges user; rejects/fails cleanly when `amount_cents > balance` or `simulate_fail=True`.
* **Saga Orchestrator (`orchestrator`):**
  * Consumes `OrderCreated` from Redpanda (consumer group, partitioned log) and drives the durable state machine:
    `STARTED` → `RESERVE_INVENTORY` → `CHARGE_PAYMENT` → `COMPLETED` (or on payment failure: `COMPENSATE_INVENTORY` → `CANCEL_ORDER` → `FAILED_COMPENSATED`).
  * Persists Saga step state in its own `saga_db` so crashing & restarting the orchestrator resumes cleanly without double-charging or leaking inventory!

### Non-Functional Requirements (NFRs)
* **Zero Lost Events:** Even if Redpanda is stopped when `POST /orders` runs, the Outbox delivers `OrderCreated` once Redpanda recovers.
* **Idempotent Consumers & Steps:** Replaying any Redpanda message or retrying any Saga step produces the exact same final state (`stock` and `balance` stay exact).
* **Eventual Consistency:** Saga converges to either `(Order=CONFIRMED, Stock deducted, Payment charged)` OR `(Order=CANCELLED, Stock restored, Payment uncharged)`.

---

## 3. Capacity Estimation
* `1,000` checkouts/sec:
  * Each checkout creates `1` order row + `1` outbox row (~`500 B`) in `orders_db` + `~4` internal HTTP/event hops.
  * Outbox table stays tiny (`< 10k` unpublished rows) via `published_at` partial index + periodic archival/deletion (`DELETE WHERE published_at < NOW() - INTERVAL '7 days'`).

---

## 4. Data Model (Isolated DBs)
* **`orders_db`:** `orders(id PK, user_id, sku, qty, amount_cents, status, created_at)` + `outbox_events(id BIGSERIAL PK, aggregate_id, event_type, payload JSONB, published_at TIMESTAMPTZ NULL)`.
* **`inventory_db`:** `stock(sku PK, available INT CHECK (available >= 0))` + `reservations(order_id PK, sku, qty, status)` (`RESERVED | RELEASED`).
* **`payments_db`:** `accounts(user_id PK, balance_cents INT CHECK (balance_cents >= 0))` + `charges(order_id PK, user_id, amount_cents, status)` (`CHARGED`).
* **`saga_db`:** `saga_instances(order_id PK, state, sku, qty, user_id, amount_cents, updated_at)`.

---

## 5. Architecture
```text
  Client ──POST /orders──► [ Orders Service ]
                              └─► 1 SQL TX: INSERT orders + INSERT outbox_events
                                                    │ (Outbox Relay: FOR UPDATE SKIP LOCKED)
                                                    ▼
                                          [ Redpanda: order-events ]
                                                    │ (Consumer Group)
                                                    ▼
                                     [ Saga Orchestrator (saga_db) ]
                                       ├──(1) POST /inventory/reserve  ──► [ Inventory ]
                                       ├──(2) POST /payments/charge    ──► [ Payments ]
                                       └──(if step 2 fails!)
                                           ├─ POST /inventory/release  ──► [ Inventory ]
                                           └─ POST /orders/{id}/cancel ──► [ Orders ]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Transactional Outbox** vs. Dual-Write | Uses Postgres ACID to tie business state + event emission atomically; zero lost events if broker is down. | Adds polling latency (`~100ms`) or requires Debezium WAL CDC for lower lag; delivery is **at-least-once** (consumers must be idempotent). |
| **Orchestration Saga** vs. Choreography | Centralizes workflow state & compensations in one readable state machine (`saga_db`), avoiding cyclic event spaghetti. | Orchestrator is an extra component to scale/monitor (vs. Choreography where services just react to events). |
| **Idempotent Endpoints (`order_id PK`)** | Makes retries, crash-recovery, and at-least-once Redpanda redelivery 100% safe against double-reserve / double-charge. | Every mutating service must store a deduplication/ledger record keyed by `order_id`. |
| **Saga** vs. **2PC (Two-Phase Commit)** | No cross-service distributed locks held while waiting on slow external payment gateways; high availability. | System is **eventually consistent** (`PENDING` order briefly visible before `CONFIRMED`/`CANCELLED` — requires UX handling & isolation countermeasures). |

---

## 7. Strict TDD Execution & How to Run
```bash
# 1. Start isolated services + Redpanda + Postgres (4 isolated DBs)
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml up -d --build orders inventory payments orchestrator

# 2. Run strict TDD pytest suite
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml --profile test run --rm --build tester pytest -v

# 3. Break It: Stop Redpanda mid-checkout, create order, restart Redpanda -> Outbox recovers!
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml stop redpanda
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_outbox.py --phase create
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml start redpanda
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_outbox.py --phase verify --order-id <ORDER_ID>

# 4. Tear down cleanly
docker compose -f labs/lab-09-durable-workflows-saga/docker-compose.yml down -v
```

---

## 8. Observed Results (TDD `RED -> GREEN` & Outbox Outage Chaos)
* **TDD RED (Stubs before implementation):** `3 failed in 0.14s`.
* **TDD GREEN (After implementing `orders`, `inventory`, `payments`, `orchestrator`):**
```text
tests/test_outbox_and_saga.py::test_happy_path_outbox_and_saga_completes PASSED [ 33%]
tests/test_outbox_and_saga.py::test_compensation_saga_rolls_back_on_payment_failure PASSED [ 66%]
tests/test_outbox_and_saga.py::test_idempotent_reserve_release_and_charge_on_replay PASSED [100%]
============================== 3 passed in 1.53s ===============================
```
* **Broker Outage Chaos (`redpanda` stopped mid-checkout):**
```text
While Redpanda stopped: order=ord-2ba3ed9c60 status=PENDING outbox_published_at=None
After Redpanda restarted: order=ord-2ba3ed9c60 status=CONFIRMED outbox_published_at=2026-12-13T11:33:08.336427+00:00 saga_state=COMPLETED
```

### Key Takeaways From What We Observed
1. **Zero Dual-Write Loss:** Stopping Redpanda did not drop or fail `POST /orders` — the order and `outbox_events` row committed atomically in `orders_db`, and once Redpanda restarted, `FOR UPDATE SKIP LOCKED` relayed the event and completed the Saga.
2. **Compensating Rollback:** When `u-broke` (`500 cents`) tried to buy `15,000 cents` of inventory, `inventory/reserve` succeeded first, `payments/charge` failed (`402`), and the Saga executed `inventory/release` + `orders/cancel`, leaving stock and balance exact.
3. **Replay Safety:** Re-running reserve, charge, and release 3x for the same `order_id` changed stock/balance only once.

---

## 9. Interview Debrief
* **When to Use:** E-commerce checkout, travel booking (flight + hotel + car), fintech transfers, any workflow spanning multiple service DBs.
* **Real-World Equivalents:** Debezium WAL CDC + Kafka (Outbox), Temporal / AWS Step Functions / Conductor (Durable Saga Orchestrators).
* **Common Interview Trap Questions:**
  1. *"What if the Compensating Transaction (`inventory/release` or `refund`) itself fails temporarily?"* → Compensations are **pivot-after-failure ("semantic lock / retry until succeeded")** steps! A Saga must retry compensations with exponential backoff + DLQ/alerting—never silently drop a compensation.
  2. *"While a Saga is mid-flight (`INVENTORY_RESERVED`, waiting on payment), another user sees `status=PENDING` or `stock` already deducted—isn't that breaking isolation?"* → Yes (**lack of Isolation in Sagas**!). Mitigate with **Semantic Locks** (`status='PENDING_CONFIRMATION'`), **Pessimistic reservation views**, or **Commutative updates**.
  3. *"Why `FOR UPDATE SKIP LOCKED` in the Outbox relay?"* → Allows running multiple horizontal Outbox relay workers concurrently without two workers claiming and duplicating the same unpublished batch.

