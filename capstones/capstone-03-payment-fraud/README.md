# Capstone 3 (Contention + Microservices + Fraud ML) — Payment Ledger & Real-Time Fraud Platform

> **Status:** Complete & verified with **strict `Red -> Green -> Refactor` TDD**, 7-service Docker stack (`postgres`, `redis`, `redpanda`, `payment-gateway`, `outbox-relay`, `settlement-worker`, `nginx`), and `SIGKILL` chaos tests.
> **Combines Patterns:** Lab 0 (Contention Math) · Lab 3 (CAS / Optimistic Locking + Idempotency) · Lab 8 (API Gateway) · Lab 9 (Transactional Outbox + Saga) · Lab 10 (Circuit Breakers / Tracing) · Lab 13 (Stream Enrichment) · Lab 14 (Redis Online Feature Store) · Lab 16 (Shadow Fraud Model + Delayed Chargeback Join)

---

## Step 1 — Functional & Non-Functional Requirements (CAP / PACELC)

### Functional Requirements (FRs)
1. **`POST /v1/payments/transfer` (Idempotent Double-Entry Transfer + Inline Fraud Gate):**
   - Validates `Idempotency-Key`, computes real-time velocity features from **Redis Online Feature Store** (`txn_count_1m`, `amount_sum_5m`, `distinct_receivers`), scores via **Champion Fraud Classifier** + **Shadow Challenger** (shadow exceptions/high-latency NEVER block payments!), rejects high-risk `score >= 0.85` (`403 Fraud Blocked`), and executes an **atomic double-entry Debit + Credit** transfer (`balance >= amount`, `version` **CAS** optimistic lock + serialized retry) inside Postgres alongside a **Transactional Outbox** row.
2. **Multi-Step Cross-Wallet Settlement Saga + Compensation:**
   - Outbox relay publishes `payment.authorized` → `settlement-svc` settles external clearing (`200 OK` or simulated downstream failure) → if downstream fails, **compensating Saga** reverses the double-entry ledger cleanly without double-refunding.
3. **Delayed Chargeback Join + Online Fraud Update:**
   - Delayed chargebacks (`fraud.chargebacks` via Redpanda) join against logged inference predictions (`pred:{txn_id}` in Redis/Postgres) to run online SGD adaptation and emit drift/accuracy metrics without false-negative collapse.

### Non-Functional Requirements (NFRs) & CAP/PACELC
- **Strong Consistency (`CP` / `PC/EC`)** on ledger balances & idempotency (`SERIALIZABLE` / CAS `WHERE version = $v AND balance >= $amt` — **zero lost updates, zero negative balance** under 50+ concurrent hot-wallet drains!).
- **Strict Latency & Isolation:** Fraud scoring + ledger commit **P95 `< 45 ms`**; Shadow challenger runs asynchronously / timeout-bounded with `0` impact on transfer SLA.

---

## Step 2 — Back-of-the-Envelope Capacity Math

- **Throughput:** `5,000` TPS avg, `20,000` TPS peak transfers; **2× rows** in `ledger_entries` per transfer (`DEBIT` + `CREDIT`) + 1 `outbox_events` row.
- **Hot Account Contention:** Celebrity/merchant settlement accounts receive `500+` TPS concurrently — naive read-then-write loses money (`Lost Update`); optimistic CAS + bounded backoff or sharded sub-accounts preserves penny-exact conservation (`SUM(balances) == constant`).
- **Online Feature Store Memory (`50M` active wallets × 64 bytes velocity windows in Redis):** `~3.2 GB` RAM, `< 2 ms` P99 pipelined reads.

---

## Step 3 — API Contracts & Data Model (`Postgres` + `Redis` + `Redpanda`)

```sql
CREATE TABLE accounts (
    account_id  TEXT PRIMARY KEY,
    balance     BIGINT NOT NULL CHECK (balance >= 0), -- minor units (cents)
    version     BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE ledger_entries (
    entry_id    BIGSERIAL PRIMARY KEY,
    tx_id       TEXT NOT NULL,
    account_id  TEXT NOT NULL REFERENCES accounts(account_id),
    delta       BIGINT NOT NULL, -- negative for DEBIT, positive for CREDIT
    kind        TEXT NOT NULL,   -- 'TRANSFER' | 'COMPENSATION'
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE outbox_events (
    event_id    TEXT PRIMARY KEY,
    topic       TEXT NOT NULL,
    payload     JSONB NOT NULL,
    published   BOOLEAN NOT NULL DEFAULT FALSE
);
```

---

## Step 4 — Architecture Diagram

```text
  POST /v1/payments/transfer (Idempotency-Key)
       │
       ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │                       Payment API Gateway                           │
  │  1. Redis Feature Store: fetch velocity features (<2ms)             │
  │  2. Champion Fraud Model + Isolated Shadow Model (0 prod impact)    │
  └──────────────────────────┬──────────────────────────────────────────┘
                             │ Score < 0.85
                             ▼
  ┌─────────────────────────────────────────────────────────────────────┐
  │               Double-Entry Ledger Service (Postgres)                │
  │  Single ACID Tx: CAS Debit/Credit + ledger_entries + outbox_events  │
  └──────────────────────────┬──────────────────────────────────────────┘
                             │ Outbox Relay -> Redpanda (payment.authorized)
                             ▼
  ┌──────────────────────────┴──────────────────────────────────────────┐
  │   Settlement Worker & Compensating Saga   │  Delayed Chargeback ML  │
  │ • Downstream OK -> SETTLED                │ • Joins late labels     │
  │ • Downstream Fail -> Saga CREDIT Reversal │ • Online SGD Fraud Fit  │
  └───────────────────────────────────────────┴─────────────────────────┘
```

---

## Step 5 — Production Services, Strict TDD & Chaos Verification

### Services & Layout Built
- [`docker-compose.yml`](docker-compose.yml) & [`nginx/nginx.conf`](nginx/nginx.conf) — Orchestrates `postgres:16-alpine` ([`infra/init.sql`](infra/init.sql)), `redis:7-alpine`, `redpandadata/redpanda:latest`, `payment-gateway`, `outbox-relay`, `settlement-worker`, `nginx:alpine`, and `tester`.
- [`services/payment_gateway/`](services/payment_gateway/) — [`app.py`](services/payment_gateway/app.py) (idempotent CAS optimistic-locking double-entry ledger + `outbox_events` single-tx commit + Redis velocity feature store), [`fraud_ml.py`](services/payment_gateway/fraud_ml.py) (Champion scorer + exception-isolated Shadow challenger + Online SGD updater).
- [`services/outbox_relay/relay.py`](services/outbox_relay/relay.py) — Polls unpublished `outbox_events` (`FOR UPDATE SKIP LOCKED`) and publishes reliably to Redpanda.
- [`services/settlement_worker/worker.py`](services/settlement_worker/worker.py) — Idempotent Redpanda settlement + compensating Saga reversal on downstream clearing failure, plus delayed chargeback join updating online SGD weights.
- [`tests/`](tests/) — [`test_unit_ledger_fraud.py`](tests/test_unit_ledger_fraud.py) & [`test_integration_payments.py`](tests/test_integration_payments.py) written **before** implementation.
- [`scripts/chaos_test.py`](scripts/chaos_test.py) — Kills `outbox-relay` (`SIGKILL`) while 8 transfers commit in Postgres, restarts relay, and verifies zero lost events.

### Strict TDD & Chaos Results Observed
1. **RED Phase (`pytest` before service implementation):**
   - `docker build -f tests/Dockerfile ... && pytest tests/test_unit_ledger_fraud.py` → failed cleanly with `ModuleNotFoundError: No module named 'services.payment_gateway'`.
2. **GREEN Phase (`docker compose --profile test run --rm --build tester pytest -v`):**
   - **`4 passed in 1.40s`**: 50-way concurrent hot-wallet drain (`10 × 201`, `40 × 409`, exact `$10.00 -> $0.00 / $10.00` conservation), idempotent retry (`200`), downstream failure compensating Saga (`COMPENSATED` + balances restored), Redis velocity spike fraud block (`403`), Champion/Shadow isolation, and delayed chargeback SGD online weight lift.
3. **CHAOS Phase (`SIGKILL outbox-relay` + Recovery):**
   - Outage (`outbox-relay` DEAD): `CHAOS OUTAGE PHASE OK: 8 transfers ACID-committed while outbox-relay DEAD`
   - Recovery (`start outbox-relay`): `CHAOS RECOVERY PHASE OK: 0 unpublished outbox rows & 0 unsettled transfers after relay restart!`

### Reproduce
```bash
docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test run --rm --build tester pytest -v
docker compose -f capstones/capstone-03-payment-fraud/docker-compose.yml --profile test down -v
```
