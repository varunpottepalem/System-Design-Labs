# Lab 11 — Pattern: Distributed Coordination & Unique IDs

> **Phase 2 Production Standard (Final Phase 2 Lab):** Multi-container worker coordination, strict invariants, and **Strict `Red → Green → Refactor` TDD**.

---

## 1. The Problem & Trigger
Distributed systems break in two subtle places when scaling beyond one node:
1. **ID Generation Bottlenecks:** Postgres `SERIAL` auto-increment creates a single-DB write bottleneck and leaks business volume (`order #1001, #1002`), while `UUIDv4` (random 128-bit) destroys **B-Tree index locality** (causing random page splits and cache thrashing!).
2. **Split-Brain & Stale Leaders:** When multiple cron/scheduler/coordinator workers run for high availability, if two nodes both believe they are the leader (due to a network blip or slow GC pause), they run duplicate payouts or corrupt shared state!

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Snowflake 64-bit ID Service (`id-gen`):**
  * Generates globally unique, **k-sorted 64-bit integers**: `[1-bit sign (0) | 41-bit timestamp ms | 10-bit worker_id | 12-bit sequence]`.
  * Supports **4,096 IDs/ms per worker** (sequence rollover waits cleanly for next millisecond).
  * Handles **Clock Rollback (`now_ms < last_ts`)**: refuses/waits for small drift or raises safe error instead of generating duplicate IDs!
* **Lease-Based Leader Election (`leader-worker` x 3 containers + Postgres fenced sink):**
  * 3 worker containers (`worker-1`, `worker-2`, `worker-3`) compete for a Redis lease (`SET lock:leader <id> NX PX 1500`) with a **monotonic Fencing Token** (`INCR fence:leader`).
  * Only the current leader writes periodic heartbeat/jobs to Postgres, which enforces `WHERE fencing_token < new_token`.
  * Killing the leader triggers automatic failover to a standby worker within the lease TTL (`<= 1.5s`), and a zombie old leader is rejected by Postgres fencing!

### Non-Functional Requirements (NFRs)
* **Zero Duplicate IDs:** 100% unique across concurrent bursts and multiple worker IDs (`worker_id=0..1023`).
* **Single Active Leader Invariant:** At most 1 active leader commits state at any logical epoch (enforced via fencing tokens).

---

## 3. Capacity Estimation
* **Snowflake Throughput:** `1,024` workers $\times$ `4,096 IDs/ms` = **4.19 billion IDs/sec** globally with **zero cross-node coordination** at runtime!
* **41-bit Timestamp Lifespan:** $2^{41}\text{ ms} \approx 69.7\text{ years}$ from custom epoch (e.g., `2025-01-01`).
* **B-Tree Storage Savings:** `64-bit BIGINT` (`8 bytes`) vs. `UUID` (`16 bytes` binary / `36 bytes` text) + sequential index inserts avoid random B-Tree page splits.

---

## 4. Data Model & Bit Layout
* **64-bit Snowflake Layout:**
  * Bits `62..22` (41 bits): `ms - EPOCH_MS`
  * Bits `21..12` (10 bits): `worker_id` (`0..1023`)
  * Bits `11..0` (12 bits): `sequence` (`0..4095` per ms)
* **Postgres `leader_commits` table:**
  * `id INT PK (1)`, `leader_id TEXT`, `fencing_token BIGINT`, `term_writes INT`, `updated_at TIMESTAMPTZ`.

---

## 5. Architecture
```text
  [1] SNOWFLAKE ID SERVICE (stateless, zero DB roundtrip):
      Request ──► [41-bit ts | 10-bit worker_id | 12-bit seq] ──► 64-bit K-Sorted ID

  [2] LEASE-BASED LEADER ELECTION (3 Worker Containers):
      [worker-1] ──┐
      [worker-2] ──┼──► [Redis Lease: SET NX PX 1500 + INCR fence] ──► Leader writes to [Postgres (fencing_token < new)]
      [worker-3] ──┘         (kill leader -> standby wins in <=1.5s; zombie old token rejected!)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Snowflake 64-bit** vs. `UUIDv4` / `UUIDv7` | Half the size of UUIDs (`8B` vs `16B`), k-sorted for B-Tree locality, zero DB coordination. | Requires assigning unique `worker_id`s (`0..1023`) and guarding against NTP clock rollback (`UUIDv7` avoids worker_id config at `128-bit` size). |
| **Lease + Monotonic Fencing Token** vs. Simple Lock | Prevents split-brain corruption if an old leader pauses past TTL and wakes up. | Target DB/storage must enforce monotonic token comparison; Redis single-node is not Raft-replicated (for strict consensus use **etcd/ZooKeeper/Raft**). |

---

## 7. Strict TDD Execution & How to Run
```bash
# 1. Start Snowflake ID generator + 3 Leader Election workers + Redis + Postgres
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml up -d --build id-gen worker-1 worker-2 worker-3

# 2. Run strict TDD pytest suite
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml --profile test run --rm --build tester pytest -v

# 3. Break It: SIGKILL active leader & verify standby takeover + fencing rejection
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_failover.py --phase check
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml kill -s SIGKILL <LEADER>
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml --profile test run --rm --no-deps tester python scripts/chaos_failover.py --phase verify --killed <LEADER> --prev-token <TOKEN>

# 4. Tear down cleanly
docker compose -f labs/lab-11-coordination-snowflake/docker-compose.yml down -v
```

---

## 8. Observed Results (TDD `RED -> GREEN` & Leader Failover Chaos)
* **TDD RED (Stubs before implementation):** `3 failed in 0.21s`.
* **TDD GREEN (`id_gen`, `leader_worker` x3):**
```text
tests/test_coordination.py::test_snowflake_uniqueness_monotonicity_and_worker_bits PASSED [ 33%]
tests/test_coordination.py::test_snowflake_sequence_rollover_and_clock_rollback_guard PASSED [ 66%]
tests/test_coordination.py::test_single_leader_invariant_and_fencing_token_rejection PASSED [100%]
============================== 3 passed in 1.08s ===============================
```
* **SIGKILL Leader Failover Chaos:**
```text
ACTIVE_LEADER=worker-1 FENCING_TOKEN=1
Killed=worker-1 (token=1) -> New leader=worker-3 (token=2) in 1143.5 ms
  Postgres leader_commits={'leader_id': 'worker-3', 'fencing_token': 2, 'term_writes': 3} | stale write from worker-1 accepted=False
```

### Key Takeaways From What We Observed
1. **Snowflake at Scale:** 400 concurrent requests + 5,000-ID single-burst sequence rollover (>4,096/ms) stayed 100% unique, strictly sorted, and embedded `worker_id=7`, while a simulated 25ms backward clock jump tripped `503` instead of silently emitting duplicate IDs.
2. **Fast Fenced Failover:** After `SIGKILL worker-1`, `worker-3` took over leadership within `1.14s` (`fencing_token=2`), and Postgres rejected stale `token=1` writes (`accepted=False`).

---

## 9. Interview Debrief
* **When to Use:** Distributed primary keys (orders, tweets, messages), cron/scheduler leader election, shard coordinator election.
* **Real-World Equivalents:** Twitter/Discord Snowflake IDs, Instagram Shard-IDs, `UUIDv7` (RFC 9562), etcd / ZooKeeper / Consul Raft leases.
* **Common Interview Trap Questions:**
  1. *"What happens if a single-node Redis instance crashes and restarts empty while Worker 1 was leader?"* → Worker 2 could acquire a fresh lock (`split-brain`)! Production leader election uses **Raft-replicated consensus** (**etcd** / **ZooKeeper**) so lease state survives minority node crashes, paired with **fencing tokens** at the storage layer.
  2. *"Why not use `UUIDv4` for Postgres primary keys?"* → Random `UUIDv4` inserts jump across B-Tree leaf pages randomly, causing heavy page splits and poor buffer-pool hit rates; **Snowflake** or **UUIDv7** keeps inserts append-mostly at the right edge of the B-Tree!

