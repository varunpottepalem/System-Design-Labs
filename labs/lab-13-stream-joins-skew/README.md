# Lab 13 — Pattern: Stateful Stream-Stream Joins & Skew Mitigation

## 1. The Problem & Trigger
Real-time attribution and analytics (matching Ad `Impressions` → `Clicks` → `Conversions`, or Uber `RideRequests` → `Matches`) break unbounded stream processors in three ways:
1. **Unbounded Join State OOM:** Buffering both streams forever in JVM/process memory crashes executors once traffic runs for hours.
2. **Late & Out-of-Order Events:** Network delays cause a `Click` at `t=10s` to arrive after `t=15s`; dropping anything past event-time loses revenue attribution, while waiting forever stalls dashboards.
3. **Celebrity / Flash-Sale Data Skew:** Partitioning a join by `campaign_id` when `campaign_id="flash_sale"` generates 80% of traffic melts **Partition 0** (OOM + backpressure) while Partitions 1–3 sit idle!

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Interval Stream-Stream Join (`stream_join.py`):** Join `Impressions` (left stream) and `Clicks` (right stream) within a bounded attribution interval `[t_imp, t_imp + window_s]` over **Redpanda** partitions.
* **Event-Time Watermarks + Allowed Lateness:** Advance `watermark = max_event_ts - allowed_lateness` to emit/evict expired windows cleanly and route tardy events past watermark to a **Late-Event Side Output**.
* **Out-of-Core Disk-Spilling State Store with TTL (`state_store.py`):** Persist buffered join state to a local disk-backed LSM/SQLite store with **State TTL** eviction (modeling Flink's RocksDB state backend) instead of unbounded RAM hashmaps.
* **Dynamic Key Salting (`salting.py`):** Detect/handle hot `campaign_id` keys by **salting the left stream** (`campaign_id#salt_k` across $S$ buckets) and **replicating the right stream** across all $S$ salts so the distributed join balances evenly across partitions!

### Non-Functional Requirements (NFRs)
* **Skew Balance:** Max partition load drops from ~80% (single-partition hotspot) to $\le 30\%$ across 4 partitions under salting.
* **Bounded State:** State size stays $O(\text{window\_rate} \times \text{TTL})$, never growing linearly with total lifetime events.

---

## 3. Capacity Estimation
* `200,000` impressions/s + `10,000` clicks/s, `30-minute` attribution window:
  * Active buffered impressions = $200\text{k} \times 1{,}800\text{s} = 360\text{M}$ rows $\times$ `200 B` $\approx 72\text{ GB}$ total join state across cluster!
  * Too big for JVM/Python heap GC → requires **out-of-core disk-backed state (RocksDB)** with **State TTL**.

---

## 4. Data Model
* **Impression Event:** `{event_id, campaign_id, user_id, event_ts}`
* **Click Event:** `{click_id, event_id, campaign_id, user_id, event_ts}`
* **State Store Schema (Disk-Spilling SQLite/LSM):** `join_state(partition_key TEXT, event_id TEXT, payload_json TEXT, expires_at REAL, PRIMARY KEY(partition_key, event_id))`.

---

## 5. Architecture
```text
  [ Impressions Stream ] ──► (Hot Key? Salt key#0..S-1) ──► [ Redpanda (4 Partitions) ]
                                                                     │
  [ Clicks Stream ]      ──► (Hot Key? Replicate xS!)   ────────────►├──► [ Stateful Join Workers ]
                                                                     │      ├─ Watermark Tracker
                                                                     │      └─ Disk State Store + TTL (RocksDB-style)
                                                                     └──► Matched Attributions / Late Side-Output
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Disk-Spilling State + TTL (RocksDB-style)** vs. In-Memory Dict | Supports 100GB+ join windows per worker without OOM or GC pauses. | Serialization + disk/SSTable lookup adds latency (~100$\mu$s vs. ~100ns RAM). |
| **Event-Time Watermarks + Side Output** | Balances completeness (accepting delayed mobile clicks) vs. latency (closing windows promptly). | Late events arriving after watermark miss the main join and go to side-output/backfill. |
| **Dynamic Key Salting** vs. Plain Hash Partitioning | Eliminates hot-partition OOMs on viral keys (`flash_sale`). | **Right-stream replication overhead ($S\times$)** — only apply salting dynamically to identified hot keys, not cold keys! |

---

## 7. Implementation & How to Run
* **Stack:** `redpandadata/redpanda:latest` (4-partition broker), Python stream-join workers + SQLite WAL disk-spilling state (`src/state_store.py`, `src/stream_join.py`, `src/salting.py`).
```bash
docker compose -f labs/lab-13-stream-joins-skew/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-13-stream-joins-skew/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] EVENT-TIME WATERMARKS, OUT-OF-ORDER ARRIVAL & DISK STATE TTL EVICTION
  Out-of-order match (c1@12s + i1@10s) -> matches=1 (i1->c1)
  Watermark=27.0s | Expired rows evicted=2 | Remaining buffered=1
  Late event (t=15s < watermark=27s) -> side_output=['c_late']

[2] BREAK IT: 80% CELEBRITY CAMPAIGN SKEW ON 4 REDPANDA PARTITIONS -> DYNAMIC SALTING
  naive_hash(campaign_id)  -> partitions={0: 20, 1: 330, 2: 10, 3: 40} | max_part=82.5% (HOTSPOT!) | matched=200/200
  dynamic_salted(S=4)      -> partitions={0: 420, 1: 210, 2: 10, 3: 240} | max_part=47.7% (BALANCED!) | matched=200/200
```

### Key Takeaways From What We Observed
1. **Out-of-Order + Watermarks + TTL:** Even when Click (`t=12s`) arrived *before* Impression (`t=10s`), buffering both in `DiskStateStore` matched them cleanly; advancing time to `30s` moved the watermark to `27s`, evicted expired rows (`evicted=2`, leaving `1` active row), and diverted a `t=15s` tardy event to `late_side_output`.
2. **Skew Mitigation & Hash Salt Tradeoff:** Naive hashing sent **82.5%** (`330/400`) of events to Partition 1. Salting (`S=4`) cut peak partition share from **82.5% → 47.7%** while preserving `200/200` attributions — and visibly demonstrated why hash-salting needs $S \gg P$ (or deterministic `(base + s) % P`) to avoid birthday collisions on small $P=4$, plus the $S\times$ right-stream replication cost (`400 -> 880` msgs).

---

## 9. Interview Debrief
* **When to Use:** Ad attribution (Impressions → Clicks → Conversions), fraud velocity joins, Uber ride-request matching.
* **Real-World Equivalents:** Apache Flink Interval Join + RocksDB StateBackend + `SideOutput`, Kafka Streams `KStream-KStream` windowed join.
* **Common Interview Trap Questions:**
  1. *"Why didn't `S=4` salt buckets split evenly 25/25/25/25 under SHA-256?"* → Hashing `4` salt strings into `4` partitions suffers birthday collisions (`2` salts hit Partition 0). In production, use $S \ge 16\text{–}32$ or explicit partition-targeted salting (`(hash(key) + s) % P`)!
  2. *"What happens if you salt EVERY key instead of only hot keys?"* → Every normal key's right-stream events get multiplied $S\times$, exploding network/state cost across the entire cluster. Only salt keys exceeding a heavy-hitter threshold (detected via **Count-Min Sketch**, Lab 5!).

