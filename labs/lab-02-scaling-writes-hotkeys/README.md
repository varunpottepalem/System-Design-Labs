# Lab 2 — Pattern: Scaling Writes & Hot Keys

## 1. The Problem & Trigger
When write throughput outgrows a single primary DB or a single viral key dominates traffic, four failures occur:
1. **Naive `hash(key) % N` Sharding Breakage:** Adding or removing a shard moves ~75%–90% of keys, causing a massive cache/storage storm.
2. **Random Disk I/O Bottlenecks:** In-place B-Tree updates stall under heavy random writes.
3. **Cross-Shard Queries & Write Spikes:** Point lookups route to 1 shard, but range/filter queries across shards require **Scatter-Gather** (bounded by the slowest shard), while traffic bursts overwhelm DB connection pools.
4. **Hot Keys / Celebrity Shards:** Even with perfect hashing, 80% of writes/reads targeting one `user_id` or `product_id` melts a single shard (`Shard 0`).

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* `PUT /kv/{key}` & `GET /kv/{key}` — Sharded durable key-value writes/reads routed via Consistent Hashing.
* `GET /kv/search?prefix=...` — Cross-shard **Scatter-Gather** query merging results across all shards.
* `POST /events/ingest` — Burst write endpoint buffered through **Redpanda** (queue write-smoothing) before draining to storage at a steady rate.
* `PUT /hotkey/{id}` & `GET /hotkey/{id}` — Hot-key mitigation supporting **Split-Writes (Salted Shards)** and **Copy-Reads + Local Cache**.
* `Quorum Put/Get (N=3, W, R)` — Configurable replication quorum simulation demonstrating tunable consistency.

### Non-Functional Requirements (NFRs)
* **Write Scalability:** Linear write scale-out via horizontal sharding + append-only WAL/LSM sequential I/O.
* **Rebalance Minimalism:** Adding/removing 1 shard moves only $\approx \frac{1}{N}$ of keys (via virtual nodes).
* **Latency SLOs:** Point write `< 10 ms` p95, Hot-key read `< 2 ms`, Scatter-Gather bounded by timeout + slowest shard.
* **Durability & Consistency (PACELC):** WAL `fsync`/append ensures durability across crashes; tunable Quorum ($W + R > N$ for strong consistency vs. $W=1, R=1$ for availability/low latency).

---

## 3. Capacity Estimation (Back-of-the-Envelope)
Assuming **100M DAU**, 50 writes/user/day, 1 KB payload:
* **Write QPS:** $5\text{B} / 86{,}400 \approx 57{,}870\text{ avg QPS}$ → **~173,600 peak Write QPS** ($3\times$).
  * Since 1 Postgres primary tops out around ~5k–10k TPS, we **must** shard across **20–35 write shards** (or use an LSM-backed write-optimized store like Cassandra/ScyllaDB + Kafka write smoothing).
* **5-Year Storage (3x replicated):** $5\text{B} \times 1\text{ KB} \times 365 \times 5 \times 3 \approx 27.4\text{ PB}$ across object/sharded storage.
* **Hot-Key Load:** If 1 viral key receives 20% of traffic ($\approx 35\text{k QPS}$), 1 shard melts unless salted across $K=16$ virtual sub-shards ($\approx 2.2\text{k QPS}$ each).

---

## 4. Data Model & Storage Layout
* **Consistent Hash Ring:** `SHA-256(f"{node_id}#vn{i}")` sorted ring with `V=100` virtual nodes per physical shard.
* **WAL / Bitcask-Style Append-Only Segment:**
  * Disk record: `[timestamp_ms | key_len | val_len | tombstone | key | value]` appended sequentially.
  * In-memory `keydir`: `key -> (segment_id, offset, size)` for $O(1)$ point reads, compacted periodically to drop overwritten/tombstoned entries.
* **Hot-Key Salting:**
  * Split-Write key: `f"{key}#salt_{random(0, K-1)}"` (merges on read across $K$ buckets, or aggregates asynchronously).
  * Copy-Read key: replicate read-hot key to `K` replicas (`f"{key}#copy_{random(0, K-1)}"`) + short L1 local cache.

---

## 5. Architecture
```text
  [Burst Writers] ──► [Redpanda Write-Smoothing Queue] ──► [Steady Consumer Workers]
                                                                    │
  [Direct Writers/Readers] ──► [Consistent Hash Ring (V=100)] ◄─────┘
                                    │
          ┌─────────────────────────┼─────────────────────────┐
          ▼                         ▼                         ▼
   [Shard 0: WAL/LSM]        [Shard 1: WAL/LSM]        [Shard 2: WAL/LSM]
     ▲ (Hot Key? Split-Write across #salt_0..K or Copy-Read + Local Cache)
     └── Quorum Replicator (N=3, configurable W & R)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Consistent Hashing + Virtual Nodes** vs. `hash % N` | Adding/removing a shard only moves $\sim 1/N$ keys and virtual nodes keep distribution balanced. | Requires ring metadata & $O(\log(N \cdot V))$ lookup vs. $O(1)$ modulo. |
| **Append-Only WAL / LSM** vs. In-Place B-Tree | Converts random writes into fast sequential disk appends + batched compaction. | **Read & Space Amplification** (needs compaction/Bloom filters) vs. fast B-Tree point reads. |
| **Redpanda Queue Write-Smoothing** | Absorbs $10\times$ traffic spikes without dropping requests or melting DB pools. | Writes become **asynchronous / eventually consistent** until drained. |
| **Scatter-Gather** for non-shard-key queries | Allows global filtering/prefix queries across sharded data. | Tail latency = **slowest shard** (`p99` degrades with shard count); expensive fan-out CPU. |
| **Hot-Key Salting / Copy-Reads** | Spreads single-key load across $K$ shards (`Split-Write`) or read copies (`Copy-Read`). | **Split-Write** turns reads into $K$-way fan-out merges; **Copy-Read** trades eventual consistency across copies. |
| **Tunable Quorum ($W + R > N$)** | Guarantees overlap between latest write set and read set ($N=3, W=2, R=2$). | Higher write/read latency and reduced availability if $< W$ nodes are up (vs. $W=1, R=1$). |

---

## 7. Implementation & How to Run
* **Stack:** `redpandadata/redpanda:latest` (Kafka-compatible write-smoothing broker), `redis:7-alpine` (Copy-Read cache), Python runner container (`src/consistent_hash.py`, `src/wal_lsm.py`, `src/hotkey.py`, `src/quorum_sim.py`, `src/write_smoother.py`).
```bash
docker compose -f labs/lab-02-scaling-writes-hotkeys/docker-compose.yml up -d redpanda redis
docker compose -f labs/lab-02-scaling-writes-hotkeys/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-02-scaling-writes-hotkeys/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] CONSISTENT HASHING (VIRTUAL NODES=100) VS NAIVE MODULO + SCATTER-GATHER
  Add 4th shard (3->4) on 10k keys:
    Naive hash % N moved     : 7,449 / 10,000 (74.5%)
    Consistent Hash moved    : 2,733 / 10,000 (27.3% ~ ideal 25%)
    Key distribution (4 nodes): {'shard-0': 2532, 'shard-1': 2130, 'shard-2': 2605, 'shard-3': 2733}
  Scatter-Gather (shard-2 slow=85ms) -> matched=3 | wall=86.57 ms | per_shard={'shard-0': 2.44, 'shard-3': 2.53, 'shard-1': 3.21, 'shard-2': 85.61}

[2] APPEND-ONLY WAL/LSM STORAGE: CRASH RECOVERY & COMPACTION
  Writes=510 | Live keys=15 | Crash recovery k:20=payload-v495, k:0=None
  Compaction reclaimed WAL: 25,070 B -> 750 B (97.0% space saved)

[3] BREAK IT: HOT-KEY SHARD MELTDOWN -> SPLIT-WRITES, COPY-READS & REDPANDA SMOOTHING
  Hot-Key Writes (naive)         : {'shard-0': 0, 'shard-1': 0, 'shard-2': 0, 'shard-3': 2000}
  Hot-Key Writes (salt_buckets=16): {'shard-0': 375, 'shard-1': 1000, 'shard-2': 250, 'shard-3': 375}
  100 Hot Reads (Copy-Reads only): redis_hits=100 spread={'celebrity:taylor#copy_0': 25, 'celebrity:taylor#copy_1': 22, 'celebrity:taylor#copy_2': 23, 'celebrity:taylor#copy_3': 30}
  100 Hot Reads (Copy + L1 Cache): redis_hits=1 l1_hits=99
  Redpanda Write Smoothing: burst_sent=600 in 18.3 ms (32757.9/s) -> steady DB drain=600 in 500.9 ms (1197.9/s)

[4] QUORUM REPLICATION (N=3): STALE READ (W=1,R=1) VS STRONG QUORUM (W=2,R=2)
  W=2 write acked=['replica-0', 'replica-1'] (replica-2 lagging)
  R=1 hit ['replica-2'] -> ReplicaValue(value='bal=100', version=1) (STALE!)
  R=2 hit ['replica-2', 'replica-1'] -> ReplicaValue(value='bal=250', version=2) (STRONG W+R>N + Read Repair -> replica-2 now=ReplicaValue(value='bal=250', version=2))
```

### Key Takeaways From What We Observed
1. **Consistent Hashing:** Moving from 3 to 4 shards forced naive `hash % N` to relocate **74.5%** of keys vs. **27.3%** with Consistent Hashing (virtual nodes=100).
2. **Scatter-Gather Tail Latency:** Even when 3 of 4 shards finish in ~2.5 ms, a single slow shard (`85.6 ms`) dictates total response time (`86.57 ms`).
3. **WAL Compaction:** Heavy overwrites/deletes bloat append-only logs (`25 KB`), which periodic compaction shrinks by **97%** (`750 B`) while keeping $O(1)$ crash recovery intact.
4. **Hot Keys + Smoothing:** Without salting, 100% of celebrity writes hit `shard-3`; salting across 16 buckets distributed the load across all 4 shards, Copy-Reads + L1 cut Redis calls by **99%**, and Redpanda absorbed a **32.7k/s** write burst while draining smoothly at **1.2k/s**.

---

## 9. Interview Debrief
* **When to Use:** Write QPS $> 5\text{k–}10\text{k/s}$, storage $> 4\text{ TB}$, ingesting spiky logs/telemetry, or protecting shards from celebrity keys.
* **Real-World Equivalents:** DynamoDB / Cassandra / ScyllaDB (Consistent Hashing + LSM + Quorums), RocksDB / Bitcask (WAL + Compaction), Kafka / Redpanda (Write Smoothing), Vitess / Citus (Sharded Postgres).
* **Common Interview Trap Questions:**
  1. *"What happens if you pick the wrong shard key (e.g., `country` or `created_date`)?"* → Every write today lands on 1 shard (`created_date`), or `US` gets 80% of traffic (`country`). Pick high-cardinality keys (`user_id`, `tenant_id`, or compound `(tenant_id, bucket)`).
  2. *"How do you avoid Scatter-Gather on non-shard-key queries?"* → Maintain a **Global Secondary Index (GSI)** or async **CQRS search index** (Elasticsearch/OpenSearch) fed via CDC/Kafka.
  3. *"If $W=2, R=2, N=3$ handles concurrent writes, can two writers still overwrite each other silently?"* → Yes! Quorum overlap alone doesn't serialize concurrent writes; you need **Last-Write-Wins (timestamps)**, **Vector Clocks** (sibling conflict resolution), or **Consensus/Leader** (Lab 3 & Lab 11).

