# Lab 5 — Pattern: Counting at Scale & Probabilistic Structures

## 1. The Problem & Trigger
High-volume engagement counters and analytics (YouTube video views, viral tweet likes, unique daily visitors, Top-K trending hashtags, spam/malware URL blocklists) break traditional databases in two ways:
1. **Row-Lock Contention:** Running `UPDATE posts SET likes = likes + 1 WHERE id = 42` at 50k writes/sec on one Postgres row creates an immediate serialization bottleneck—every request waits on the same row lock.
2. **Memory Explosion for Exact Sets/Histograms:** Tracking 100M unique user IDs in an exact `HashSet` (e.g., `64 B/entry` $\approx 6.4\text{ GB}$ per metric!) or exact frequency counts for billions of queries blows up RAM.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Exact High-Throughput Counting:** Sharded write counters (`0..S-1` sub-rows) + in-memory **Windowed Batching** flushing deltas periodically to Postgres.
* **Approximate Unique Cardinality (`HyperLogLog`):** Estimate `COUNT(DISTINCT user_id)` in constant fixed memory (e.g., `1.5 KB`–`16 KB`!) with $< 2\%$ error, plus verify against Redis `PFADD`/`PFCOUNT`.
* **Approximate Top-K Heavy Hitters (`Count-Min Sketch`):** Track frequencies of high-velocity stream items in sub-linear fixed memory ($w \times d$ matrix).
* **Fast Set Membership (`Bloom Filter`):** Reject non-existent keys / blocklisted URLs in $O(k)$ hashes before hitting DB (zero false negatives, tunable false-positive rate).

### Non-Functional Requirements (NFRs)
* **Write Throughput:** Sharded/buffered writes absorb $> 10\text{k ops/s}$ without DB row lock stalls.
* **Memory Bounds:** HLL uses $O(m)$ fixed bytes regardless of cardinality; CMS uses fixed $w \times d$ counters; Bloom filter uses ~10 bits/element for $1\%$ FP rate.
* **Accuracy Tradeoff:** Exact when money/billing is involved (sharded + batched); approximate ($\le 2\%$ error) when analytics/views/unique counts are displayed.

---

## 3. Capacity Estimation (Back-of-the-Envelope)
Assuming **100M unique daily events** across 10,000 tracked metrics:
* **Naive Exact `SET` RAM:** $100\text{M} \times 64\text{ B} \approx 6.4\text{ GB}$ *per metric*.
* **HyperLogLog (`p=12`, `m=4096` 6-bit registers):** Only **~3 KB** per metric (standard error $\frac{1.04}{\sqrt{4096}} \approx 1.625\%$) → $10{,}000$ metrics fit in **~30 MB**!
* **Bloom Filter (100M keys, $1\%$ FP rate):** $m \approx 9.6\text{ bits/key} \approx 120\text{ MB}$ total RAM (vs. GBs of B-Tree indexes).

---

## 4. Data Model & Algorithms
* **Postgres Sharded Counters:** `counter_shards(metric_id TEXT, shard_id INT, count BIGINT, PRIMARY KEY (metric_id, shard_id))`.
* **HyperLogLog (`p=12`, `m=4096`):** Hash `x` → first `p` bits select bucket `j`, count leading zeros `rho` in remaining bits, harmonic mean across buckets with bias correction.
* **Count-Min Sketch (`width, depth`):** `d` pairwise-independent hash rows; `inc(x)` increments `table[row][h_row(x)]`; `query(x)` returns `min_row(table[row][h_row(x)])` (never undercounts!).
* **Bloom Filter (`bit_array[m], k hashes`):** `add(x)` sets `k` bits; `contains(x)` returns `True` iff all `k` bits are `1`.

---

## 5. Architecture
```text
  [10k Concurrent Events/s]
         │
         ├──► Exact Likes/Views ──► [Memory Window Batcher] ──(flush every T ms)──► [Postgres Sharded Counters (16 shards)]
         │                                                                                └─► SUM(count) on Read
         └──► Analytics / Gate  ──► [HyperLogLog (Uniques)] + [Count-Min Sketch (Top-K)] + [Bloom Filter (Pre-Check)]
                                    (Fixed KB-sized sketches; mergeable across distributed workers!)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Sharded Counters + Windowed Batching** | Eliminates single-row lock contention; converts 10,000 DB roundtrips into ~16 batched updates. | Reads must `SUM()` $S$ shards (cacheable) and memory-buffered counts risk losing the last window (`<1s`) on crash unless backed by WAL/Redis. |
| **HyperLogLog** vs. Exact `HashSet` | Estimates billions of uniques in a few KB and is **mergeable** across shards via elementwise `max()`. | Approximate (~1–2% error); cannot list individual members. |
| **Count-Min Sketch** vs. Exact Frequency Map | Fixed $O(w \cdot d)$ memory; never underestimates heavy hitters. | Overestimates low-frequency tail items due to hash collisions (pair with a min-heap for Top-K). |
| **Bloom Filter** vs. Cache Negative Keys | Blocks 99% of cache-penetration misses in tiny RAM before DB lookup. | Tunable false positives; **cannot delete** items without Counting Bloom / Cuckoo Filter. |

---

## 7. Implementation & How to Run
* **Stack:** `postgres:16-alpine` (single vs. 16-sharded counter tables), `redis:7-alpine` (`PFADD`/`PFCOUNT`), Python runner (`src/counters.py`, `src/probabilistic.py`).
```bash
docker compose -f labs/lab-05-counting-at-scale/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-05-counting-at-scale/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] BREAK IT: SINGLE-ROW LOCK CONTENTION VS SHARDED + WINDOWED BATCH COUNTERS (1,500 INCS, 30 WORKERS)
  single_row_lock                  -> sum=1500 | wall= 481.1 ms |   3117.7 ops/s
  sharded(16)+window_batch(250)    -> sum=1500 | wall=  48.6 ms |  30869.9 ops/s (9.9x faster!)

[2] CARDINALITY AT SCALE: EXACT PYTHON SET VS HYPERLOGLOG (p=12) VS REDIS PFADD/PFCOUNT
  Exact Python set() : count=51,890 | RAM=4623.2 KB
  Merged HLL (p=12)  : count=52,019 (err=0.25%) | RAM=4.0 KB (1156x smaller)
  Redis HyperLogLog  : count=52,015 (err=0.24%)

[3] COUNT-MIN SKETCH (TOP-K HEAVY HITTERS) & BLOOM FILTER (CACHE PENETRATION SHIELD)
  Count-Min Sketch RAM=80.0 KB (5k distinct pages):
    page:/viral-launch   -> exact= 6937 | cms_est= 6937 (never undercounts!)
    page:/pricing        -> exact= 4153 | cms_est= 4157 (never undercounts!)
    page:/docs           -> exact= 2809 | cms_est= 2809 (never undercounts!)
  Bloom Filter (20k keys, target FP=1%): RAM=23.4 KB | FN=0 | FP=121/10000 (1.21% -> blocked 98.79% of DB misses!)
```

### Key Takeaways From What We Observed
1. **Lock Elimination:** Distributing writes across 16 shards with 250-op windowed flushing boosted throughput **9.9x** (`3,117 -> 30,870 ops/s`) with exact `sum=1500`.
2. **HyperLogLog Compression:** Tracking 51,890 unique IDs took `4,623 KB` in an exact `set()` vs. **`4.0 KB`** in our mergeable HLL (`0.25%` error, **1,156x less memory**), matching Redis `PFCOUNT` (`0.24%` error).
3. **CMS & Bloom Shield:** Count-Min Sketch tracked Top-3 heavy hitters in fixed `80 KB` without undercounting, and Bloom Filter blocked **98.79%** of non-existent key lookups in `23.4 KB` with zero false negatives.

---

## 9. Interview Debrief
* **When to Use:** YouTube/TikTok view counters, unique DAU/MAU analytics, real-time trending Top-K, cache penetration shields, malicious URL blocklists.
* **Real-World Equivalents:** Redis `PFADD`/`PFCOUNT`, RocksDB SSTable Bloom Filters, ClickHouse `uniqHLL12`, Apache DataSketches, sharded Postgres/DynamoDB counters.
* **Common Interview Trap Questions:**
  1. *"What if a user deletes an item from a Bloom Filter?"* → Standard Bloom Filters cannot delete (clearing a bit could break other keys). Use a **Counting Bloom Filter** (4-bit counters instead of 1 bit) or rebuild periodically.
  2. *"Can you merge unique counts across two regions (US-East and EU-West)?"* → With exact sets you must ship all IDs over WAN. With **HyperLogLog**, ship two `4 KB` register arrays and take `max(reg_a[i], reg_b[i])`!
  3. *"What if you lose the in-memory batch buffer during a crash for YouTube view counts?"* → For ad billing/payments, never buffer unpersisted increments in volatile RAM—buffer in a durable WAL/Redpanda log first. For non-billing likes/views, <1s loss is an acceptable tradeoff.

