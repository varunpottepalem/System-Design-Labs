"""Lab 5 Verification & Benchmark Suite."""

from __future__ import annotations

import os
import random
import sys
from collections import Counter

import redis

from src.counters import benchmark_sharded_windowed, benchmark_single_row
from src.probabilistic import BloomFilter, CountMinSketch, HyperLogLog

DSN = os.getenv("POSTGRES_DSN", "postgresql://sysdesign:sysdesign@localhost:5432/counters")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def demo_1_sharded_counters() -> None:
    print("\n[1] BREAK IT: SINGLE-ROW LOCK CONTENTION VS SHARDED + WINDOWED BATCH COUNTERS (1,500 INCS, 30 WORKERS)")
    single = benchmark_single_row(DSN, total_increments=1500, workers=30)
    sharded = benchmark_sharded_windowed(DSN, total_increments=1500, workers=30, num_shards=16, flush_batch_size=250)
    speedup = sharded.ops_per_sec / single.ops_per_sec
    print(f"  {single.mode:32s} -> sum={single.final_sum} | wall={single.wall_ms:6.1f} ms | {single.ops_per_sec:8.1f} ops/s")
    print(f"  {sharded.mode:32s} -> sum={sharded.final_sum} | wall={sharded.wall_ms:6.1f} ms | {sharded.ops_per_sec:8.1f} ops/s ({speedup:.1f}x faster!)")


def demo_2_hyperloglog() -> None:
    print("\n[2] CARDINALITY AT SCALE: EXACT PYTHON SET VS HYPERLOGLOG (p=12) VS REDIS PFADD/PFCOUNT")
    events = [f"user:{random.randint(1, 60_000)}" for _ in range(120_000)]

    exact_set = set(events)
    exact_bytes = sys.getsizeof(exact_set) + sum(sys.getsizeof(x) for x in exact_set)

    # Split stream across 2 workers & merge their HLLs!
    hll_a, hll_b = HyperLogLog(p=12), HyperLogLog(p=12)
    for idx, e in enumerate(events):
        (hll_a if idx % 2 == 0 else hll_b).add(e)
    hll_a.merge(hll_b)
    hll_est = hll_a.count()
    hll_err = abs(hll_est - len(exact_set)) / len(exact_set) * 100.0

    r = redis.from_url(REDIS_URL, decode_responses=True)
    r.delete("hll:daily_visitors")
    pipe = r.pipeline()
    for i in range(0, len(events), 5000):
        pipe.pfadd("hll:daily_visitors", *events[i : i + 5000])
    pipe.execute()
    redis_est = int(r.pfcount("hll:daily_visitors"))
    redis_err = abs(redis_est - len(exact_set)) / len(exact_set) * 100.0

    print(f"  Exact Python set() : count={len(exact_set):,} | RAM={exact_bytes / 1024:.1f} KB")
    print(f"  Merged HLL (p=12)  : count={hll_est:,} (err={hll_err:.2f}%) | RAM={hll_a.memory_bytes() / 1024:.1f} KB ({exact_bytes / hll_a.memory_bytes():.0f}x smaller)")
    print(f"  Redis HyperLogLog  : count={redis_est:,} (err={redis_err:.2f}%)")


def demo_3_cms_and_bloom() -> None:
    print("\n[3] COUNT-MIN SKETCH (TOP-K HEAVY HITTERS) & BLOOM FILTER (CACHE PENETRATION SHIELD)")
    cms = CountMinSketch(width=2048, depth=5)
    exact_freq: Counter[str] = Counter()
    heavy = ["page:/viral-launch", "page:/pricing", "page:/docs"]
    for _ in range(40_000):
        if random.random() < 0.35:
            p = random.choices(heavy, weights=[0.5, 0.3, 0.2])[0]
        else:
            p = f"page:/item-{random.randint(1, 5000)}"
        cms.add(p)
        exact_freq[p] += 1

    print(f"  Count-Min Sketch RAM={cms.memory_bytes() / 1024:.1f} KB (5k distinct pages):")
    for k, exact_c in exact_freq.most_common(3):
        est_c = cms.query(k)
        print(f"    {k:20s} -> exact={exact_c:5d} | cms_est={est_c:5d} (never undercounts!)")

    bf = BloomFilter(expected_items=20_000, fp_rate=0.01)
    valid_ids = [f"valid:{i}" for i in range(20_000)]
    for vid in valid_ids:
        bf.add(vid)
    false_negatives = sum(1 for vid in valid_ids[:5000] if vid not in bf)
    missing_ids = [f"attack:{i}" for i in range(10_000)]
    false_positives = sum(1 for mid in missing_ids if mid in bf)
    blocked_pct = (1 - false_positives / len(missing_ids)) * 100.0
    print(
        f"  Bloom Filter (20k keys, target FP=1%): RAM={bf.memory_bytes() / 1024:.1f} KB "
        f"| FN={false_negatives} | FP={false_positives}/{len(missing_ids)} ({100 - blocked_pct:.2f}% -> blocked {blocked_pct:.2f}% of DB misses!)"
    )


def main() -> None:
    print("=" * 72)
    print("LAB 5: PATTERN — COUNTING AT SCALE & PROBABILISTIC STRUCTURES")
    print("=" * 72)
    demo_1_sharded_counters()
    demo_2_hyperloglog()
    demo_3_cms_and_bloom()


if __name__ == "__main__":
    main()
