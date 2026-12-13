"""Lab 2 Verification & Break-It Chaos Suite."""

from __future__ import annotations

import os
import tempfile
from collections import Counter

import redis

from src.consistent_hash import ConsistentHashRing, naive_mod_shard, scatter_gather
from src.hotkey import HotKeyStore, simulate_write_skew
from src.quorum_sim import QuorumCluster
from src.wal_lsm import WALStore
from src.write_smoother import run_write_smoothing_demo


def demo_1_consistent_hashing_and_scatter_gather() -> None:
    print("\n[1] CONSISTENT HASHING (VIRTUAL NODES=100) VS NAIVE MODULO + SCATTER-GATHER")
    nodes_3 = ["shard-0", "shard-1", "shard-2"]
    nodes_4 = ["shard-0", "shard-1", "shard-2", "shard-3"]
    keys = [f"item:{i}" for i in range(10_000)]

    mod_before = {k: naive_mod_shard(k, nodes_3) for k in keys}
    mod_after = {k: naive_mod_shard(k, nodes_4) for k in keys}
    mod_moved = sum(1 for k in keys if mod_before[k] != mod_after[k])

    ring = ConsistentHashRing(nodes_3, virtual_nodes=100)
    ring_before = {k: ring.get_node(k) for k in keys}
    ring.add_node("shard-3")
    ring_after = {k: ring.get_node(k) for k in keys}
    ring_moved = sum(1 for k in keys if ring_before[k] != ring_after[k])
    dist = Counter(ring_after.values())

    print(f"  Add 4th shard (3->4) on 10k keys:")
    print(f"    Naive hash % N moved     : {mod_moved:,} / 10,000 ({mod_moved / 100:.1f}%)")
    print(f"    Consistent Hash moved    : {ring_moved:,} / 10,000 ({ring_moved / 100:.1f}% ~ ideal 25%)")
    print(f"    Key distribution (4 nodes): {dict(sorted(dist.items()))}")

    shards_data = {
        "shard-0": [{"id": 1, "tag": "sale"}, {"id": 2, "tag": "normal"}],
        "shard-1": [{"id": 3, "tag": "sale"}],
        "shard-2": [{"id": 4, "tag": "normal"}],
        "shard-3": [{"id": 5, "tag": "sale"}],
    }
    sg = scatter_gather(
        shards_data,
        predicate=lambda r: r["tag"] == "sale",
        shard_delay_ms={"shard-0": 2, "shard-1": 3, "shard-2": 85, "shard-3": 2},
    )
    print(f"  Scatter-Gather (shard-2 slow=85ms) -> matched={len(sg.results)} | wall={sg.wall_ms} ms | per_shard={sg.shard_latencies_ms}")


def demo_2_wal_lsm_and_compaction() -> None:
    print("\n[2] APPEND-ONLY WAL/LSM STORAGE: CRASH RECOVERY & COMPACTION")
    with tempfile.TemporaryDirectory() as tmp:
        store = WALStore(tmp)
        for i in range(500):
            store.put(f"k:{i % 25}", f"payload-v{i}")  # Heavy overwrites -> stale WAL bloat
        for i in range(10):
            store.delete(f"k:{i}")
        before_bytes = store.file_size_bytes()

        # Simulate crash & restart (reload from disk WAL only)
        restarted = WALStore(tmp)
        recovered_val = restarted.get("k:20")
        deleted_val = restarted.get("k:0")
        before_c, after_c = restarted.compact()
        print(f"  Writes=510 | Live keys={len(restarted.keydir)} | Crash recovery k:20={recovered_val}, k:0={deleted_val}")
        print(f"  Compaction reclaimed WAL: {before_c:,} B -> {after_c:,} B ({100 * (1 - after_c / before_c):.1f}% space saved)")


def demo_3_hot_keys_and_write_smoothing() -> None:
    print("\n[3] BREAK IT: HOT-KEY SHARD MELTDOWN -> SPLIT-WRITES, COPY-READS & REDPANDA SMOOTHING")
    ring = ConsistentHashRing(["shard-0", "shard-1", "shard-2", "shard-3"], virtual_nodes=100)
    naive_skew = simulate_write_skew(ring, "celebrity:taylor", total_writes=2000, salt_buckets=0)
    salted_skew = simulate_write_skew(ring, "celebrity:taylor", total_writes=2000, salt_buckets=16)
    print(f"  Hot-Key Writes (naive)         : {naive_skew}")
    print(f"  Hot-Key Writes (salt_buckets=16): {salted_skew}")

    r = redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)
    hk = HotKeyStore(r, copies=4, l1_ttl_s=2.0)
    hk.write_with_copies("celebrity:taylor", "profile-v1")
    for _ in range(100):
        hk.read_copy_cached("celebrity:taylor", use_l1=False)
    redis_only_hits = hk.redis_hits
    copy_dist = dict(sorted(hk.copy_reads.items()))
    hk.redis_hits = 0
    for _ in range(100):
        hk.read_copy_cached("celebrity:taylor", use_l1=True)
    print(f"  100 Hot Reads (Copy-Reads only): redis_hits={redis_only_hits} spread={copy_dist}")
    print(f"  100 Hot Reads (Copy + L1 Cache): redis_hits={hk.redis_hits} l1_hits={hk.l1_hits}")

    rep = run_write_smoothing_demo(os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"), total_events=600)
    print(
        f"  Redpanda Write Smoothing: burst_sent={rep.burst_sent} in {rep.ingest_ms} ms ({rep.ingest_rate_per_sec}/s)"
        f" -> steady DB drain={rep.drained} in {rep.drain_ms} ms ({rep.drain_rate_per_sec}/s)"
    )


def demo_4_quorum_consistency() -> None:
    print("\n[4] QUORUM REPLICATION (N=3): STALE READ (W=1,R=1) VS STRONG QUORUM (W=2,R=2)")
    cluster = QuorumCluster()
    cluster.write("acct:1", "bal=100", version=1, w=3)
    cluster.lagging_nodes.add("replica-2")  # Inject replication lag on replica-2
    acked = cluster.write("acct:1", "bal=250", version=2, w=2)

    stale, q_nodes = cluster.read("acct:1", r=1, nodes_to_query=["replica-2"], read_repair=False)
    strong, s_nodes = cluster.read("acct:1", r=2, nodes_to_query=["replica-2", "replica-1"], read_repair=True)
    repaired, _ = cluster.read("acct:1", r=1, nodes_to_query=["replica-2"], read_repair=False)
    print(f"  W=2 write acked={acked} (replica-2 lagging)")
    print(f"  R=1 hit {q_nodes} -> {stale} (STALE!)")
    print(f"  R=2 hit {s_nodes} -> {strong} (STRONG W+R>N + Read Repair -> replica-2 now={repaired})")


def main() -> None:
    print("=" * 72)
    print("LAB 2: PATTERN — SCALING WRITES & HOT KEYS")
    print("=" * 72)
    demo_1_consistent_hashing_and_scatter_gather()
    demo_2_wal_lsm_and_compaction()
    demo_3_hot_keys_and_write_smoothing()
    demo_4_quorum_consistency()


if __name__ == "__main__":
    main()
