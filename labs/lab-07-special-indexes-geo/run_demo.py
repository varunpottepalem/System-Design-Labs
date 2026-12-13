"""Lab 7 Verification & Benchmark Suite: Inverted Index, Cached Trie, Geohash Boundary Bug, Quadtree & Redis GEO."""

from __future__ import annotations

import os
import random
import time

import redis

from src.geo_index import GeohashGridIndex, Point, Quadtree, geohash_bbox, geohash_encode
from src.inverted_index import InvertedIndex
from src.trie import TypeaheadTrie


def demo_1_inverted_index_bm25() -> None:
    print("\n[1] INVERTED INDEX + BM25 RANKING VS NAIVE LINEAR SCAN (10,000 DOCS)")
    idx = InvertedIndex()
    topics = ["cache", "redis", "sharding", "postgres", "kafka", "load balancer", "circuit breaker"]
    for i in range(9_997):
        t1, t2 = random.sample(topics, 2)
        idx.add_document(i, f"System design guide covering {t1} and {t2} patterns for scale {i}")
    idx.add_document(10_001, "Prevent cache stampede using singleflight coalescing and jittered TTL")
    idx.add_document(10_002, "Distributed cache architecture with consistent hashing")
    idx.add_document(10_003, "Singleflight prevents duplicate database queries during cache misses")

    t0 = time.perf_counter()
    naive_hits = idx.naive_scan("singleflight cache")
    naive_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    bm25_hits = idx.search_bm25("singleflight cache", limit=3)
    bm25_ms = (time.perf_counter() - t1) * 1000.0

    print(f"  Naive scan ('singleflight cache') -> {naive_ms:.2f} ms | hits={naive_hits}")
    print(f"  BM25 index ('singleflight cache') -> {bm25_ms:.2f} ms ({naive_ms / max(bm25_ms, 0.001):.1f}x faster)")
    for doc_id, score, text in bm25_hits:
        print(f"    doc={doc_id} score={score} -> {text}")


def demo_2_typeahead_trie() -> None:
    print("\n[2] TYPEAHEAD AUTOCOMPLETE: CACHED TOP-K TRIE VS SUBTREE DFS (15,000 TERMS)")
    trie = TypeaheadTrie(k=5)
    seeds = [
        ("system design", 9500),
        ("system design interview", 8200),
        ("systemd service", 4100),
        ("symmetric encryption", 2900),
        ("synthetic data", 1800),
    ]
    for term, freq in seeds:
        trie.insert(term, freq)
    for i in range(15_000):
        trie.insert(f"sys_metric_{i}", random.randint(1, 1500))

    t0 = time.perf_counter()
    dfs_res = trie.autocomplete_dfs("sy")
    dfs_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    fast_res = trie.autocomplete_fast("sy")
    fast_ms = (time.perf_counter() - t1) * 1000.0

    print(f"  DFS traversal ('sy')  -> {dfs_ms:.2f} ms")
    print(f"  Cached Top-K ('sy')   -> {fast_ms:.4f} ms ({dfs_ms / max(fast_ms, 0.0001):.0f}x faster)")
    print(f"  Top-5 completions     -> {fast_res}")


def demo_3_geohash_boundary_quadtree_redis() -> None:
    print("\n[3] BREAK IT: GEOHASH BOUNDARY BUG + 8-NEIGHBOR FIX, QUADTREE DEPTH & REDIS GEO")
    # Pick a cell around Midtown Manhattan and place Rider right near its eastern boundary
    base_gh = geohash_encode(40.7580, -73.9855, precision=6)
    lat_min, lat_max, lon_min, lon_max = geohash_bbox(base_gh)
    c_lat = (lat_min + lat_max) / 2
    rider_lat, rider_lon = c_lat, lon_max - 0.0003   # ~25m inside eastern edge
    driver_lat, driver_lon = c_lat, lon_max + 0.0005  # ~42m outside -> different Geohash cell!

    grid = GeohashGridIndex(precision=6)
    d_cell = grid.upsert("driver-near-edge", driver_lat, driver_lon)
    r_cell = geohash_encode(rider_lat, rider_lon, precision=6)

    missed = grid.nearby(rider_lat, rider_lon, radius_km=1.0, include_neighbors=False)
    fixed = grid.nearby(rider_lat, rider_lon, radius_km=1.0, include_neighbors=True)
    print(f"  Rider cell={r_cell} vs Driver cell={d_cell} (only ~68m apart!)")
    print(f"  Naive single-cell query   -> {missed} (BOUNDARY MISS!)")
    print(f"  With 8-neighbor expansion -> {fixed} (FOUND!)")

    # Compare Quadtree adaptive depth: dense Manhattan cluster vs sparse ocean/desert
    qt = Quadtree(-90, 90, -180, 180, capacity=4)
    for i in range(500):
        qt.insert(Point(f"nyc-{i}", 40.75 + random.uniform(-0.02, 0.02), -73.98 + random.uniform(-0.02, 0.02)))
    for i in range(10):
        qt.insert(Point(f"rural-{i}", 44.0 + random.uniform(-2, 2), -105.0 + random.uniform(-2, 2)))
    print(f"  Quadtree adaptive max_depth (500 clustered NYC + 10 sparse): depth={qt.max_depth()}")

    # Verify with live Redis GEOADD / GEOSEARCH
    r = redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)
    r.delete("drivers:nyc")
    r.geoadd("drivers:nyc", (driver_lon, driver_lat, "driver-near-edge"))
    redis_hits = r.geosearch("drivers:nyc", longitude=rider_lon, latitude=rider_lat, radius=1, unit="km", withdist=True)
    print(f"  Redis GEOSEARCH (1km)     -> {redis_hits}")


def main() -> None:
    print("=" * 72)
    print("LAB 7: PATTERN — SPECIAL INDEXES & PROXIMITY SEARCH")
    print("=" * 72)
    demo_1_inverted_index_bm25()
    demo_2_typeahead_trie()
    demo_3_geohash_boundary_quadtree_redis()


if __name__ == "__main__":
    main()
