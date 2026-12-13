"""Lab 1 Verification & Break-It-On-Purpose Chaos Runner."""

from __future__ import annotations

import json
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE_URL = "http://localhost:8081"


def request_json(path: str, method: str = "GET", body: dict | None = None) -> tuple[dict, dict[str, str]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(f"{BASE_URL}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        return json.loads(resp.read().decode("utf-8")), resp_headers


def reset_all_node_metrics() -> None:
    # Hit multiple times through Round-Robin Nginx so both app-1 and app-2 reset.
    for _ in range(6):
        request_json("/metrics/reset", method="POST")


def collect_all_node_metrics() -> dict[str, dict]:
    seen: dict[str, dict] = {}
    for _ in range(8):
        data, _ = request_json("/metrics")
        seen[data["node"]] = data
    return seen


def wait_for_pool() -> None:
    seen: set[str] = set()
    for _ in range(30):
        try:
            data, _ = request_json("/health/ready")
            seen.add(data["node"])
            if len(seen) >= 2:
                return
        except Exception:
            pass
        time.sleep(0.3)


def demo_1_edge_and_lb() -> None:
    print("\n[1] EDGE CDN CACHE + L7 ROUND-ROBIN LOAD BALANCING")
    _, h1 = request_json("/static/banner")
    _, h2 = request_json("/static/banner")
    _, h3 = request_json("/static/banner")
    print(f"  /static/banner call 1 -> X-Edge-Cache={h1.get('x-edge-cache')} (app={h1.get('x-upstream-addr')})")
    print(f"  /static/banner call 2 -> X-Edge-Cache={h2.get('x-edge-cache')} (app={h2.get('x-upstream-addr')})")
    print(f"  /static/banner call 3 -> X-Edge-Cache={h3.get('x-edge-cache')} (app={h3.get('x-upstream-addr')})")

    upstreams = []
    for _ in range(4):
        data, _ = request_json("/health/live")
        upstreams.append(data["node"])
    print(f"  /health/live L7 Round-Robin -> {upstreams}")


def demo_2_indexing() -> None:
    print("\n[2] DB INDEXING: FULL TABLE SCAN VS COMPOSITE B-TREE INDEX (100k ROWS)")
    unindexed, _ = request_json("/items?category=electronics&limit=10&indexed=false")
    indexed, _ = request_json("/items?category=electronics&limit=10&indexed=true")
    print(f"  indexed=false -> plan={unindexed['plan_path']} | db_exec={unindexed['exec_time_ms']} ms")
    print(f"  indexed=true  -> plan={indexed['plan_path']} | db_exec={indexed['exec_time_ms']} ms")


def demo_3_replica_lag_and_ryow() -> None:
    print("\n[3] REPLICATION LAG (300ms) VS READ-YOUR-OWN-WRITES (RYOW)")
    new_title = f"Updated-{int(time.time())}"
    put_res, _ = request_json("/items/42", method="PUT", body={"title": new_title})
    print(f"  Wrote to Primary -> version={put_res['item']['version']} title={put_res['item']['title']}")

    # Flush both L1 caches before reading directly from replica vs primary
    for _ in range(4):
        request_json("/cache/flush/42", method="POST")

    stale, _ = request_json("/items/42?mode=naive&consistency=eventual")
    strong, _ = request_json("/items/42?consistency=strong")
    print(f"  Immediate Replica Read -> source={stale['source']} title={stale['item']['title']} (STALE!)")
    print(f"  Immediate RYOW Read    -> source={strong['source']} title={strong['item']['title']} (FRESH!)")


def demo_4_cache_stampede() -> None:
    print("\n[4] BREAK IT: 80-CONCURRENCY CACHE STAMPEDE (NAIVE VS SINGLEFLIGHT + L1/L2)")

    for mode in ("naive", "safe"):
        for _ in range(6):
            request_json("/cache/flush/77", method="POST")
        reset_all_node_metrics()

        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=40) as pool:
            futures = [pool.submit(request_json, f"/items/77?mode={mode}") for _ in range(80)]
            results = [f.result()[0] for f in futures]
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        sources: dict[str, int] = {}
        for r in results:
            sources[r["source"]] = sources.get(r["source"], 0) + 1
        node_metrics = collect_all_node_metrics()
        total_db_reads = sum(m["db_replica_reads"] for m in node_metrics.values())
        total_coalesced = sum(m["singleflight_coalesced"] for m in node_metrics.values())
        print(
            f"  mode={mode:5s} | wall={elapsed_ms:6.1f} ms | total_db_reads={total_db_reads:2d} "
            f"| coalesced={total_coalesced:2d} | sources={sources}"
        )


def main() -> None:
    print("=" * 72)
    print("LAB 1: PATTERN — SCALING READS (DOCKER VERIFICATION & CHAOS SUITE)")
    print("=" * 72)
    wait_for_pool()
    demo_1_edge_and_lb()
    demo_2_indexing()
    demo_3_replica_lag_and_ryow()
    demo_4_cache_stampede()


if __name__ == "__main__":
    main()
