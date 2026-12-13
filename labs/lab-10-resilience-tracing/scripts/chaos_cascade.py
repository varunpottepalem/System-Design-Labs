"""Chaos benchmark: measure catalog p95/p99 latency while payments hangs 3s + breaker fast-fails."""

from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

EDGE_URL = os.getenv("EDGE_URL", "http://edge-api:8080")
PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8002")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")


def percentile(vals: list[float], pct: float) -> float:
    s = sorted(vals)
    idx = min(len(s) - 1, int(len(s) * pct))
    return round(s[idx], 2)


def main() -> None:
    print("Injecting 3000ms hang into payments...")
    httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 3000, "fail": False}, timeout=3.0).raise_for_status()

    cat_lats: list[float] = []
    chk_lats: list[float] = []
    chk_codes: dict[int, int] = {}

    def call_chk(i: int) -> None:
        t0 = time.perf_counter()
        r = httpx.post(f"{EDGE_URL}/api/checkout", json={"amount_cents": 500}, headers={"X-Tenant-Id": f"c-{i}"}, timeout=5.0)
        chk_lats.append((time.perf_counter() - t0) * 1000.0)
        chk_codes[r.status_code] = chk_codes.get(r.status_code, 0) + 1

    def call_cat(i: int) -> None:
        t0 = time.perf_counter()
        r = httpx.get(f"{EDGE_URL}/api/catalog", headers={"X-Tenant-Id": f"k-{i}"}, timeout=5.0)
        assert r.status_code == 200
        cat_lats.append((time.perf_counter() - t0) * 1000.0)

    try:
        with ThreadPoolExecutor(max_workers=16) as pool:
            f_chk = [pool.submit(call_chk, i) for i in range(12)]
            time.sleep(0.05)
            f_cat = [pool.submit(call_cat, i) for i in range(20)]
            for f in f_chk + f_cat:
                f.result()
    finally:
        httpx.post(f"{PAYMENTS_URL}/chaos/mode", json={"delay_ms": 0, "fail": False}, timeout=3.0)

    prom = httpx.get(f"{PROMETHEUS_URL}/api/v1/query", params={"query": "circuit_breaker_state"}, timeout=3.0).json()
    cb_val = prom["data"]["result"][0]["value"][1] if prom.get("data", {}).get("result") else "n/a"
    print(f"Checkout (3s hang + 300ms timeout + breaker): codes={chk_codes} p50={percentile(chk_lats, 0.5)}ms p99={percentile(chk_lats, 0.99)}ms")
    print(f"Catalog  (Bulkhead A isolated, 20/20 200 OK): p50={percentile(cat_lats, 0.5)}ms p95={percentile(cat_lats, 0.95)}ms p99={percentile(cat_lats, 0.99)}ms")
    print(f"Prometheus circuit_breaker_state(payments)={cb_val} (1=OPEN)")


if __name__ == "__main__":
    main()
