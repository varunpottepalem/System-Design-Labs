"""Chaos verification: confirm zero redirect failures when analytics-worker is SIGKILLed."""

from __future__ import annotations

import argparse
import asyncio
import os
import time

import httpx
import redis

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


async def _burst_redirects(code: str, n: int) -> tuple[int, list[float]]:
    ok = 0
    lats: list[float] = []
    async with httpx.AsyncClient(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as ac:
        async def hit(idx: int) -> None:
            nonlocal ok
            t0 = time.perf_counter()
            r = await ac.get(
                f"/{code}",
                headers={"X-Forwarded-For": f"10.88.0.{idx % 12 + 1}", "X-Country": "US"},
            )
            lats.append((time.perf_counter() - t0) * 1000.0)
            if r.status_code == 302:
                ok += 1

        await asyncio.gather(*(hit(i) for i in range(n)))
    return ok, lats


def run_outage_phase() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    with httpx.Client(base_url=EDGE_URL, follow_redirects=False, timeout=5.0) as c:
        res = c.post(
            "/v1/shorten",
            json={"long_url": "https://example.com/chaos-resilient"},
            headers={"X-Tenant-Id": "t-chaos"},
        )
        res.raise_for_status()
        code = res.json()["short_code"]

    ok, lats = asyncio.run(_burst_redirects(code, 50))
    lats.sort()
    p95 = lats[int(0.95 * len(lats))]
    assert ok == 50, f"Expected 50/50 302 redirects during outage, got {ok}"
    rconn.set("chaos:last_code", code)
    print(f"CHAOS OUTAGE PHASE OK: code={code} | 50/50 redirects=302 | P95={p95:.2f}ms (analytics-worker DEAD!)")


def run_recovery_phase() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    code = rconn.get("chaos:last_code")
    assert code, "Missing chaos:last_code in Redis"
    deadline = time.time() + 20.0
    stats = {}
    with httpx.Client(base_url=EDGE_URL, timeout=5.0) as c:
        while time.time() < deadline:
            r = c.get(f"/v1/analytics/{code}")
            if r.status_code == 200 and r.json().get("total_clicks", 0) >= 50:
                stats = r.json()
                break
            time.sleep(0.5)
    assert stats.get("total_clicks", 0) >= 50, f"Redpanda catchup failed: {stats}"
    print(
        f"CHAOS RECOVERY PHASE OK: code={code} | total_clicks={stats['total_clicks']} "
        f"| unique_hll={stats['unique_visitors_hll']} (0 lost clicks after worker restart!)"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["outage", "recovery"], default="outage")
    args = parser.parse_args()
    if args.phase == "outage":
        run_outage_phase()
    else:
        run_recovery_phase()


if __name__ == "__main__":
    main()
