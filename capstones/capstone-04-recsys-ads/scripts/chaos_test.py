"""Chaos verification: SIGKILL Redis feature store during feed flood -> graceful degradation + recovery."""

from __future__ import annotations

import argparse
import asyncio
import os
import time

import httpx

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")


async def _flood_feed(n: int) -> tuple[int, list[float], list[str]]:
    ok = 0
    lats: list[float] = []
    modes: list[str] = []
    async with httpx.AsyncClient(base_url=EDGE_URL, timeout=5.0) as ac:
        async def req(idx: int) -> None:
            nonlocal ok
            t0 = time.perf_counter()
            r = await ac.get(f"/v1/feed/user-{idx % 5}")
            lats.append((time.perf_counter() - t0) * 1000.0)
            if r.status_code == 200:
                ok += 1
                modes.append(r.json().get("feature_store_mode", ""))

        await asyncio.gather(*(req(i) for i in range(n)))
    return ok, lats, modes


def run_outage_phase() -> None:
    ok, lats, modes = asyncio.run(_flood_feed(30))
    lats.sort()
    p95 = lats[int(0.95 * len(lats))]
    assert ok == 30, f"Expected 30/30 graceful degraded 200 OK feeds, got {ok}"
    assert "fallback_priors" in modes
    assert p95 < 250.0
    print(f"CHAOS OUTAGE PHASE OK: 30/30 feeds=200 OK (mode=fallback_priors) | P95={p95:.2f}ms while Redis DEAD!")


def run_recovery_phase() -> None:
    deadline = time.time() + 15.0
    mode = ""
    with httpx.Client(base_url=EDGE_URL, timeout=5.0) as c:
        while time.time() < deadline:
            r = c.get("/v1/feed/user-1")
            if r.status_code == 200 and r.json().get("feature_store_mode") == "redis_online":
                mode = "redis_online"
                break
            time.sleep(0.4)
    assert mode == "redis_online", "Feed failed to reconnect to recovered Redis"
    print("CHAOS RECOVERY PHASE OK: feed automatically restored feature_store_mode=redis_online!")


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
