"""Strict TDD tests for Snowflake 64-bit IDs, Sequence Rollover, Clock Guard & Fenced Leader Election."""

from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest

ID_GEN_URL = os.getenv("ID_GEN_URL", "http://id-gen:8001")
WORKER_URLS = [
    os.getenv("WORKER_1_URL", "http://worker-1:8002"),
    os.getenv("WORKER_2_URL", "http://worker-2:8002"),
    os.getenv("WORKER_3_URL", "http://worker-3:8002"),
]


@pytest.fixture(scope="module", autouse=True)
def wait_for_services() -> None:
    for url in [ID_GEN_URL, *WORKER_URLS]:
        for _ in range(30):
            try:
                if httpx.get(f"{url}/health/ready", timeout=2.0).status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.3)


def test_snowflake_uniqueness_monotonicity_and_worker_bits() -> None:
    def fetch_one(_: int) -> int:
        r = httpx.get(f"{ID_GEN_URL}/ids/next", timeout=3.0)
        assert r.status_code == 200
        data = r.json()
        assert data["worker_id"] == 7
        return int(data["id"])

    with ThreadPoolExecutor(max_workers=20) as pool:
        ids = list(pool.map(fetch_one, range(400)))

    assert len(set(ids)) == 400
    assert all(0 < i < (1 << 63) for i in ids)
    # Extract worker_id bits [21..12]
    assert all(((i >> 12) & 0x3FF) == 7 for i in ids)


def test_snowflake_sequence_rollover_and_clock_rollback_guard() -> None:
    # 5,000 IDs in one batch exceeds 4,096/ms -> forces sequence rollover to next millisecond!
    r = httpx.get(f"{ID_GEN_URL}/ids/batch?count=5000", timeout=5.0)
    assert r.status_code == 200
    ids = r.json()["ids"]
    assert len(ids) == 5000
    assert len(set(ids)) == 5000
    assert ids == sorted(ids)  # Strictly increasing!

    # Clock rollback guard rejects large backward clock jump cleanly (503)
    rb = httpx.post(f"{ID_GEN_URL}/ids/test-rollback?drift_ms=25", timeout=3.0)
    assert rb.status_code == 503


def test_single_leader_invariant_and_fencing_token_rejection() -> None:
    # Wait briefly for one worker to acquire lease & write to Postgres
    leaders = []
    for _ in range(15):
        statuses = [httpx.get(f"{u}/status", timeout=2.0).json() for u in WORKER_URLS]
        leaders = [s for s in statuses if s["is_leader"]]
        if len(leaders) == 1 and leaders[0]["fencing_token"] >= 1:
            break
        time.sleep(0.25)

    assert len(leaders) == 1
    current_token = leaders[0]["fencing_token"]
    assert current_token >= 1

    # Give leader one heartbeat tick to persist current_token in Postgres
    time.sleep(0.4)

    # Attempt a stale zombie write with token = current_token - 1 -> MUST be rejected!
    stale = httpx.post(
        f"{WORKER_URLS[0]}/fenced-write-attempt",
        json={"writer_id": "zombie-old-leader", "fencing_token": current_token - 1},
        timeout=3.0,
    )
    assert stale.status_code == 200
    assert stale.json()["accepted"] is False
