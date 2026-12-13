"""Chaos failover verification: kill active leader and verify fenced standby takeover."""

from __future__ import annotations

import argparse
import os
import time

import httpx

WORKERS = {
    "worker-1": os.getenv("WORKER_1_URL", "http://worker-1:8002"),
    "worker-2": os.getenv("WORKER_2_URL", "http://worker-2:8002"),
    "worker-3": os.getenv("WORKER_3_URL", "http://worker-3:8002"),
}


def find_leader(exclude: str = "") -> dict:
    for name, url in WORKERS.items():
        if name == exclude:
            continue
        try:
            s = httpx.get(f"{url}/status", timeout=1.5).json()
            if s["is_leader"]:
                return s
        except Exception:
            pass
    return {}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["check", "verify"], required=True)
    parser.add_argument("--killed", default="")
    parser.add_argument("--prev-token", type=int, default=0)
    args = parser.parse_args()

    if args.phase == "check":
        leader = {}
        for _ in range(15):
            leader = find_leader()
            if leader:
                break
            time.sleep(0.25)
        assert leader, "No leader elected"
        print(f"ACTIVE_LEADER={leader['worker']} FENCING_TOKEN={leader['fencing_token']}")
        return

    t0 = time.perf_counter()
    new_leader = {}
    for _ in range(30):
        cand = find_leader(exclude=args.killed)
        if cand and cand["fencing_token"] > args.prev_token:
            new_leader = cand
            break
        time.sleep(0.2)
    assert new_leader, "Standby failed to take over leadership"
    takeover_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    time.sleep(0.4)
    surviving_url = WORKERS[new_leader["worker"]]
    db_state = httpx.get(f"{surviving_url}/db-commit", timeout=2.0).json()
    stale = httpx.post(
        f"{surviving_url}/fenced-write-attempt",
        json={"writer_id": args.killed, "fencing_token": args.prev_token},
        timeout=2.0,
    ).json()
    assert stale["accepted"] is False
    print(
        f"Killed={args.killed} (token={args.prev_token}) -> New leader={new_leader['worker']} "
        f"(token={new_leader['fencing_token']}) in {takeover_ms} ms"
    )
    print(f"  Postgres leader_commits={db_state} | stale write from {args.killed} accepted={stale['accepted']}")


if __name__ == "__main__":
    main()
