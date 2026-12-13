"""Lab 3 Verification & Break-It Chaos Suite."""

from __future__ import annotations

import os
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg
import redis

from src.booking import (
    buy_naive,
    buy_optimistic_cas,
    buy_pessimistic,
    buy_serializable,
    confirm_seat_idempotent,
    hold_seat_ttl,
    reset_inventory,
)
from src.dist_lock import DistributedLockManager, write_with_fencing

DSN = os.getenv("POSTGRES_DSN", "postgresql://sysdesign:sysdesign@localhost:5432/contention")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def get_stock(item_id: int = 1) -> int:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT stock FROM inventory WHERE id = %s", (item_id,))
            return int(cur.fetchone()[0])


def demo_1_race_and_locking() -> None:
    print("\n[1] BREAK IT: 30 CONCURRENT WORKERS FIGHTING FOR LAST 1 TICKET (stock=1)")

    # 1. Naive (Read-Modify-Write)
    reset_inventory(DSN, stock=1)
    with ThreadPoolExecutor(max_workers=30) as pool:
        results = list(pool.map(lambda _: buy_naive(DSN), range(30)))
    winners = sum(1 for ok in results if ok)
    print(f"  Naive (no lock)      -> winners={winners:2d} | final_stock={get_stock():2d} | OVERSOLD={winners > 1}")

    # 2. Optimistic CAS
    reset_inventory(DSN, stock=1)
    with ThreadPoolExecutor(max_workers=30) as pool:
        res = list(pool.map(lambda _: buy_optimistic_cas(DSN), range(30)))
    winners = sum(1 for ok, _ in res if ok)
    retries = sum(r for _, r in res)
    print(f"  Optimistic CAS       -> winners={winners:2d} | final_stock={get_stock():2d} | cas_retries={retries}")

    # 3. Pessimistic FOR UPDATE
    reset_inventory(DSN, stock=1)
    with ThreadPoolExecutor(max_workers=30) as pool:
        results = list(pool.map(lambda _: buy_pessimistic(DSN), range(30)))
    winners = sum(1 for ok in results if ok)
    print(f"  Pessimistic FOR UPD  -> winners={winners:2d} | final_stock={get_stock():2d} | cas_retries=0")

    # 4. SERIALIZABLE Isolation
    reset_inventory(DSN, stock=1)
    with ThreadPoolExecutor(max_workers=30) as pool:
        res = list(pool.map(lambda _: buy_serializable(DSN), range(30)))
    winners = sum(1 for ok, _ in res if ok)
    retries = sum(r for _, r in res)
    print(f"  SERIALIZABLE Isol.   -> winners={winners:2d} | final_stock={get_stock():2d} | 40001_retries={retries}")


def demo_2_ttl_holds_and_idempotency() -> None:
    print("\n[2] TTL RESERVATION HOLDS & IDEMPOTENCY KEYS")
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE seat_holds SET status='AVAILABLE', hold_owner=NULL, hold_expires_at=NULL WHERE seat_id=101")
            cur.execute("DELETE FROM idempotency_keys")

    a_hold = hold_seat_ttl(DSN, seat_id=101, owner="alice", ttl_seconds=0.6)
    b_early = hold_seat_ttl(DSN, seat_id=101, owner="bob", ttl_seconds=5.0)
    print(f"  Alice holds Seat 101 (TTL=0.6s) -> {a_hold} | Bob immediate attempt -> {b_early} (blocked)")

    time.sleep(0.75)  # Alice abandons cart; TTL expires without any cron job
    b_after = hold_seat_ttl(DSN, seat_id=101, owner="bob", ttl_seconds=5.0)
    print(f"  After 0.75s TTL expiry, Bob acquires hold -> {b_after}")

    first = confirm_seat_idempotent(DSN, seat_id=101, owner="bob", idem_key="pay-bob-101")
    retry = confirm_seat_idempotent(DSN, seat_id=101, owner="bob", idem_key="pay-bob-101")
    mismatch = confirm_seat_idempotent(DSN, seat_id=102, owner="bob", idem_key="pay-bob-101")
    print(f"  Confirm #1 (new)       -> {first}")
    print(f"  Confirm #2 (retry)     -> {retry}")
    print(f"  Confirm #3 (bad reuse) -> {mismatch}")


def demo_3_fencing_tokens() -> None:
    print("\n[3] BREAK IT: GC-STALLED ZOMBIE WRITER ON REDIS LOCK -> BLOCKED BY FENCING TOKEN")
    r = redis.from_url(REDIS_URL, decode_responses=True)
    r.delete("lock:item:1", "fence:item:1")
    reset_inventory(DSN, item_id=1, stock=1)
    dlm = DistributedLockManager(r)

    lease_a = dlm.acquire("item:1", ttl_ms=400)
    print(f"  Worker A acquires lock (TTL=400ms, fence_token={lease_a.fencing_token}) -> stalls 550ms (GC pause)...")
    time.sleep(0.55)  # Lock expires!

    lease_b = dlm.acquire("item:1", ttl_ms=2000)
    b_ok = write_with_fencing(DSN, 1, writer="worker-B", token=lease_b.fencing_token, enforce_fence=True)
    print(f"  Worker B acquires lock (fence_token={lease_b.fencing_token}) -> DB write accepted={b_ok}")

    # Stalled Worker A wakes up and attempts stale write!
    a_fenced = write_with_fencing(DSN, 1, writer="worker-A-zombie", token=lease_a.fencing_token, enforce_fence=True)
    print(f"  Zombie Worker A wakes up (stale token={lease_a.fencing_token}) -> DB write accepted={a_fenced} (BLOCKED!)")

    # Contrast: if storage did NOT check fencing tokens, zombie A would overwrite B:
    a_unfenced = write_with_fencing(DSN, 1, writer="worker-A-zombie", token=lease_a.fencing_token, enforce_fence=False)
    print(f"  Without fencing check -> Zombie Worker A overwrites DB accepted={a_unfenced} (CORRUPTED!)")


def main() -> None:
    print("=" * 72)
    print("LAB 3: PATTERN — DEALING WITH CONTENTION")
    print("=" * 72)
    demo_1_race_and_locking()
    demo_2_ttl_holds_and_idempotency()
    demo_3_fencing_tokens()


if __name__ == "__main__":
    main()
