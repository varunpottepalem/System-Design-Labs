"""Single-row lock contention vs. Sharded Counters + Windowed Batch Flushing."""

from __future__ import annotations

import random
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import psycopg


@dataclass(frozen=True)
class CounterBenchResult:
    mode: str
    total_increments: int
    final_sum: int
    wall_ms: float
    ops_per_sec: float


def benchmark_single_row(dsn: str, total_increments: int = 1500, workers: int = 30) -> CounterBenchResult:
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO single_counter (metric_id, count) VALUES ('viral_post', 0) "
                "ON CONFLICT (metric_id) DO UPDATE SET count = 0"
            )

    local = threading.local()

    def get_conn() -> psycopg.Connection:
        if not hasattr(local, "conn"):
            local.conn = psycopg.connect(dsn, autocommit=True)
        return local.conn

    def inc_one(_: int) -> None:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("UPDATE single_counter SET count = count + 1 WHERE metric_id = 'viral_post'")

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(inc_one, range(total_increments)))
    wall_ms = (time.perf_counter() - started) * 1000.0

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count FROM single_counter WHERE metric_id = 'viral_post'")
            final_sum = int(cur.fetchone()[0])

    return CounterBenchResult(
        mode="single_row_lock",
        total_increments=total_increments,
        final_sum=final_sum,
        wall_ms=round(wall_ms, 1),
        ops_per_sec=round(total_increments / (wall_ms / 1000.0), 1),
    )


def benchmark_sharded_windowed(
    dsn: str,
    total_increments: int = 1500,
    workers: int = 30,
    num_shards: int = 16,
    flush_batch_size: int = 250,
) -> CounterBenchResult:
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM sharded_counters WHERE metric_id = 'viral_post'")
            for s in range(num_shards):
                cur.execute(
                    "INSERT INTO sharded_counters (metric_id, shard_id, count) VALUES ('viral_post', %s, 0)",
                    (s,),
                )

    lock = threading.Lock()
    buffer: Counter[int] = Counter()
    pending = 0

    def flush_deltas(deltas: dict[int, int]) -> None:
        if not deltas:
            return
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                for shard_id, delta in deltas.items():
                    cur.execute(
                        "UPDATE sharded_counters SET count = count + %s WHERE metric_id = 'viral_post' AND shard_id = %s",
                        (delta, shard_id),
                    )

    def inc_buffered(_: int) -> None:
        nonlocal pending
        shard_id = random.randrange(num_shards)
        to_flush: dict[int, int] | None = None
        with lock:
            buffer[shard_id] += 1
            pending += 1
            if pending >= flush_batch_size:
                to_flush = dict(buffer)
                buffer.clear()
                pending = 0
        if to_flush is not None:
            flush_deltas(to_flush)

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(inc_buffered, range(total_increments)))
    with lock:
        rem = dict(buffer)
        buffer.clear()
    flush_deltas(rem)
    wall_ms = (time.perf_counter() - started) * 1000.0

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT SUM(count) FROM sharded_counters WHERE metric_id = 'viral_post'")
            final_sum = int(cur.fetchone()[0])

    return CounterBenchResult(
        mode=f"sharded({num_shards})+window_batch({flush_batch_size})",
        total_increments=total_increments,
        final_sum=final_sum,
        wall_ms=round(wall_ms, 1),
        ops_per_sec=round(total_increments / (wall_ms / 1000.0), 1),
    )
