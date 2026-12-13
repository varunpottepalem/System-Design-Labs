"""Concurrency control strategies: Naive, Optimistic CAS, Pessimistic FOR UPDATE, Serializable, TTL Holds, Idempotency."""

from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass

import psycopg
from psycopg.errors import SerializationFailure


@dataclass
class ContentionResult:
    strategy: str
    winners: int
    conflicts_or_retries: int
    final_stock: int
    oversold: bool


def reset_inventory(dsn: str, item_id: int = 1, stock: int = 1) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO inventory (id, name, stock, version, fencing_token, last_writer)
                VALUES (%s, 'VIP Concert Ticket', %s, 1, 0, '')
                ON CONFLICT (id) DO UPDATE
                SET stock = EXCLUDED.stock, version = 1, fencing_token = 0, last_writer = ''
                """,
                (item_id, stock),
            )


def buy_naive(dsn: str, item_id: int = 1) -> bool:
    """Deliberately buggy read-modify-write under READ COMMITTED without locks."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT stock FROM inventory WHERE id = %s", (item_id,))
            stock = cur.fetchone()[0]
            if stock < 1:
                return False
            time.sleep(0.015)  # Race window between read and write
            cur.execute("UPDATE inventory SET stock = %s WHERE id = %s", (stock - 1, item_id))
        conn.commit()
    return True


def buy_pessimistic(dsn: str, item_id: int = 1) -> bool:
    """Row-level lock via SELECT ... FOR UPDATE serializes concurrent buyers."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT stock FROM inventory WHERE id = %s FOR UPDATE", (item_id,))
            stock = cur.fetchone()[0]
            if stock < 1:
                conn.rollback()
                return False
            time.sleep(0.005)
            cur.execute("UPDATE inventory SET stock = stock - 1, version = version + 1 WHERE id = %s", (item_id,))
        conn.commit()
    return True


def buy_optimistic_cas(dsn: str, item_id: int = 1, max_retries: int = 5) -> tuple[bool, int]:
    """Compare-And-Swap (CAS) on version column; returns (won, cas_retries)."""
    retries = 0
    for _ in range(max_retries):
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT stock, version FROM inventory WHERE id = %s", (item_id,))
                stock, version = cur.fetchone()
                if stock < 1:
                    return False, retries
                time.sleep(0.005)
                cur.execute(
                    """
                    UPDATE inventory
                    SET stock = stock - 1, version = version + 1
                    WHERE id = %s AND version = %s AND stock >= 1
                    """,
                    (item_id, version),
                )
                if cur.rowcount == 1:
                    conn.commit()
                    return True, retries
            conn.rollback()
        retries += 1
        time.sleep(random.uniform(0.002, 0.008))
    return False, retries


def buy_serializable(dsn: str, item_id: int = 1, max_retries: int = 5) -> tuple[bool, int]:
    """Use Postgres SERIALIZABLE isolation; retry on 40001 serialization failures."""
    retries = 0
    for _ in range(max_retries):
        try:
            with psycopg.connect(dsn) as conn:
                conn.isolation_level = psycopg.IsolationLevel.SERIALIZABLE
                with conn.cursor() as cur:
                    cur.execute("SELECT stock FROM inventory WHERE id = %s", (item_id,))
                    stock = cur.fetchone()[0]
                    if stock < 1:
                        return False, retries
                    time.sleep(0.005)
                    cur.execute("UPDATE inventory SET stock = stock - 1, version = version + 1 WHERE id = %s", (item_id,))
                conn.commit()
                return True, retries
        except SerializationFailure:
            retries += 1
            time.sleep(random.uniform(0.002, 0.008))
    return False, retries


def hold_seat_ttl(dsn: str, seat_id: int, owner: str, ttl_seconds: float) -> bool:
    """Atomically acquire a seat hold if AVAILABLE or if previous hold's TTL expired."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE seat_holds
                SET status = 'HELD',
                    hold_owner = %s,
                    hold_expires_at = NOW() + (%s * INTERVAL '1 second'),
                    version = version + 1
                WHERE seat_id = %s
                  AND (status = 'AVAILABLE' OR (status = 'HELD' AND hold_expires_at < NOW()))
                """,
                (owner, ttl_seconds, seat_id),
            )
            won = cur.rowcount == 1
        conn.commit()
    return won


def confirm_seat_idempotent(dsn: str, seat_id: int, owner: str, idem_key: str) -> dict:
    """Confirm held seat exactly once per idempotency key; reject key reuse with mismatched payload."""
    req_hash = hashlib.sha256(f"{seat_id}:{owner}".encode()).hexdigest()
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT request_hash, response_json FROM idempotency_keys WHERE idem_key = %s", (idem_key,))
            existing = cur.fetchone()
            if existing is not None:
                if existing[0] != req_hash:
                    return {"status": "422_KEY_PAYLOAD_MISMATCH", "replayed": False}
                return {**existing[1], "replayed": True}

            cur.execute(
                """
                UPDATE seat_holds
                SET status = 'SOLD', version = version + 1
                WHERE seat_id = %s AND status = 'HELD' AND hold_owner = %s AND hold_expires_at >= NOW()
                RETURNING version
                """,
                (seat_id, owner),
            )
            row = cur.fetchone()
            if row is None:
                conn.rollback()
                return {"status": "409_HOLD_EXPIRED_OR_NOT_OWNED", "replayed": False}

            receipt = {"status": "200_SOLD", "seat_id": seat_id, "owner": owner, "version": row[0]}
            cur.execute(
                "INSERT INTO idempotency_keys (idem_key, request_hash, response_json) VALUES (%s, %s, %s)",
                (idem_key, req_hash, json.dumps(receipt)),
            )
        conn.commit()
    return {**receipt, "replayed": False}
