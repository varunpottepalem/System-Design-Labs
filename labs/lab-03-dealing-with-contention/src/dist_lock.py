"""Redis Distributed Lock Lease + Monotonic Fencing Tokens to block zombie writers."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import psycopg
import redis


@dataclass(frozen=True)
class Lease:
    resource: str
    owner_token: str
    fencing_token: int


class DistributedLockManager:
    def __init__(self, redis_client: redis.Redis) -> None:
        self.r = redis_client

    def acquire(self, resource: str, ttl_ms: int = 500) -> Lease | None:
        lock_key = f"lock:{resource}"
        fence_key = f"fence:{resource}"
        owner_token = uuid.uuid4().hex
        acquired = self.r.set(lock_key, owner_token, nx=True, px=ttl_ms)
        if not acquired:
            return None
        # Monotonically increasing fencing token issued upon lock acquisition
        fencing_token = int(self.r.incr(fence_key))
        return Lease(resource=resource, owner_token=owner_token, fencing_token=fencing_token)

    def release(self, lease: Lease) -> bool:
        # Safe atomic release: only delete if we still own the lock value
        lua = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
            return redis.call("del", KEYS[1])
        else
            return 0
        end
        """
        return bool(self.r.eval(lua, 1, f"lock:{lease.resource}", lease.owner_token))


def write_with_fencing(dsn: str, item_id: int, writer: str, token: int, enforce_fence: bool = True) -> bool:
    """Write to Postgres, rejecting stale fencing tokens when enforce_fence=True."""
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            if enforce_fence:
                cur.execute(
                    """
                    UPDATE inventory
                    SET fencing_token = %s, last_writer = %s
                    WHERE id = %s AND fencing_token < %s
                    """,
                    (token, writer, item_id, token),
                )
            else:
                cur.execute(
                    "UPDATE inventory SET fencing_token = %s, last_writer = %s WHERE id = %s",
                    (token, writer, item_id),
                )
            accepted = cur.rowcount == 1
        conn.commit()
    return accepted
