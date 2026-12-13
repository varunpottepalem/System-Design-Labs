"""Lease-Based Leader Election Worker with Redis TTL Leases + Postgres Monotonic Fencing."""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from contextlib import asynccontextmanager
from typing import Any

import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI
from pydantic import BaseModel

from shared.logging_utils import get_logger

WORKER_NAME = os.getenv("WORKER_NAME", "worker-1")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
LOCK_KEY = "lock:leader"
FENCE_KEY = "fence:leader"
LEASE_TTL_MS = 1500

logger = get_logger(f"leader:{WORKER_NAME}")

RENEW_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
else
    return 0
end
"""

RELEASE_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

state: dict[str, Any] = {
    "is_leader": False,
    "owner_token": uuid.uuid4().hex,
    "fencing_token": 0,
}


class FencedWriteReq(BaseModel):
    writer_id: str
    fencing_token: int


def execute_fenced_write(writer_id: str, token: int) -> bool:
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO leader_commits (id, leader_id, fencing_token, term_writes, updated_at)
                VALUES (1, %s, %s, 1, NOW())
                ON CONFLICT (id) DO UPDATE
                SET leader_id = EXCLUDED.leader_id,
                    fencing_token = EXCLUDED.fencing_token,
                    term_writes = CASE WHEN leader_commits.leader_id = EXCLUDED.leader_id
                                       THEN leader_commits.term_writes + 1
                                       ELSE 1 END,
                    updated_at = NOW()
                WHERE leader_commits.fencing_token <= EXCLUDED.fencing_token
                """,
                (writer_id, token),
            )
            accepted = cur.rowcount == 1
        conn.commit()
    return accepted


async def _election_loop(app: FastAPI) -> None:
    renew_script = app.state.redis.register_script(RENEW_LUA)
    while True:
        try:
            if state["is_leader"]:
                renewed = await renew_script(keys=[LOCK_KEY], args=[state["owner_token"], LEASE_TTL_MS])
                if not renewed:
                    state["is_leader"] = False
                    logger.warning("Lost leadership lease")
            if not state["is_leader"]:
                acquired = await app.state.redis.set(LOCK_KEY, state["owner_token"], nx=True, px=LEASE_TTL_MS)
                if acquired:
                    token = int(await app.state.redis.incr(FENCE_KEY))
                    state["is_leader"] = True
                    state["fencing_token"] = token
                    logger.info("Acquired leadership", extra={"extra_fields": {"fencing_token": token}})

            if state["is_leader"]:
                await asyncio.to_thread(execute_fenced_write, WORKER_NAME, state["fencing_token"])
        except Exception as exc:
            logger.warning("Election loop error", extra={"extra_fields": {"err": str(exc)}})
        await asyncio.sleep(0.25)


@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(9911)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS leader_commits (
                    id INT PRIMARY KEY,
                    leader_id TEXT NOT NULL,
                    fencing_token BIGINT NOT NULL,
                    term_writes INT NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute("SELECT pg_advisory_unlock(9911)")

    app.state.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    task = asyncio.create_task(_election_loop(app))
    logger.info("Leader worker started")
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        if state["is_leader"]:
            with contextlib.suppress(Exception):
                release_script = app.state.redis.register_script(RELEASE_LUA)
                await release_script(keys=[LOCK_KEY], args=[state["owner_token"]])
        await app.state.redis.aclose()


app = FastAPI(title="Lab 11 Leader Election Worker", lifespan=lifespan)


@app.get("/health/live")
async def health_live() -> dict:
    return {"status": "alive", "worker": WORKER_NAME}


@app.get("/health/ready")
async def health_ready() -> dict:
    await app.state.redis.ping()
    return {"status": "ready", "worker": WORKER_NAME}


@app.get("/status")
async def get_status() -> dict:
    return {
        "worker": WORKER_NAME,
        "is_leader": state["is_leader"],
        "fencing_token": state["fencing_token"],
    }


@app.get("/db-commit")
def get_db_commit() -> dict:
    with psycopg.connect(POSTGRES_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT leader_id, fencing_token, term_writes FROM leader_commits WHERE id = 1")
            row = cur.fetchone()
    if row is None:
        return {"leader_id": None, "fencing_token": 0, "term_writes": 0}
    return {"leader_id": row[0], "fencing_token": row[1], "term_writes": row[2]}


@app.post("/fenced-write-attempt")
def fenced_write_attempt(req: FencedWriteReq) -> dict:
    accepted = execute_fenced_write(req.writer_id, req.fencing_token)
    return {"accepted": accepted, "writer_id": req.writer_id, "fencing_token": req.fencing_token}
