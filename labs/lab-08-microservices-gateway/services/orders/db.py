"""Orders Service isolated Postgres DB access (no foreign keys to users_db)."""

from __future__ import annotations

import psycopg


async def init_schema(conn: psycopg.AsyncConnection) -> None:
    async with conn.cursor() as cur:
        await cur.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                item TEXT NOT NULL,
                amount_cents INT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders (user_id);
            """
        )
