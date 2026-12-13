"""Disk-Spilling Out-of-Core State Store (RocksDB-inspired) with State TTL eviction."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


class DiskStateStore:
    """SQLite WAL-backed out-of-core interval join buffer with watermark TTL eviction."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS left_buffer (
                join_key TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_ts REAL NOT NULL,
                payload_json TEXT NOT NULL,
                PRIMARY KEY (join_key, event_id)
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS right_buffer (
                join_key TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_ts REAL NOT NULL,
                payload_json TEXT NOT NULL,
                PRIMARY KEY (join_key, event_id)
            )
            """
        )
        self.conn.commit()

    def put_left(self, join_key: str, event_id: str, event_ts: float, payload: dict[str, Any]) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO left_buffer (join_key, event_id, event_ts, payload_json) VALUES (?, ?, ?, ?)",
            (join_key, event_id, event_ts, json.dumps(payload)),
        )
        self.conn.commit()

    def put_right(self, join_key: str, event_id: str, event_ts: float, payload: dict[str, Any]) -> None:
        self.conn.execute(
            "INSERT OR REPLACE INTO right_buffer (join_key, event_id, event_ts, payload_json) VALUES (?, ?, ?, ?)",
            (join_key, event_id, event_ts, json.dumps(payload)),
        )
        self.conn.commit()

    def find_left_for_click(self, join_key: str, click_ts: float, window_s: float) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT payload_json FROM left_buffer
            WHERE join_key = ? AND event_ts <= ? AND event_ts >= ?
            """,
            (join_key, click_ts, click_ts - window_s),
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def find_right_for_impression(self, join_key: str, imp_ts: float, window_s: float) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT payload_json FROM right_buffer
            WHERE join_key = ? AND event_ts >= ? AND event_ts <= ?
            """,
            (join_key, imp_ts, imp_ts + window_s),
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def evict_expired(self, cutoff_ts: float) -> int:
        c1 = self.conn.execute("DELETE FROM left_buffer WHERE event_ts < ?", (cutoff_ts,)).rowcount
        c2 = self.conn.execute("DELETE FROM right_buffer WHERE event_ts < ?", (cutoff_ts,)).rowcount
        self.conn.commit()
        return c1 + c2

    def count_buffered(self) -> int:
        l_cnt = self.conn.execute("SELECT COUNT(*) FROM left_buffer").fetchone()[0]
        r_cnt = self.conn.execute("SELECT COUNT(*) FROM right_buffer").fetchone()[0]
        return int(l_cnt + r_cnt)

    def close(self) -> None:
        self.conn.close()
