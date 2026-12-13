"""Distributed Snowflake 64-bit ID generator and Base62 URL encoder."""

from __future__ import annotations

import threading
import time

ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
BASE = len(ALPHABET)
CHAR_TO_IDX = {ch: i for i, ch in enumerate(ALPHABET)}

# Custom epoch: 2025-01-01T00:00:00Z in ms
CUSTOM_EPOCH_MS = 1_735_689_600_000


def encode_base62(num: int) -> str:
    if num < 0:
        raise ValueError("Cannot Base62 encode negative integers")
    if num == 0:
        return ALPHABET[0]
    chars: list[str] = []
    n = num
    while n > 0:
        n, rem = divmod(n, BASE)
        chars.append(ALPHABET[rem])
    return "".join(reversed(chars))


def decode_base62(code: str) -> int:
    if not code:
        raise ValueError("Empty Base62 string")
    val = 0
    for ch in code:
        if ch not in CHAR_TO_IDX:
            raise ValueError(f"Invalid Base62 character: {ch}")
        val = val * BASE + CHAR_TO_IDX[ch]
    return val


class SnowflakeGenerator:
    """Thread-safe 64-bit ID: 41-bit timestamp | 10-bit worker_id | 12-bit sequence."""

    def __init__(self, worker_id: int = 0) -> None:
        if not (0 <= worker_id < 1024):
            raise ValueError("worker_id must be in 0..1023")
        self.worker_id = worker_id
        self._lock = threading.Lock()
        self._last_ms = -1
        self._seq = 0

    @staticmethod
    def _now_ms() -> int:
        return int(time.time() * 1000)

    def next_id(self) -> int:
        with self._lock:
            now_ms = self._now_ms()
            if now_ms < self._last_ms:
                now_ms = self._last_ms
            if now_ms == self._last_ms:
                self._seq = (self._seq + 1) & 0xFFF
                if self._seq == 0:
                    while now_ms <= self._last_ms:
                        now_ms = self._now_ms()
            else:
                self._seq = 0
            self._last_ms = now_ms
            ts_part = (now_ms - CUSTOM_EPOCH_MS) << 22
            worker_part = (self.worker_id & 0x3FF) << 12
            return ts_part | worker_part | self._seq
