"""64-bit Snowflake ID Generator with sequence rollover & clock rollback protection."""

from __future__ import annotations

import threading
import time
from typing import Callable


class ClockRollbackError(RuntimeError):
    pass


class SnowflakeGenerator:
    # 2025-01-01T00:00:00Z in milliseconds
    EPOCH_MS = 1_735_689_600_000
    WORKER_BITS = 10
    SEQ_BITS = 12
    MAX_WORKER_ID = (1 << WORKER_BITS) - 1
    MAX_SEQ = (1 << SEQ_BITS) - 1

    def __init__(
        self,
        worker_id: int,
        clock_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        if not (0 <= worker_id <= self.MAX_WORKER_ID):
            raise ValueError(f"worker_id must be in [0, {self.MAX_WORKER_ID}]")
        self.worker_id = worker_id
        self._clock_ms = clock_ms_fn or (lambda: int(time.time() * 1000))
        self._lock = threading.Lock()
        self._last_ms = -1
        self._seq = 0

    def next_id(self) -> int:
        with self._lock:
            now = self._clock_ms()
            if now < self._last_ms:
                drift = self._last_ms - now
                if drift <= 5:
                    while now < self._last_ms:
                        time.sleep(0.001)
                        now = self._clock_ms()
                else:
                    raise ClockRollbackError(f"Clock moved backwards by {drift}ms")

            if now == self._last_ms:
                self._seq = (self._seq + 1) & self.MAX_SEQ
                if self._seq == 0:
                    while now <= self._last_ms:
                        now = self._clock_ms()
            else:
                self._seq = 0

            self._last_ms = now
            delta = now - self.EPOCH_MS
            return (delta << (self.WORKER_BITS + self.SEQ_BITS)) | (self.worker_id << self.SEQ_BITS) | self._seq
