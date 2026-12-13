"""Strict TDD (RED phase): Unit tests written BEFORE service implementations."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.shortener_svc.snowflake import (  # noqa: E402
    SnowflakeGenerator,
    decode_base62,
    encode_base62,
)
from services.analytics_worker.cms import CountMinSketch  # noqa: E402


def test_base62_roundtrip_and_length() -> None:
    for val in (0, 1, 61, 62, 123456789, (1 << 62) - 1):
        encoded = encode_base62(val)
        assert 1 <= len(encoded) <= 11
        assert decode_base62(encoded) == val


def test_snowflake_uniqueness_across_workers() -> None:
    g1 = SnowflakeGenerator(worker_id=1)
    g2 = SnowflakeGenerator(worker_id=2)
    ids_1 = [g1.next_id() for _ in range(500)]
    ids_2 = [g2.next_id() for _ in range(500)]
    assert ids_1 == sorted(set(ids_1))
    assert len(set(ids_1) | set(ids_2)) == 1000
    assert all(len(encode_base62(x)) <= 11 for x in ids_1)


def test_count_min_sketch_bounds() -> None:
    cms = CountMinSketch(width=256, depth=4, seed=7)
    for _ in range(150):
        cms.add("hot_code")
    for i in range(40):
        cms.add(f"tail_{i}")
    est_hot = cms.estimate("hot_code")
    est_tail = cms.estimate("tail_0")
    assert 150 <= est_hot <= 165
    assert 1 <= est_tail <= 10
