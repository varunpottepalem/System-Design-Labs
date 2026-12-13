"""Strict TDD (RED phase): Unit tests written BEFORE media service implementations."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.upload_api.abr import build_abr_ladder_plan  # noqa: E402


def test_abr_ladder_plan_generates_adaptive_renditions() -> None:
    raw_bytes = b"MP4-HEADER-" + b"x" * 12_000
    plan = build_abr_ladder_plan(media_id="vid-001", raw_bytes=raw_bytes)
    renditions = [item["rendition"] for item in plan["variants"]]
    assert renditions == ["360p", "720p", "1080p"]
    assert plan["thumbnail_key"].endswith("thumb.jpg")
    # Higher bitrates/sizes should stay ordered 360p <= 720p <= 1080p
    sizes = [len(item["payload"]) for item in plan["variants"]]
    assert sizes[0] <= sizes[1] <= sizes[2]
