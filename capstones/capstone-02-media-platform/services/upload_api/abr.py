"""Adaptive Bitrate (ABR) rendition planner for raw uploaded media."""

from __future__ import annotations

import hashlib


def build_abr_ladder_plan(media_id: str, raw_bytes: bytes) -> dict:
    """Create 360p, 720p, and 1080p segment payloads plus thumbnail key."""
    digest = hashlib.sha256(raw_bytes).hexdigest()[:12]
    base_len = max(128, len(raw_bytes))
    variants = []
    for rendition, ratio in (("360p", 0.25), ("720p", 0.50), ("1080p", 0.85)):
        size = max(64, int(base_len * ratio))
        header = f"ABR-{rendition}-{media_id}-{digest}:".encode()
        payload = (header + b"V" * size)[:size]
        variants.append(
            {
                "rendition": rendition,
                "s3_key": f"transcoded/{media_id}/{rendition}.mp4",
                "payload": payload,
            }
        )
    return {
        "media_id": media_id,
        "thumbnail_key": f"transcoded/{media_id}/thumb.jpg",
        "thumbnail_payload": f"JPEG-THUMB-{media_id}-{digest}".encode(),
        "variants": variants,
    }
