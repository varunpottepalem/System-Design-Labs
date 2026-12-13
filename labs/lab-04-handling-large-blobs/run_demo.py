"""Lab 4 Verification & Break-It Chaos Runner: Resumable Multipart Presigned Upload + ABR Transcode."""

from __future__ import annotations

import os
import time

import httpx

API_URL = os.getenv("API_URL", "http://api:8000")
MB = 1024 * 1024


def wait_for_api() -> None:
    for _ in range(30):
        try:
            r = httpx.get(f"{API_URL}/media/nonexistent", timeout=2.0)
            if r.status_code in (200, 404):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not become ready")


def main() -> None:
    wait_for_api()
    print("=" * 72)
    print("LAB 4: PATTERN — HANDLING LARGE BLOBS & MEDIA PIPELINES")
    print("=" * 72)

    # 12 MB binary payload split into S3-valid parts: 5 MB, 5 MB, 2 MB
    chunks = [b"A" * (5 * MB), b"B" * (5 * MB), b"C" * (2 * MB)]
    total_mb = sum(len(c) for c in chunks) / MB

    print(f"\n[1] INIT PRESIGNED MULTIPART UPLOAD ({total_mb:.0f} MB in {len(chunks)} chunks)")
    init_resp = httpx.post(
        f"{API_URL}/uploads/init",
        json={"owner_id": "creator-42", "filename": "demo-4k.mp4", "num_parts": len(chunks)},
        timeout=10.0,
    ).json()
    asset_id = init_resp["asset_id"]
    rss_before = init_resp["api_rss_mb"]
    part_url_map = {p["part_number"]: p["url"] for p in init_resp["parts"]}
    print(f"  asset_id={asset_id} | API RSS before={rss_before} MB | got {len(part_urls := part_url_map)} presigned URLs")

    print("\n[2] BREAK IT: CLIENT UPLOADS PART 1 DIRECTLY TO MINIO, THEN CRASHES MID-UPLOAD")
    put1 = httpx.put(part_urls[1], content=chunks[0], timeout=20.0)
    etag1 = put1.headers["ETag"].strip('"')
    httpx.post(
        f"{API_URL}/uploads/{asset_id}/parts",
        json={"part_number": 1, "etag": etag1, "size_bytes": len(chunks[0])},
        timeout=10.0,
    )
    print(f"  Uploaded Part 1 (5 MB) directly to MinIO (ETag={etag1[:10]}...) -> SIMULATED CLIENT CRASH!")

    print("\n[3] RESUME UPLOAD: QUERY ALREADY-UPLOADED PARTS & SEND ONLY REMAINING PARTS")
    state = httpx.get(f"{API_URL}/uploads/{asset_id}/parts", timeout=10.0).json()
    already_done = {p["part_number"] for p in state["uploaded_parts"]}
    print(f"  Resumed client sees already_done={sorted(already_done)} -> skipping Part 1!")

    for part_num in range(1, len(chunks) + 1):
        if part_num in already_done:
            continue
        put_resp = httpx.put(part_urls[part_num], content=chunks[part_num - 1], timeout=20.0)
        etag = put_resp.headers["ETag"].strip('"')
        httpx.post(
            f"{API_URL}/uploads/{asset_id}/parts",
            json={"part_number": part_num, "etag": etag, "size_bytes": len(chunks[part_num - 1])},
            timeout=10.0,
        )
        print(f"  Resumed & uploaded Part {part_num} ({len(chunks[part_num - 1]) / MB:.0f} MB) directly to MinIO")

    comp = httpx.post(f"{API_URL}/uploads/{asset_id}/complete", timeout=15.0).json()
    print(
        f"  Completed Multipart Upload -> status={comp['status']} | size={comp['size_bytes'] / MB:.0f} MB "
        f"| API RSS after={comp['api_rss_mb']} MB (delta={comp['api_rss_mb'] - rss_before:.2f} MB — ZERO binary proxying!)"
    )

    print("\n[4] ASYNC REDPANDA TRANSCODER DAG & PRESIGNED DOWNLOAD")
    media = {}
    for _ in range(30):
        media = httpx.get(f"{API_URL}/media/{asset_id}", timeout=10.0).json()
        if media["status"] == "READY":
            break
        time.sleep(0.4)

    print(f"  Worker finished -> status={media['status']} | profiles={list(media['renditions']['profiles'].keys())}")
    manifest_text = httpx.get(media["presigned_manifest_url"], timeout=10.0).text
    print("  Downloaded master.m3u8 directly from MinIO via Presigned URL:")
    for line in manifest_text.splitlines():
        print(f"    {line}")


if __name__ == "__main__":
    main()
