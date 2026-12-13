"""Chaos verification: SIGKILL transcode-worker mid-queue -> restart -> 100% READY."""

from __future__ import annotations

import argparse
import os
import time

import httpx
import redis

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


def run_outage_phase() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    ids: list[str] = []
    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        for i in range(5):
            init = c.post(
                "/v1/uploads/init",
                json={"owner_id": "chaos", "title": f"Chaos Stream {i}", "tags": ["chaos"]},
            )
            init.raise_for_status()
            mid = init.json()["media_id"]
            put = httpx.put(init.json()["presigned_put_url"], content=f"VIDEO-BYTES-{i}".encode() * 100)
            put.raise_for_status()
            comp = c.post(f"/v1/uploads/{mid}/complete")
            comp.raise_for_status()
            assert comp.json()["status"] == "PROCESSING"
            ids.append(mid)

    rconn.set("chaos:media_ids", ",".join(ids))
    print(f"CHAOS OUTAGE PHASE OK: queued {len(ids)} uploads cleanly while transcode-worker DEAD -> {ids}")


def run_recovery_phase() -> None:
    rconn = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    raw = rconn.get("chaos:media_ids")
    assert raw
    ids = raw.split(",")

    deadline = time.time() + 25.0
    ready_count = 0
    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        while time.time() < deadline:
            ready_count = 0
            for mid in ids:
                r = c.get(f"/v1/media/{mid}")
                if r.status_code == 200 and r.json()["status"] == "READY":
                    ready_count += 1
            if ready_count == len(ids):
                break
            time.sleep(0.5)

    assert ready_count == len(ids), f"Only {ready_count}/{len(ids)} reached READY"
    print(f"CHAOS RECOVERY PHASE OK: {ready_count}/{len(ids)} transcoded to READY in MinIO after worker restart!")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["outage", "recovery"], default="outage")
    args = parser.parse_args()
    if args.phase == "outage":
        run_outage_phase()
    else:
        run_recovery_phase()


if __name__ == "__main__":
    main()
