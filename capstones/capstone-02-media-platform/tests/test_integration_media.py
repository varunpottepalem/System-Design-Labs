"""Strict TDD (RED phase): Integration tests written BEFORE MinIO/Redpanda stack."""

from __future__ import annotations

import json
import os
import time

import httpx
import pytest

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")


def _wait_for_edge(timeout_s: float = 25.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = httpx.get(f"{EDGE_URL}/healthz", timeout=2.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("Edge Nginx gateway did not become ready")


@pytest.fixture(scope="module", autouse=True)
def edge_ready() -> None:
    _wait_for_edge()


def test_presigned_upload_transcode_sse_search_and_manifest_cache() -> None:
    raw_video = b"MP4-RAW-STREAM-" + (b"0123456789ABCDEF" * 2048)  # ~32 KB binary stream

    with httpx.Client(base_url=EDGE_URL, timeout=15.0) as client:
        # 1. Init upload -> API returns MinIO presigned PUT URL (zero video bytes sent to API!)
        init_r = client.post(
            "/v1/uploads/init",
            json={
                "owner_id": "creator-42",
                "title": "Distributed Raft Consensus Deep Dive",
                "tags": ["dist-sys", "raft"],
                "content_type": "video/mp4",
            },
        )
        assert init_r.status_code == 201
        body = init_r.json()
        media_id = body["media_id"]
        put_url = body["presigned_put_url"]
        assert "minio:9000" in put_url

        # 2. Client uploads directly to MinIO (bypassing upload-api!)
        s3_put = httpx.put(put_url, content=raw_video, timeout=10.0)
        assert s3_put.status_code in (200, 204)

        # 3. Complete upload -> Postgres PROCESSING + Redpanda emit
        comp = client.post(f"/v1/uploads/{media_id}/complete")
        assert comp.status_code == 200
        assert comp.json()["status"] in ("PROCESSING", "READY")

        # 4. Subscribe to SSE live status stream until transcode-worker publishes READY
        events: list[dict] = []
        with client.stream("GET", f"/v1/media/{media_id}/events", timeout=20.0) as stream:
            assert stream.status_code == 200
            for line in stream.iter_lines():
                if line.startswith("data: "):
                    payload = json.loads(line[6:])
                    events.append(payload)
                    if payload.get("status") == "READY":
                        break

        assert any(e["status"] == "READY" for e in events)

        # 5. Full-Text Search in Postgres GIN tsvector finds published video
        sr = client.get("/v1/search", params={"q": "Raft Consensus"})
        assert sr.status_code == 200
        ids = [item["media_id"] for item in sr.json()["results"]]
        assert media_id in ids

        # 6. Playback manifest returns cached ABR chunks (MISS -> HIT) & downloadable 720p chunk
        m1 = client.get(f"/v1/media/{media_id}/manifest")
        assert m1.status_code == 200
        assert m1.headers.get("X-Cache") == "MISS"
        variants = m1.json()["variants"]
        assert {"360p", "720p", "1080p"}.issubset(variants.keys())

        m2 = client.get(f"/v1/media/{media_id}/manifest")
        assert m2.status_code == 200
        assert m2.headers.get("X-Cache") == "HIT"

        chunk_dl = httpx.get(variants["720p"], timeout=5.0)
        assert chunk_dl.status_code == 200
        assert len(chunk_dl.content) > 0
        assert len(m1.headers.get("X-Trace-Id", "")) == 32

    # 7. Verify Prometheus RED metrics & Jaeger distributed trace upload-api -> Redpanda -> transcode-worker
    prom_url = os.getenv("PROM_URL", "http://prometheus:9090")
    jaeger_url = os.getenv("JAEGER_URL", "http://jaeger:16686")
    deadline = time.time() + 15.0
    linked = False
    prom_ok = False
    while time.time() < deadline:
        pr = httpx.get(f"{prom_url}/api/v1/query", params={"query": "http_requests_total"}, timeout=3.0)
        pe = httpx.get(f"{prom_url}/api/v1/query", params={"query": "async_events_processed_total"}, timeout=3.0)
        if pr.status_code == 200 and pe.status_code == 200:
            svcs = {x["metric"].get("service", "") for x in pr.json().get("data", {}).get("result", [])}
            ev_res = pe.json().get("data", {}).get("result", [])
            if "upload-api" in svcs and ev_res and float(ev_res[0]["value"][1]) > 0:
                prom_ok = True
        jr = httpx.get(f"{jaeger_url}/api/traces", params={"service": "upload-api", "limit": 20}, timeout=3.0)
        if jr.status_code == 200:
            for tr in jr.json().get("data", []):
                tr_svcs = {p["serviceName"] for p in tr.get("processes", {}).values()}
                if {"upload-api", "transcode-worker"}.issubset(tr_svcs):
                    linked = True
                    break
        if prom_ok and linked:
            break
        time.sleep(0.5)

    assert prom_ok is True
    assert linked is True
