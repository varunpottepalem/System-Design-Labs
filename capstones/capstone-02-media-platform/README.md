# Capstone 2 (Blobs + Async + CDN) — Mini YouTube / Photo Sharing Platform

> **Status:** Complete & verified with **strict `Red -> Green -> Refactor` TDD**, 7-service Docker stack (`minio`, `postgres`, `redis`, `redpanda`, `upload-api`, `transcode-worker`, `nginx`), and `SIGKILL` chaos tests.
> **Combines Patterns:** Lab 0 (Blob Bandwidth Math) · Lab 1 (Read/Cache) · Lab 4 (Presigned Multipart S3 + Resumable Chunks) · Lab 6 (Redpanda DAG + WebSocket/SSE Status Push) · Lab 7 (Search Index) · Lab 10 (Resilience / Retries)

---

## Step 1 — Functional & Non-Functional Requirements (CAP / PACELC)

### Functional Requirements (FRs)
1. **Direct-to-Object-Storage Upload (`POST /v1/uploads/init` → Presigned MinIO PUT → `POST /v1/uploads/complete`):**
   - API servers NEVER proxy raw video/photo bytes. Client obtains presigned multipart/chunk URLs directly to **`MinIO`**, uploads chunks, and calls `/complete` to finalize metadata in **Postgres** (`status = 'PROCESSING'`) and emit an upload-ready event via **Redpanda** (`media.uploaded`).
2. **Async Multi-Stage Transcoding DAG Worker:**
   - Consumes `media.uploaded`, runs simulated/transcoded adaptive chunk outputs (`360p`, `720p`, `1080p` ABR manifests + thumbnail asset in `MinIO`), marks Postgres `status = 'READY'`, indexes `title + tags` into Postgres FTS search (`tsvector`), and publishes completion updates (`media.status`).
3. **Real-Time Upload Progress (`SSE` / `WebSocket`):**
   - `GET /v1/media/{media_id}/events` streams live status transitions (`UPLOADING -> PROCESSING -> READY | FAILED`) pushed via **Redis Pub/Sub** without client polling storms.
4. **Search + Adaptive Playback / CDN Edge Simulation:**
   - `GET /v1/search?q=...` queries Postgres full-text search + tag ranking, and `GET /v1/media/{media_id}/manifest` returns signed adaptive chunk URLs (`360p/720p/1080p`) cached at Edge/Nginx/Redis.

### Non-Functional Requirements (NFRs) & CAP/PACELC
- **Availability vs. Consistency:**
  - Media playback & CDN manifest reads = **`AP` (`PA/EL`)**: low-latency cached manifests (`P95 < 25 ms`).
  - Upload state machine (`UPLOADING -> PROCESSING -> READY`) = **`PC/EC`** inside Postgres with idempotent completion.
- **Zero API Server Memory Bloat:** App servers stay `< 200 MB` RAM even during concurrent `100 MB–5 GB` uploads because bytes flow directly Client → MinIO.

---

## Step 2 — Back-of-the-Envelope Capacity Math

- **Traffic:** `5M` DAU, `500K` uploads/day (`~6` uploads/s avg, `25` peak), `50M` video views/day (`~580` QPS avg, `2,500` QPS peak).
- **Upload Ingress Bandwidth (avg `50 MB` compressed clip):** `500K × 50 MB = 25 TB/day` raw (`~2.3 Gbps` avg, `~9 Gbps` peak) — completely bypassed around API servers via presigned MinIO URLs!
- **Storage Growth (10× ABR transcode + thumbnails):** `25 TB × 2.5 = 62.5 TB/day` → `~22.8 PB/year` cold object storage vs. `< 1 TB/year` Postgres metadata!
- **CDN Offload (95% cache hit on hot videos):** Origin egress drops `20×` (`~230 Gbps` total view egress reduced to `~11.5 Gbps` origin fill).

---

## Step 3 — API Contracts & Data Model

### SQL Schema (`Postgres`)
```sql
CREATE TABLE media_assets (
    media_id      TEXT PRIMARY KEY,
    owner_id      TEXT NOT NULL,
    title         TEXT NOT NULL,
    tags          TEXT[] NOT NULL DEFAULT '{}',
    raw_s3_key    TEXT NOT NULL,
    status        TEXT NOT NULL, -- 'INITIATED' | 'PROCESSING' | 'READY' | 'FAILED'
    variants_json JSONB NOT NULL DEFAULT '{}',
    fts           TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', title)) STORED,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_media_fts ON media_assets USING GIN (fts);
```

---

## Step 4 — Architecture Diagram

```text
  Client
    ├── 1. POST /v1/uploads/init ──> upload-api (:8001) ──> Postgres (INITIATED)
    │                                    └── Returns MinIO Presigned PUT URL(s)
    ├── 2. PUT raw bytes directly ──────> MinIO (S3 :9000) [Bypassing API RAM!]
    ├── 3. POST /v1/uploads/complete ───> upload-api ──> Redpanda (media.uploaded)
    └── 4. GET /v1/media/{id}/events ───> SSE stream <── Redis Pub/Sub (media:events)
                                                              ▲
  Redpanda (media.uploaded) ──> transcode-worker ─────────────┘
                                  ├── Writes 360p/720p/1080p chunks + thumb to MinIO
                                  └── Updates Postgres status = 'READY'
```

---

## Step 5 — Problem-Pattern Deep Dives & SPOFs

| Failure Mode | Pattern Applied | Why It Saves the System |
| :--- | :--- | :--- |
| **API OOM on Large Uploads** | **Presigned Direct-to-MinIO Multipart PUT** | Zero media bytes traverse FastAPI app workers. |
| **Upload Timeout / Partial Drop** | **Multipart Chunk Verification (`ETag` / size check) + Idempotent `/complete`** | Retrying `/complete` checks MinIO object presence cleanly without duplicating transcode jobs. |
| **Worker Crash Mid-Transcode** | **Redpanda Consumer Group Re-delivery + Idempotent S3 Write** | `SIGKILL` on `transcode-worker` mid-job re-queues un-committed offset cleanly upon restart (`chaos_test.py`). |
| **Polling Overload on Upload Status** | **Redis Pub/Sub → Server-Sent Events (SSE)** | Real-time push notifications (`PROCESSING -> READY`) with zero polling traffic. |

---

## Production Services, Strict TDD & Chaos Verification

### Services & Layout Built
- [`docker-compose.yml`](docker-compose.yml) & [`nginx/nginx.conf`](nginx/nginx.conf) — Runs `pgsty/minio:latest`, `postgres:16-alpine` ([`infra/init.sql`](infra/init.sql)), `redis:7-alpine`, `redpandadata/redpanda:latest`, `upload-api`, `transcode-worker`, `nginx:alpine` (SSE `proxy_buffering off`), and `tester`.
- [`services/upload_api/`](services/upload_api/) — [`app.py`](services/upload_api/app.py) (presigned MinIO S3 `PUT`/`GET`, Postgres GIN FTS search, Redis manifest cache `MISS -> HIT`, and SSE Pub/Sub status stream), [`abr.py`](services/upload_api/abr.py) (`360p`/`720p`/`1080p` ABR planner).
- [`services/transcode_worker/`](services/transcode_worker/) — [`worker.py`](services/transcode_worker/worker.py) (Redpanda manual-commit consumer generating MinIO ABR chunks + thumbnail, Postgres `READY` state, and Redis Pub/Sub push).
- [`tests/`](tests/) — [`test_unit_media.py`](tests/test_unit_media.py) & [`test_integration_media.py`](tests/test_integration_media.py) written **before** implementation.
- [`scripts/chaos_test.py`](scripts/chaos_test.py) — Kills `transcode-worker` (`SIGKILL`) while 5 direct-MinIO uploads enqueue, restarts worker, and verifies `5/5` complete cleanly.

### Strict TDD & Chaos Results Observed
1. **RED Phase (`pytest` before service implementation):**
   - `docker build -f tests/Dockerfile ... && pytest tests/test_unit_media.py` → failed cleanly with `ModuleNotFoundError: No module named 'services.upload_api'`.
2. **GREEN Phase (`docker compose --profile test run --rm --build tester pytest -v`):**
   - **`2 passed in 0.32s`**: ABR rendition size/ordering (`360p <= 720p <= 1080p`) + full E2E presigned direct-to-MinIO upload → Redpanda `PROCESSING` → SSE live `READY` push → Postgres FTS search match → cached ABR manifest (`MISS -> HIT`) + signed `720p` chunk download.
3. **CHAOS Phase (`SIGKILL transcode-worker` + Recovery):**
   - Outage (`transcode-worker` DEAD): `CHAOS OUTAGE PHASE OK: queued 5 uploads cleanly while transcode-worker DEAD`
   - Recovery (`start transcode-worker`): `CHAOS RECOVERY PHASE OK: 5/5 transcoded to READY in MinIO after worker restart!`

### Reproduce
```bash
docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test run --rm --build tester pytest -v
docker compose -f capstones/capstone-02-media-platform/docker-compose.yml --profile test down -v
```
