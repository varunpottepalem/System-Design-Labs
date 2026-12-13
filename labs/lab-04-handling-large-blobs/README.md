# Lab 4 — Pattern: Handling Large Blobs & Media Pipelines

## 1. The Problem & Trigger
When users upload or stream photos, PDFs, or 4K videos (10 MB – 5 GB), routing binary bytes through application API servers breaks the system:
1. **API Server Memory & Bandwidth Exhaustion:** Buffering/proxying large files pins HTTP worker threads for minutes and saturates app-tier NICs (`3.56 Tbps` egress in Lab 0!).
2. **Broken Uploads on Flaky Networks:** A single-shot HTTP upload failing at 85% forces the user to restart a 2 GB upload from scratch.
3. **Device Playback Failures:** Serving a single 1 GB raw MP4 stalls mobile users on 3G/4G connections—clients need **Adaptive Bitrate (ABR / HLS)** chunks.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* `POST /uploads/init` — Create metadata record (`PENDING`) and issue a **Presigned Multipart Upload** plan (S3/MinIO part URLs) directly to the client.
* **Direct Client-to-MinIO Part Upload:** Client uploads chunks directly to `MinIO`, bypassing the API server; supports **pause/crash & resume** of only missing parts.
* `POST /uploads/{id}/complete` — Verify uploaded ETags, finalize MinIO multipart object (`UPLOADED`), and emit an event to **Redpanda**.
* **Async Transcoding Worker DAG:** Consumes event from Redpanda, splits/transcodes media into ABR renditions (`1080p`, `720p`, `360p` segments + manifest), updates metadata to `READY`.
* `GET /media/{id}/download` — Returns a **Presigned Download URL** (and simulates CDN edge delivery).

### Non-Functional Requirements (NFRs)
* **Zero App-Server Binary Proxying:** API server RAM stays flat (`<50 MB`) regardless of file size.
* **Resumability:** Failed chunk uploads resume from the last unacknowledged part (`O(chunk_size)` retry cost).
* **Durability:** 99.999999999% object durability (object storage) + decoupled ACID metadata in Postgres.
* **Async Decoupling:** Upload completion returns immediately (`<100 ms`); heavy transcoding runs asynchronously in background workers.

---

## 3. Capacity Estimation (Mini YouTube / Drive Scale)
Assuming **10M DAU**, 1% upload 100 MB video/day, 5 watches/user/day at 50 MB avg:
* **Upload Storage/Day:** $100\text{k} \times 100\text{ MB} = 10\text{ TB/day}$ → **~3.65 PB/year** raw (+ ABR transcodes $\sim 2\times$).
* **Upload Bandwidth:** $10\text{ TB} / 86{,}400 \approx 115\text{ MB/s} \approx 0.92\text{ Gbps}$ avg ($\sim 3\text{ Gbps}$ peak) → hits **MinIO/S3 directly**, never app servers!
* **Egress Bandwidth:** $50\text{M} \times 50\text{ MB} / 86{,}400 \approx 28.9\text{ GB/s} \approx 231\text{ Gbps}$ avg ($\sim 700\text{ Gbps}$ peak) → must serve from **CDN edge caches**.

---

## 4. Data Model
* **Postgres `media_assets`:** `id UUID PK`, `owner_id TEXT`, `filename TEXT`, `bucket TEXT`, `object_key TEXT`, `upload_id TEXT`, `status VARCHAR(16)` (`PENDING | UPLOADED | PROCESSING | READY`), `size_bytes BIGINT`, `renditions_json JSONB`, `created_at TIMESTAMPTZ`.
* **Postgres `upload_parts`:** `(asset_id, part_number) PK`, `etag TEXT`, `size_bytes INT` (tracks resumable upload state).

---

## 5. Architecture
```text
  [ Client ] ──(1) POST /uploads/init ──► [ FastAPI Metadata Service ] ──► [ Postgres ]
      │                                           │
      │◄─(2) Presigned Part URLs ─────────────────┘
      │
      ├──(3) PUT chunks directly (resumable!) ───► [ MinIO (S3 Object Storage) ]
      │                                                   ▲
  [ Client ] ──(4) POST /uploads/complete ──► [ API ] ────┼──► [ Redpanda ]
                                                          │          │
                                                          │          ▼
                                                   [ Transcoder Worker DAG ]
                                                   (writes 1080p/720p/360p HLS segments)
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Presigned URLs** vs. API Proxy Upload | Offloads 100% of binary bytes & bandwidth directly to S3/MinIO; app servers stay lightweight and stateless. | Client interacts directly with storage domain (needs CORS, short URL TTL like 15 min, and size/content-type signing). |
| **Multipart Chunked Uploads** vs. Single PUT | Supports files $> 5\text{ GB}$, parallel chunk uploads, and resuming after a network drop without re-sending earlier chunks. | Requires tracking `upload_id` + part ETags and cleaning up abandoned incomplete multiparts via lifecycle rules. |
| **Decoupled Metadata DB (Postgres) + Blob Store (MinIO)** | SQL handles queries, ACLs, and status transitions cleanly; S3 handles petabyte blobs cheaply. | Dual state requires careful ordering (create DB row `PENDING` → upload blob → mark `UPLOADED` → orphan-cleanup job). |
| **Async Transcoding via Redpanda** | Prevents HTTP timeouts during minutes-long encoding and smooths upload bursts across worker pools. | Media isn't immediately playable in ABR until worker finishes (`status=READY`). |

---

## 7. Implementation & How to Run
* **Stack:** `pgsty/minio:latest` (S3-compatible object store), `postgres:16-alpine` (metadata + multipart parts), `redpandadata/redpanda:latest` (async transcode queue), FastAPI API + Python worker + resumable client (`src/api.py`, `src/transcoder_worker.py`, `run_demo.py`).
```bash
docker compose -f labs/lab-04-handling-large-blobs/docker-compose.yml up -d --build postgres minio redpanda api worker
docker compose -f labs/lab-04-handling-large-blobs/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-04-handling-large-blobs/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] INIT PRESIGNED MULTIPART UPLOAD (12 MB in 3 chunks)
  asset_id=aff978482225 | API RSS before=80.32 MB | got 3 presigned URLs

[2] BREAK IT: CLIENT UPLOADS PART 1 DIRECTLY TO MINIO, THEN CRASHES MID-UPLOAD
  Uploaded Part 1 (5 MB) directly to MinIO (ETag=b8fc857a25...) -> SIMULATED CLIENT CRASH!

[3] RESUME UPLOAD: QUERY ALREADY-UPLOADED PARTS & SEND ONLY REMAINING PARTS
  Resumed client sees already_done=[1] -> skipping Part 1!
  Resumed & uploaded Part 2 (5 MB) directly to MinIO
  Resumed & uploaded Part 3 (2 MB) directly to MinIO
  Completed Multipart Upload -> status=UPLOADED | size=12 MB | API RSS after=80.45 MB (delta=0.13 MB — ZERO binary proxying!)

[4] ASYNC REDPANDA TRANSCODER DAG & PRESIGNED DOWNLOAD
  Worker finished -> status=READY | profiles=['360p', '720p', '1080p']
  Downloaded master.m3u8 directly from MinIO via Presigned URL:
    #EXTM3U
    #EXT-X-VERSION:3
    #EXT-X-STREAM-INF:BANDWIDTH=5000000,RESOLUTION=1080p
    1080p/seg_000.ts
    #EXT-X-STREAM-INF:BANDWIDTH=2500000,RESOLUTION=720p
    720p/seg_000.ts
    #EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=360p
    360p/seg_000.ts
```

### Key Takeaways From What We Observed
1. **Zero API Bandwidth/Memory Overhead:** Uploading a `12 MB` binary object changed the FastAPI server's RSS memory by only `0.13 MB` because bytes went directly from client → MinIO via Presigned S3 Signature-V4 URLs.
2. **Crash-Safe Resumability:** Recording uploaded `(part_number, etag)` pairs allowed the resumed client to skip Part 1 (`5 MB`) and upload only Parts 2 & 3 before S3 assembled the complete `12 MB` object.
3. **Async ABR Pipeline:** Decoupling upload completion from transcoding via Redpanda returned `200 OK` immediately while background workers built `1080p / 720p / 360p` HLS segments and `master.m3u8`.

---

## 9. Interview Debrief
* **When to Use:** YouTube/TikTok video uploads, Google Drive/Dropbox sync, Instagram photos, enterprise PDF/dataset ingestion.
* **Real-World Equivalents:** AWS S3 / Cloudflare R2 / MinIO / SeaweedFS, AWS MediaConvert / FFmpeg worker DAGs, CloudFront signed URLs/cookies.
* **Common Interview Trap Questions:**
  1. *"What if a client uploads 2 parts directly to S3 and then disappears forever?"* → Abandoned multipart uploads still consume S3 storage! Configure an S3 **Lifecycle Policy** (`AbortIncompleteMultipartUpload` after 24h) and reconcile stale `PENDING` DB rows.
  2. *"How does YouTube make a 2-hour 4K video ready faster?"* → **Split-and-Parallelize (DAG)**! Split the raw video by GOP/scene boundaries into N chunks in S3, transcode chunks across N workers in parallel, then stitch the manifest.
  3. *"How do you prevent a malicious client from uploading a 50 GB file on a Presigned URL meant for a 5 MB avatar?"* → Enforce `content-length-range` policy conditions in S3 POST presigned policies (or verify `size_bytes` via S3 `HeadObject` / S3 Event Notification before marking `UPLOADED`).

