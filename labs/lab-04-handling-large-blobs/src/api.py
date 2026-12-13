"""FastAPI Metadata & Presigned Multipart URL Service (zero media bytes touch this server)."""

from __future__ import annotations

import json
import os
import resource
import uuid
from contextlib import asynccontextmanager
from typing import Any

import psycopg
from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from pydantic import BaseModel

from src.s3_helpers import ensure_bucket, get_s3_client

DSN = os.getenv("POSTGRES_DSN", "")
BUCKET = os.getenv("S3_BUCKET", "media-bucket")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
TOPIC = "media-transcode"


class InitUploadReq(BaseModel):
    owner_id: str
    filename: str
    num_parts: int


class RecordPartReq(BaseModel):
    part_number: int
    etag: str
    size_bytes: int


def _rss_mb() -> float:
    # ru_maxrss on Linux is in KiB
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_bucket(BUCKET)
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, client_id="lab04-api-admin")
    try:
        admin.create_topics([NewTopic(name=TOPIC, num_partitions=2, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()
    app.state.producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    try:
        yield
    finally:
        app.state.producer.close()


app = FastAPI(title="Lab 4 Media Metadata API", lifespan=lifespan)


@app.post("/uploads/init")
def init_upload(req: InitUploadReq) -> dict[str, Any]:
    asset_id = uuid.uuid4().hex[:12]
    object_key = f"raw/{req.owner_id}/{asset_id}/{req.filename}"
    s3 = get_s3_client()
    mp = s3.create_multipart_upload(Bucket=BUCKET, Key=object_key)
    upload_id = mp["UploadId"]

    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO media_assets (id, owner_id, filename, bucket, object_key, upload_id, status)
                VALUES (%s, %s, %s, %s, %s, %s, 'PENDING')
                """,
                (asset_id, req.owner_id, req.filename, BUCKET, object_key, upload_id),
            )
        conn.commit()

    part_urls = [
        {
            "part_number": p,
            "url": s3.generate_presigned_url(
                ClientMethod="upload_part",
                Params={"Bucket": BUCKET, "Key": object_key, "UploadId": upload_id, "PartNumber": p},
                ExpiresIn=900,
            ),
        }
        for p in range(1, req.num_parts + 1)
    ]
    return {"asset_id": asset_id, "object_key": object_key, "upload_id": upload_id, "parts": part_urls, "api_rss_mb": _rss_mb()}


@app.post("/uploads/{asset_id}/parts")
def record_part(asset_id: str, req: RecordPartReq) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO upload_parts (asset_id, part_number, etag, size_bytes)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (asset_id, part_number) DO UPDATE SET etag = EXCLUDED.etag, size_bytes = EXCLUDED.size_bytes
                """,
                (asset_id, req.part_number, req.etag, req.size_bytes),
            )
        conn.commit()
    return {"recorded_part": req.part_number}


@app.get("/uploads/{asset_id}/parts")
def get_uploaded_parts(asset_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT object_key, upload_id, status FROM media_assets WHERE id = %s", (asset_id,))
            asset = cur.fetchone()
            if asset is None:
                raise HTTPException(status_code=404, detail="Asset not found")
            cur.execute("SELECT part_number, etag FROM upload_parts WHERE asset_id = %s ORDER BY part_number", (asset_id,))
            parts = [{"part_number": r[0], "etag": r[1]} for r in cur.fetchall()]
    return {"asset_id": asset_id, "status": asset[2], "uploaded_parts": parts}


@app.post("/uploads/{asset_id}/complete")
def complete_upload(asset_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT bucket, object_key, upload_id FROM media_assets WHERE id = %s", (asset_id,))
            asset = cur.fetchone()
            if asset is None:
                raise HTTPException(status_code=404, detail="Asset not found")
            bucket, object_key, upload_id = asset
            cur.execute(
                "SELECT part_number, etag, size_bytes FROM upload_parts WHERE asset_id = %s ORDER BY part_number",
                (asset_id,),
            )
            rows = cur.fetchall()
            if not rows:
                raise HTTPException(status_code=400, detail="No parts uploaded")

            total_bytes = sum(r[2] for r in rows)
            s3 = get_s3_client()
            s3.complete_multipart_upload(
                Bucket=bucket,
                Key=object_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": [{"PartNumber": r[0], "ETag": r[1]} for r in rows]},
            )
            cur.execute(
                "UPDATE media_assets SET status = 'UPLOADED', size_bytes = %s WHERE id = %s",
                (total_bytes, asset_id),
            )
        conn.commit()

    app.state.producer.send(TOPIC, {"asset_id": asset_id, "bucket": bucket, "object_key": object_key, "size_bytes": total_bytes})
    app.state.producer.flush()
    return {"asset_id": asset_id, "status": "UPLOADED", "size_bytes": total_bytes, "api_rss_mb": _rss_mb()}


@app.get("/media/{asset_id}")
def get_media(asset_id: str) -> dict[str, Any]:
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, filename, bucket, object_key, status, size_bytes, renditions_json FROM media_assets WHERE id = %s",
                (asset_id,),
            )
            row = cur.fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Media not found")

    s3 = get_s3_client()
    raw_url = s3.generate_presigned_url(
        ClientMethod="get_object",
        Params={"Bucket": row[2], "Key": row[3]},
        ExpiresIn=300,
    )
    manifest_url = None
    if row[6] and row[6].get("manifest_key"):
        manifest_url = s3.generate_presigned_url(
            ClientMethod="get_object",
            Params={"Bucket": row[2], "Key": row[6]["manifest_key"]},
            ExpiresIn=300,
        )
    return {
        "asset_id": row[0],
        "filename": row[1],
        "status": row[4],
        "size_bytes": row[5],
        "renditions": row[6],
        "presigned_raw_url": raw_url,
        "presigned_manifest_url": manifest_url,
        "api_rss_mb": _rss_mb(),
    }
