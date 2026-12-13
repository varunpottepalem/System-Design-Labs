"""Shared S3/MinIO client factory with startup bucket initialization."""

from __future__ import annotations

import os
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin"),
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket(bucket: str, retries: int = 20) -> None:
    s3 = get_s3_client()
    for _ in range(retries):
        try:
            s3.head_bucket(Bucket=bucket)
            return
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("404", "NoSuchBucket"):
                s3.create_bucket(Bucket=bucket)
                return
            time.sleep(0.5)
        except Exception:
            time.sleep(0.5)
    raise RuntimeError(f"MinIO bucket {bucket} unavailable after retries")
