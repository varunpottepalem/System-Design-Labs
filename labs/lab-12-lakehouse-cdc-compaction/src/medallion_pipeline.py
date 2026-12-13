"""Medallion Pipeline: Data Quality Gates + Bronze -> Silver (SCD Type 2) -> Gold Parquet on MinIO."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass
from typing import Any

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from botocore.exceptions import ClientError

from src.minhash_dedup import MinHashLSH


def get_s3_client(endpoint: str, access_key: str, secret_key: str):
    return boto3.client(
        "s3",
        endpoint_url=f"http://{endpoint}",
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)


def put_parquet(s3, bucket: str, key: str, table: pa.Table) -> int:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    raw = buf.getvalue()
    s3.put_object(Bucket=bucket, Key=key, Body=raw)
    return len(raw)


def read_parquet(s3, bucket: str, key: str) -> pa.Table:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return pq.read_table(io.BytesIO(body))


@dataclass
class MedallionReport:
    bronze_count: int
    quarantined_dlq: list[dict[str, Any]]
    near_duplicates_dropped: list[tuple[str, str]]
    silver_versions_count: int
    gold_summary: list[tuple[Any, ...]]


def run_medallion(events: list[dict[str, Any]], s3, bucket: str) -> MedallionReport:
    # 1. BRONZE: Append immutable raw CDC log to MinIO Parquet
    bronze_rows = [
        {
            "lsn": e["lsn"],
            "op": e["op"],
            "row_id": e["row_id"],
            "payload_json": json.dumps(e["payload"]),
            "captured_at": e["captured_at"],
        }
        for e in events
    ]
    put_parquet(s3, bucket, "bronze/cdc_raw.parquet", pa.Table.from_pylist(bronze_rows))

    # 2. DATA QUALITY GATE + MINHASH DEDUP -> SILVER (SCD Type 2)
    quarantined: list[dict[str, Any]] = []
    near_dups: list[tuple[str, str]] = []
    lsh = MinHashLSH(num_perm=64, bands=16)

    # Track SCD Type 2 history in memory before writing Silver Parquet
    scd_rows: list[dict[str, Any]] = []

    for e in events:
        op = e["op"]
        row_id = e["row_id"]
        p = e["payload"]
        ts = e["captured_at"]

        # Quality Gate: enforce non-empty category/title and non-negative price_cents
        if not p.get("title") or not p.get("category") or int(p.get("price_cents", -1)) < 0:
            quarantined.append({"lsn": e["lsn"], "row_id": row_id, "reason": "INVALID_SCHEMA_OR_NEGATIVE_PRICE"})
            continue

        if op == "I":
            dup_of = lsh.check_and_insert(row_id, p["title"], threshold=0.75)
            if dup_of is not None:
                near_dups.append((row_id, dup_of))
                continue
            scd_rows.append(
                {
                    "row_id": row_id,
                    "title": p["title"],
                    "category": p["category"],
                    "price_cents": int(p["price_cents"]),
                    "valid_from": ts,
                    "valid_to": None,
                    "is_current": True,
                }
            )
        elif op == "U":
            # Close existing active SCD2 version and open new version
            for r in scd_rows:
                if r["row_id"] == row_id and r["is_current"]:
                    r["valid_to"] = ts
                    r["is_current"] = False
            scd_rows.append(
                {
                    "row_id": row_id,
                    "title": p["title"],
                    "category": p["category"],
                    "price_cents": int(p["price_cents"]),
                    "valid_from": ts,
                    "valid_to": None,
                    "is_current": True,
                }
            )
        elif op == "D":
            for r in scd_rows:
                if r["row_id"] == row_id and r["is_current"]:
                    r["valid_to"] = ts
                    r["is_current"] = False

    silver_schema = pa.schema(
        [
            ("row_id", pa.string()),
            ("title", pa.string()),
            ("category", pa.string()),
            ("price_cents", pa.int64()),
            ("valid_from", pa.string()),
            ("valid_to", pa.string()),
            ("is_current", pa.bool_()),
        ]
    )
    silver_table = pa.Table.from_pylist(scd_rows, schema=silver_schema)
    put_parquet(s3, bucket, "silver/dim_products.parquet", silver_table)

    # 3. GOLD: Aggregate active Silver rows via DuckDB
    con = duckdb.connect()
    con.register("silver_dim", silver_table)
    gold_arrow = con.execute(
        """
        SELECT category, COUNT(*) AS active_skus, ROUND(AVG(price_cents) / 100.0, 2) AS avg_price_usd
        FROM silver_dim
        WHERE is_current = TRUE
        GROUP BY category
        ORDER BY category
        """
    ).fetch_arrow_table()
    put_parquet(s3, bucket, "gold/category_summary.parquet", gold_arrow)
    gold_rows = con.execute("SELECT * FROM gold_arrow").fetchall()

    return MedallionReport(
        bronze_count=len(bronze_rows),
        quarantined_dlq=quarantined,
        near_duplicates_dropped=near_dups,
        silver_versions_count=len(scd_rows),
        gold_summary=gold_rows,
    )
