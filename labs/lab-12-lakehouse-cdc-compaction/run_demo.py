"""Lab 12 Verification & Break-It Chaos Suite: CDC, MinHash Dedup, Medallion SCD2 & Compaction."""

from __future__ import annotations

import json
import os
import time

import psycopg
from kafka import KafkaConsumer

from src.cdc_producer import stream_cdc_since
from src.compactor import benchmark_small_files_and_compact
from src.medallion_pipeline import ensure_bucket, get_s3_client, read_parquet, run_medallion

DSN = os.getenv("POSTGRES_DSN", "")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "minio:9000")
S3_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET = os.getenv("S3_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("S3_BUCKET", "lakehouse")
TOPIC = "cdc-events"


def wait_for_minio(s3) -> None:
    for _ in range(25):
        try:
            ensure_bucket(s3, BUCKET)
            return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError("MinIO not ready")


def main() -> None:
    s3 = get_s3_client(S3_ENDPOINT, S3_KEY, S3_SECRET)
    wait_for_minio(s3)

    print("=" * 72)
    print("LAB 12: PATTERN — RELIABLE INGESTION & LAKEHOUSE HYGIENE")
    print("=" * 72)

    # 1. Perform OLTP mutations in Postgres (INSERT, UPDATE, hard DELETE, near-dup, corrupt price)
    with psycopg.connect(DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE products, cdc_changelog RESTART IDENTITY")
            cur.execute("INSERT INTO products (id, title, category, price_cents) VALUES ('p1', 'Apple MacBook Pro 16 M3', 'laptops', 249900)")
            cur.execute("INSERT INTO products (id, title, category, price_cents) VALUES ('p2', 'Apple MacBook Pro 16 M3!', 'laptops', 249900)")  # Near-dup!
            cur.execute("INSERT INTO products (id, title, category, price_cents) VALUES ('p3', 'Sony WH-1000XM5 Headphones', 'audio', 34900)")
            cur.execute("INSERT INTO products (id, title, category, price_cents) VALUES ('p4', 'Broken Corrupt Listing', 'audio', -500)")  # Invalid negative price!
            cur.execute("UPDATE products SET price_cents = 229900, updated_at = NOW() WHERE id = 'p1'")  # SCD Type 2 price change
            cur.execute("DELETE FROM products WHERE id = 'p3'")  # Hard delete captured by WAL/trigger CDC!

    sent, max_lsn = stream_cdc_since(DSN, BOOTSTRAP, TOPIC, last_lsn=0)
    print(f"\n[1] LOG-BASED CDC PRODUCER -> STREAMED {sent} EVENTS (I/U/D) TO REDPANDA (max_lsn={max_lsn})")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1500,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    events = [m.value for m in consumer]
    consumer.close()

    rep = run_medallion(events, s3, BUCKET)
    silver_tbl = read_parquet(s3, BUCKET, "silver/dim_products.parquet")
    print("\n[2] MEDALLION PIPELINE (BRONZE -> QUALITY GATE & MINHASH -> SILVER SCD2 -> GOLD)")
    print(f"  Bronze raw events stored   : {rep.bronze_count}")
    print(f"  Quality Gate Quarantined   : {rep.quarantined_dlq}")
    print(f"  MinHash Near-Dups Dropped  : {rep.near_duplicates_dropped}")
    print(f"  Silver SCD Type 2 versions : {rep.silver_versions_count}")
    for row in silver_tbl.to_pylist():
        print(f"    SCD2 -> id={row['row_id']} price=${row['price_cents']/100:.0f} is_current={row['is_current']} valid_to={row['valid_to']}")
    print(f"  Gold Summary (DuckDB)      : {rep.gold_summary}")

    print("\n[3] BREAK IT: SMALL-FILES PROBLEM (120 TINY PARQUET FILES) VS BIN-PACKING COMPACTION")
    comp = benchmark_small_files_and_compact(s3, BUCKET, num_files=120)
    print(f"  Before Compaction ({comp.small_files_count} files) : {comp.small_scan_ms} ms ({comp.total_rows} rows)")
    print(f"  After Compaction  ({comp.compacted_files_count} file )   : {comp.compacted_scan_ms} ms ({comp.speedup}x faster!)")


if __name__ == "__main__":
    main()
