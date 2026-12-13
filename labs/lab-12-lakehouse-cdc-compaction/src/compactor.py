"""Small-Files Problem Simulator & Bin-Packing Compactor on MinIO Parquet."""

from __future__ import annotations

import time
from dataclasses import dataclass

import duckdb
import pyarrow as pa

from src.medallion_pipeline import put_parquet, read_parquet


@dataclass(frozen=True)
class CompactionReport:
    small_files_count: int
    small_scan_ms: float
    compacted_files_count: int
    compacted_scan_ms: float
    speedup: float
    total_rows: int


def benchmark_small_files_and_compact(s3, bucket: str, num_files: int = 120) -> CompactionReport:
    # Write 120 tiny micro-batch Parquet files to MinIO (simulating frequent streaming flushes)
    for i in range(num_files):
        tbl = pa.Table.from_pylist([{"batch": i, "category": f"cat-{i % 4}", "revenue": (i + 1) * 10} for _ in range(5)])
        put_parquet(s3, bucket, f"chaos_small/part_{i:04d}.parquet", tbl)

    # 1. Measure reading 120 small Parquet objects from MinIO + DuckDB aggregate
    t0 = time.perf_counter()
    resp = s3.list_objects_v2(Bucket=bucket, Prefix="chaos_small/")
    keys = [obj["Key"] for obj in resp.get("Contents", [])]
    tables = [read_parquet(s3, bucket, k) for k in keys]
    combined = pa.concat_tables(tables)
    con = duckdb.connect()
    res_small = con.execute("SELECT COUNT(*), SUM(revenue) FROM combined").fetchone()
    small_ms = (time.perf_counter() - t0) * 1000.0

    # 2. Bin-Packing Compaction -> merge into 1 consolidated Parquet object
    put_parquet(s3, bucket, "chaos_compacted/merged.parquet", combined)

    # 3. Measure reading the 1 compacted Parquet object + DuckDB aggregate
    t1 = time.perf_counter()
    comp_tbl = read_parquet(s3, bucket, "chaos_compacted/merged.parquet")
    res_comp = con.execute("SELECT COUNT(*), SUM(revenue) FROM comp_tbl").fetchone()
    comp_ms = (time.perf_counter() - t1) * 1000.0

    assert res_small == res_comp
    return CompactionReport(
        small_files_count=len(keys),
        small_scan_ms=round(small_ms, 2),
        compacted_files_count=1,
        compacted_scan_ms=round(comp_ms, 2),
        speedup=round(small_ms / max(comp_ms, 0.01), 1),
        total_rows=int(res_comp[0]),
    )
