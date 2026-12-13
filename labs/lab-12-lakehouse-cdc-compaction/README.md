# Lab 12 — Pattern: Reliable Ingestion & Lakehouse Hygiene (Log CDC, MinHash Dedup & Compaction)

> **Phase 3 Shift:** Data Engineering & Lakehouse patterns — clean, abstracted Python + live Dockerized `Postgres` + `Redpanda` + `pgsty/minio` (S3) + `DuckDB`/`PyArrow` Parquet Lakehouse + Break-It chaos verification.

---

## 1. The Problem & Trigger
Real-world data pipelines break in four classic places:
1. **Query-Based Polling CDC Fails:** Polling `SELECT * FROM orders WHERE updated_at > last_ts` misses **hard `DELETE`s**, adds heavy query load to the OLTP primary, and drops rapid intermediate updates.
2. **Near-Duplicate Web/Event Pollution:** Exact hash deduplication misses slightly altered documents/logs (`"Buy iPhone 15 now!"` vs `"Buy iPhone 15 now"`), wasting storage and corrupting ML training corpora.
3. **Silent Bad Payloads ("Garbage In"):** Upstream schema drift or corrupt negative prices crash downstream BI/ML jobs unless quarantined at an ingestion **Data Quality Gate**.
4. **The Lakehouse Small-Files Problem:** Streaming sinks flushing every 5 seconds create thousands of tiny `5 KB` Parquet files in S3/MinIO, causing S3 `LIST`/file-open metadata overhead to destroy `DuckDB`/Spark query performance.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Log-Based CDC Producer (`cdc_producer.py`):** Captures `INSERT`, `UPDATE`, and `DELETE` row mutations via a Postgres WAL/trigger changelog stream (zero polling of business tables) into **Redpanda (`cdc-events`)**.
* **MinHash + LSH Near-Duplicate Filter (`minhash_dedup.py`):** Compresses document/record shingles into compact MinHash signatures and detects near-duplicates ($\text{Jaccard} \ge 0.8$) via Locality-Sensitive Hashing bands.
* **Data Quality Gate (`medallion_pipeline.py`):** Validates schema, non-nulls, and value ranges (`price_cents >= 0`); routes invalid records to a **Quarantine DLQ** instead of crashing or polluting Silver.
* **Medallion Architecture (`Bronze -> Silver -> Gold`) in MinIO + DuckDB:**
  * **Bronze:** Immutable raw append-only Parquet event log.
  * **Silver:** Deduplicated **SCD Type 2** (Slowly Changing Dimension with `valid_from`, `valid_to`, `is_current`) honoring CDC deletes!
  * **Gold:** Business-ready aggregated Parquet view queried by `DuckDB`.
* **Small-Files Bin-Packing Compactor (`compactor.py`):** Merges hundreds of tiny `5 KB` Parquet fragments into consolidated Parquet files and benchmarks `DuckDB` query speedup!

### Non-Functional Requirements (NFRs)
* **OLTP Protection:** CDC reads changelog/WAL without scanning `products`/`orders` tables.
* **Auditability:** Bronze retains raw corrupt/duplicate history while Silver/Gold remain clean and ACID-consistent.

---

## 3. Capacity Estimation
* `10,000` CDC events/sec $\times$ `500 B` = `5 MB/s` (`~430 GB/day`).
* If a streaming sink flushes every `5s` across `4` partitions, it generates `4 * (86400 / 5) = 69,120` tiny Parquet files/day! Compacting into `256 MB` files reduces metadata entries to `~1,700` files/day (**40x fewer S3/metadata ops**).

---

## 4. Data Model
* **Postgres CDC Changelog (`cdc_changelog`):** `lsn BIGSERIAL PK`, `op CHAR(1)` (`I | U | D`), `row_id TEXT`, `payload JSONB`, `captured_at TIMESTAMPTZ`.
* **MinIO Medallion Layout:**
  * `s3://lakehouse/bronze/part_*.parquet`
  * `s3://lakehouse/silver/dim_products.parquet` (`row_id, title, price_cents, valid_from, valid_to, is_current`)
  * `s3://lakehouse/gold/category_summary.parquet`

---

## 5. Architecture
```text
  [ Postgres OLTP ] ──(WAL / Changelog Trigger)──► [ Redpanda: cdc-events ]
                                                             │
         ┌───────────────────────────────────────────────────┴──────────────┐
         ▼                                                                  ▼
  [ Bronze Parquet (MinIO) ]                                     [ Quality Gate + MinHash LSH ]
         │                                                          ├─ Invalid -> [ Quarantine DLQ ]
         │                                                          └─ Clean   -> [ Silver SCD Type 2 ] -> [ Gold ]
         └─► (Small-Files Chaos: 300 tiny 5KB files) ──► [ Bin-Packing Compactor ] ──► [ DuckDB Fast Scan ]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Log-Based CDC** vs. Polling `updated_at` | Captures hard `DELETE`s and every intermediate state without hammering the OLTP DB. | Requires WAL retention management (`pg_replication_slots` disk growth if consumer stalls). |
| **MinHash + LSH** vs. Pairwise Comparison | Detects near-duplicates in $O(1)$ bucket lookups instead of $O(N^2)$ pairwise Jaccard. | Probabilistic false positives/negatives tuned by number of hash permutations & bands. |
| **Quality Gate Quarantine** vs. Fail-Fast Pipeline | Keeps 99.9% of healthy data flowing while isolating bad records for replay. | Requires monitoring/alerting on Quarantine DLQ volume so silent drops don't go unnoticed. |
| **Medallion + Bin-Packing Compaction** | Raw auditability in Bronze, clean SCD Type 2 in Silver, fast BI in Gold; compaction fixes streaming small-files slowdown. | Compaction consumes background compute & needs atomic manifest swap (like Apache Iceberg / Delta Lake). |

---

## 7. Implementation & How to Run
* **Stack:** `postgres:16-alpine` (OLTP + trigger changelog), `redpandadata/redpanda:latest` (`cdc-events`), `pgsty/minio:latest` (Bronze/Silver/Gold Parquet + small-files store), Python + `duckdb` + `pyarrow`.
```bash
docker compose -f labs/lab-12-lakehouse-cdc-compaction/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-12-lakehouse-cdc-compaction/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] LOG-BASED CDC PRODUCER -> STREAMED 6 EVENTS (I/U/D) TO REDPANDA (max_lsn=6)

[2] MEDALLION PIPELINE (BRONZE -> QUALITY GATE & MINHASH -> SILVER SCD2 -> GOLD)
  Bronze raw events stored   : 6
  Quality Gate Quarantined   : [{'lsn': 4, 'row_id': 'p4', 'reason': 'INVALID_SCHEMA_OR_NEGATIVE_PRICE'}]
  MinHash Near-Dups Dropped  : [('p2', 'p1')]
  Silver SCD Type 2 versions : 3
    SCD2 -> id=p1 price=$2499 is_current=False valid_to=2026-12-13T11:41:39.919127+00:00
    SCD2 -> id=p3 price=$349 is_current=False valid_to=2026-12-13T11:41:39.919947+00:00
    SCD2 -> id=p1 price=$2299 is_current=True valid_to=None
  Gold Summary (DuckDB)      : [('laptops', 1, 2299.0)]

[3] BREAK IT: SMALL-FILES PROBLEM (120 TINY PARQUET FILES) VS BIN-PACKING COMPACTION
  Before Compaction (120 files) : 199.71 ms (600 rows)
  After Compaction  (1 file )   : 2.4 ms (83.1x faster!)
```

### Key Takeaways From What We Observed
1. **Log CDC vs. Polling:** Capturing `INSERT`/`UPDATE`/`DELETE` via the changelog ensured `p3`'s hard delete closed its Silver SCD Type 2 record (`is_current=False`) cleanly—a polling script on `updated_at` would have left `p3` active forever!
2. **Quality Gate + MinHash LSH:** Corrupt negative-price `p4` went to Quarantine without crashing the pipeline, while MinHash LSH caught near-duplicate `'Apple MacBook Pro 16 M3!'` against `'Apple MacBook Pro 16 M3'`.
3. **Small-Files Compaction:** Merging 120 micro-batch Parquet files into 1 compacted file sped up DuckDB queries **83.1x** (`199.71 ms -> 2.4 ms`).

---

## 9. Interview Debrief
* **When to Use:** OLTP-to-Warehouse replication, LLM pre-training corpus deduplication (MinHash LSH), streaming Lakehouse sinks (Iceberg/Delta/Hudi).
* **Real-World Equivalents:** Debezium (Postgres logical replication WAL CDC), Apache Iceberg `rewrite_data_files` / Delta `OPTIMIZE`, Great Expectations / Soda (Quality Gates).
* **Common Interview Trap Questions:**
  1. *"What happens if a Debezium CDC consumer stops for 3 days?"* → Postgres keeps WAL segments pinned for the replication slot until disk fills (**WAL bloat outage**)! Monitor `pg_replication_slots` lag and cap slot size (`max_slot_wal_keep_size`).
  2. *"Why doesn't deleting small files after compaction break concurrent readers?"* → Table formats like **Apache Iceberg** use atomic snapshot metadata pointers (`metadata.json` manifest swaps) so readers see either old small files OR the new compacted file—never a half-deleted state (**Snapshot Isolation**).

