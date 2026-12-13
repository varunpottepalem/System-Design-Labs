# Lab 14 — Pattern: Eliminating Training-Serving Skew & Scaling Sparse IDs

> **Phase 4 Shift (Tier-1 ML System Design):** Clean abstracted Python + `Redis` + `DuckDB` + `NumPy` + `scikit-learn` demonstrating the exact production failure modes interviewers test at Meta, Google, TikTok, and Uber.

---

## 1. The Problem & Trigger
ML models that score `0.92 AUC` in Jupyter notebooks routinely collapse in production due to three infrastructure flaws:
1. **Temporal Data Leakage (Naive Training Joins):** Joining historical training labels with the *latest* user/item table leaks future events (`avg_spend_after_fraud`) into historical rows—inflating offline AUC while failing on real unseen traffic.
2. **Training-Serving Skew:** Data scientists compute features in SQL/DuckDB (e.g., `1h` rolling velocity count excluding current row) while backend engineers re-implement it differently in serving code (e.g., `24h` window or including current event, or different default/null handling), silently breaking predictions!
3. **Terabyte-Scale Sparse Embedding Tables:** Web-scale RecSys/Ads have billions of categorical IDs (`user_id`, `ad_id`, `creator_id`). Naive full-precision `FP32` embedding tables overflow GPU/host RAM (`1B IDs * 128 dims * 4B = 512 GB`!) due to long-tail cold IDs.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Unified Feature Registry (`feature_store.py`):** Single source of truth defining rolling velocity & behavioral transformations (`tx_count_1h`, `avg_amount_1h`, `amount_zscore`) executed identically for both batch backfill and online serving.
* **Offline Store with Point-in-Time (`ASOF`) Joins (`DuckDB`):** Given `(entity_id, label_ts)` training labels, retrieve the exact feature values known **strictly at or before `label_ts`** (`feature_ts <= label_ts`), preventing future data leakage.
* **Online Feature Store (`Redis`):** Sub-10ms key-value feature lookup (`feat:{user_id}`) synced from the exact same Feature Registry logic.
* **Sparse Embedding Table Simulator (`sparse_embeddings.py`):**
  * **Feature Hashing** (fixed memory cap for unbounded OOV IDs).
  * **INT8 Scalar Quantization** (`4x` memory reduction vs. FP32 with minimal cosine/norm loss).
  * **LFU Cold-ID Eviction** (keeps hot head IDs in RAM while evicting dead one-hit-wonder IDs).

### Non-Functional Requirements (NFRs)
* **Online Lookup SLO:** `< 5 ms` p99 via Redis pipeline.
* **Zero Training-Serving Skew:** Online feature vector matches Offline point-in-time feature vector to floating-point precision (`max_abs_diff < 1e-6`).

---

## 3. Capacity Estimation (Meta / Uber Fraud & RecSys Scale)
* **Online Feature Store:** `50M` active users $\times$ `20` float features (`80 B` + metadata $\approx 200\text{ B}$) = **`10 GB`** Redis RAM (`< 2 ms` lookups at `100k QPS`).
* **Sparse Embedding Table:** `500M` video IDs $\times$ `64` dims:
  * FP32 (`4B`): `500M * 64 * 4 = 128 GB`
  * INT8 Quantized (`1B`) + LFU pruning top `100M` active IDs: **`6.4 GB`** (**20x smaller!**).

---

## 4. Data Model
* **Offline Feature Log (DuckDB):** `events(user_id TEXT, event_ts DOUBLE, amount DOUBLE, is_fraud INT)` + `feature_snapshots(user_id TEXT, feature_ts DOUBLE, tx_count_1h INT, avg_amount_1h DOUBLE)`.
* **Online Feature Store (Redis Hash):** `feat:user:{id} -> {tx_count_1h, avg_amount_1h, updated_ts}`.
* **Sparse Embedding Table:** `int8_weights: np.ndarray[capacity, dim]` + `scales: np.ndarray[capacity]` + LFU frequency map.

---

## 5. Architecture
```text
  [ Raw Event Stream ] ──► [ Unified Feature Registry (Single Transformation Code) ]
                                 │                                  │
                                 ▼                                  ▼
                 [ Offline Store (DuckDB) ]            [ Online KV Store (Redis <5ms) ]
                 Point-in-Time ASOF Join                 Serving Inference Vector
                 (feature_ts <= label_ts)                           │
                                 │                                  │
                                 ▼                                  ▼
                        [ Model Training ] ◄──── Zero Skew! ────► [ Live Model + Sparse INT8 Embeddings ]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Point-in-Time `ASOF` Join** vs. Naive Latest Join | Eliminates temporal future leakage so offline validation matches real-world generalization. | Slower offline dataset generation (`ASOF` temporal scan) vs. simple equi-join. |
| **Unified Feature Registry** vs. Separate SQL & Serving Code | Guarantees offline/online feature parity (**zero training-serving skew**). | Slight engineering coupling to a shared transformation framework (Feast/Tecton). |
| **Feature Hashing + INT8 + LFU Eviction** | Caps sparse embedding memory strictly and shrinks RAM $4\times$. | Hash collisions can degrade rare-item precision; INT8 introduces slight quantization noise; cold IDs lose learned embeddings upon eviction. |

---

## 7. Implementation & How to Run
* **Stack:** `redis:7-alpine` (online KV feature store), Python + `duckdb` (`ASOF JOIN` offline store) + `numpy` + `scikit-learn` (`src/feature_store.py`, `src/sparse_embeddings.py`).
```bash
docker compose -f labs/lab-14-feature-store-sparse-ids/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-14-feature-store-sparse-ids/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] BREAK IT: DATA LEAKAGE (NAIVE FUTURE JOIN VS POINT-IN-TIME ASOF JOIN)
  Leaky Join (offline validation) : AUC = 0.8872 (FAKE INFLATED!)
  Leaky Join (live without future): AUC = 0.5592 (COLLAPSES!)
  Point-in-Time ASOF Join (DuckDB): AUC = 0.9267 (HONEST & GENERALIZES!)

[2] BREAK IT: TRAINING-SERVING SKEW VS UNIFIED FEATURE REGISTRY + ONLINE REDIS
  Buggy Online Code (60s/cents skew): AUC = 0.5152 | max_abs_diff = 10245.89
  Unified Registry -> Online Redis  : AUC = 0.9267 | max_abs_diff = 0.0 | lookup = 0.072 ms

[3] SPARSE EMBEDDING TABLE: FP32 UNBOUNDED VS INT8 QUANTIZED + LFU EVICTION
  IDs=5,000 -> Bounded Capacity=1,000 (dim=64)
  RAM: FP32=1250.0 KB -> INT8+LFU=66.4 KB (18.8x smaller!)
  INT8 Cosine Fidelity=0.99998 | Hot-ID Retention=100.0%
```

### Key Takeaways From What We Observed
1. **Temporal Leakage Collapse:** A model trained with future-leaked aggregates scored `0.8872` offline and collapsed to `0.5592` in live production without future knowledge; DuckDB `ASOF JOIN` (`feat_ts <= event_ts`) learned genuine velocity (`0.9267 AUC`).
2. **Training-Serving Skew:** A mismatched serving window/unit (`60s` vs `3600s` & cents vs dollars) silently dropped live AUC from **`0.9267 → 0.5152`** (coin flip!). Unifying via `FeatureRegistry` + Redis gave **`max_abs_diff = 0.0`** at **`0.072 ms`** lookup latency.
3. **Sparse Table Compression:** Bounding `5,000` IDs into `1,000` LFU-evicted INT8 slots shrank RAM **18.8x** (`1,250 KB → 66.4 KB`) with `0.99998` cosine similarity and `100%` retention of hot IDs.

---

## 9. Interview Debrief
* **When to Use:** Every production ML system with behavioral/velocity features (Fraud, Feeds, Ads, ETA, Pricing) or large categorical ID spaces.
* **Real-World Equivalents:** Feast / Tecton / Hopsworks (Feature Stores), DuckDB/Snowflake/BigQuery `ASOF JOIN`, Meta MegaKV / TorchRec (sharded quantized sparse embeddings).
* **Common Interview Trap Questions:**
  1. *"What if a model needs BOTH 1-year historical user features AND 5-minute real-time click velocity?"* → **Dual Ingestion into Feature Store**: Batch Spark/SQL writes daily features to Offline + Redis; Flink streaming writes 5-min velocity windows to Redis + appends snapshots to Offline Store for Point-in-Time training.
  2. *"What happens if you evict a rare video ID from the sparse embedding table?"* → Fall back to **content/dense features** (video category, creator ID, title embedding) or a **collision-hashed fallback bucket** so cold/evicted items still score gracefully.

