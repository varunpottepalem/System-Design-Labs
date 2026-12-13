# Capstone 4 (Tier-1 RecSys / Ads) — TikTok/Meta Multi-Objective Feed & Ad Auction

> **Status:** Complete & verified with **strict `Red -> Green -> Refactor` TDD**, 6-service Docker stack (`redis`, `redpanda`, `ranking-svc`, `feed-api`, `stream-worker`, `nginx`), and Redis-outage `SIGKILL` chaos tests.
> **Combines Patterns:** Lab 0 (Sizing/Embedding Math) · Lab 6 (Hybrid Celebrity Fan-Out) · Lab 12 (Lakehouse/DuckDB PIT Storage) · Lab 13 (Skew-Salted Streams) · Lab 14 (Feature Store ASOF + Redis) · Lab 15 (FAISS Two-Tower + MMoE + logQ/Platt eCPM) · Lab 16 (Thompson-Sampling MAB + PSI Drift)

---

## Step 1 — Latency / VRAM SLA & Scale Math

- **SLA:** End-to-end feed + auction **P95 `< 80 ms`** (`Retrieval <= 15 ms`, `Feature Hydration <= 10 ms`, `MMoE + Calibration <= 25 ms`, `Auction & Rerank <= 10 ms`).
- **Scale:** `100M` DAU, `50,000` feed requests/sec (`10M` candidate items → `500` ANN candidates → `50` ranked items + `3` auctioned ads per response).
- **Embedding Footprint:** `100M` user/item sparse IDs × `64` dims × `INT8` (1B) = `~6.4 GB` compressed + LFU cold eviction.

---

## Step 2 — Task Framing, Multi-Objective Utility & Offline/Online Metrics

- **Multi-Task Heads (MMoE):** Simultaneously predict $P(\text{Click})$, $P(\text{WatchFull})$, $P(\text{Hide})$, combining them as:
  $$U = w_{\text{click}} P(\text{Click}) + w_{\text{watch}} P(\text{WatchFull}) - w_{\text{hide}} P(\text{Hide})$$
  preventing pure-clickbait collapse (`0` clickbait in top-10!).
- **Ad Auction Value:** $\text{eCPM} = \text{calibrated } P(\text{CTR}) \times \text{Bid} \times 1000$.
- **Metrics:** Offline (`GAUC`, `NDCG@10`, **`ECE < 0.015`**) → Online (`Watch Time`, `Ads Revenue`, `Hide Rate`, `MAB Regret`).

---

## Step 3 — Skew-Salted Event Streams & Unified Feature Store

- **Write/Stream Skew Mitigation:** Viral creators/advertisers receive `salted_key = f"{creator_id}#r{shard % 8}"` on Redpanda `feed.events` before partial aggregation (`SUM(clicks)` across 8 shards) so no single consumer stalls!
- **Training-Serving Parity & PIT Correctness:** Shared Feature Transformer feeds **DuckDB `ASOF JOIN`** offline (zero future leakage) and **Redis Online Feature Store** online (`< 5 ms` batch hydration).
- **Hybrid Celebrity Fan-Out:** Normal creators fan-out-on-write to follower timelines in Redis; celebrities (`> 100k` followers) fan-in on read (`feed-api`).

---

## Step 4 — Two-Tower FAISS Retrieval, logQ Debiasing & Platt Calibration

- **Candidate Retrieval (`10M -> 200`):** Two-Tower inner product over `faiss-cpu` IVF/Flat index.
- **Sampling Bias (`logQ`) + Calibration:** Correct in-batch popularity sampling bias (`logit -= log(Q_item)`) + fit **Platt Sigmoid Calibration** so predicted `pCTR` drives unbiased **second-price / VCG `eCPM` ad auctions**.

---

## Step 5 — Architecture Diagram

```text
  User Feed Request (user_id, context)
       │
       ├──> 1. Retrieval Service (FAISS Two-Tower + Celebrity Fan-In Merge)
       ├──> 2. Feature Store (Redis Online Batch Hydration)
       ├──> 3. Ranking & Auction Service (MMoE Utility + logQ/Platt eCPM Auction + Diversity)
       ├──> 4. Exploration Router (Thompson-Sampling MAB: Champ vs Challenger Model)
       └──> 5. Async Skew-Salted Event Stream -> Redpanda -> PSI Drift Alert + DuckDB PIT Store
```

---

## Step 6 — Production Services, Strict TDD & Chaos Verification

### Services & Layout Built
- [`docker-compose.yml`](docker-compose.yml) & [`nginx/nginx.conf`](nginx/nginx.conf) — Runs `redis:7-alpine`, `redpandadata/redpanda:latest`, `ranking-svc`, `feed-api`, `stream-worker`, `nginx:alpine`, and `tester`.
- [`services/ranking_svc/`](services/ranking_svc/) — [`ml_core.py`](services/ranking_svc/ml_core.py) (DuckDB PIT `ASOF` join, `logQ + Platt` ECE & `eCPM`, MMoE utility, Thompson-Sampling MAB, skew salter, PSI drift), [`app.py`](services/ranking_svc/app.py) (`faiss-cpu` Two-Tower index + MMoE ranker + `fallback_priors` circuit degradation).
- [`services/feed_api/app.py`](services/feed_api/app.py) — Hybrid Celebrity Fan-Out/In (`timeline:{u}` vs `celeb:posts:{cid}`), skew-salted Redpanda producer, and partial-sum stats endpoint.
- [`services/stream_worker/worker.py`](services/stream_worker/worker.py) — Redpanda consumer aggregating salted `agg:views:{creator_id}#{shard}` counters in Redis.
- [`tests/`](tests/) — [`test_unit_recsys_ml.py`](tests/test_unit_recsys_ml.py) & [`test_integration_feed_auction.py`](tests/test_integration_feed_auction.py) written **before** implementation.
- [`scripts/chaos_test.py`](scripts/chaos_test.py) — Kills Redis (`SIGKILL`) during a 30-request feed flood, verifies graceful `fallback_priors` `200 OK` degradation, restarts Redis, and confirms auto-recovery to `redis_online`.

### Strict TDD & Chaos Results Observed
1. **RED Phase (`pytest` before service implementation):**
   - `docker build -f tests/Dockerfile ... && pytest tests/test_unit_recsys_ml.py` → failed cleanly with `ModuleNotFoundError: No module named 'services.ranking_svc'`.
2. **GREEN Phase (`docker compose --profile test run --rm --build tester pytest -v`):**
   - **`6 passed in 1.01s`**: DuckDB `ASOF` leak prevention, `logQ + Platt` ECE restoration + `eCPM`, MMoE clickbait suppression + MAB regret reduction, skew salting + PSI drift trigger, Hybrid Celebrity Fan-In + FAISS + descending `calibrated_ecpm` ad auction, and 32 salted stream views partial aggregation (`>= 32`).
3. **CHAOS Phase (`SIGKILL redis` + Recovery):**
   - Outage (`redis` DEAD): `CHAOS OUTAGE PHASE OK: 30/30 feeds=200 OK (mode=fallback_priors) | P95=134.87ms while Redis DEAD!`
   - Recovery (`start redis`): `CHAOS RECOVERY PHASE OK: feed automatically restored feature_store_mode=redis_online!`

### Reproduce
```bash
docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml up -d --build
docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test run --rm --build tester pytest -v
docker compose -f capstones/capstone-04-recsys-ads/docker-compose.yml --profile test down -v
```
