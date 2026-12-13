# Lab 15 — Pattern: Multi-Stage Ranking, Sampling Bias Correction & Calibration

## 1. The Problem & Trigger
Building a production Feeds, Search, or Ad-Auction ranking engine (Meta, TikTok, YouTube, Amazon) fails under three real-world constraints:
1. **Latency Wall (`<50ms` over Millions of Items):** Running a deep cross-network over 10M candidate videos/ads per user request takes seconds, breaking real-time SLAs.
2. **Conflicting Multi-Objective Goals + Position Bias:** Optimizing solely for clicks promotes clickbait and hurts retention; meanwhile, users click rank #1 more simply because it's at the top (**Position Bias**).
3. **Uncalibrated Probabilities Break Auctions & Sampling Bias:**
   * Training Two-Tower retrieval with **In-Batch Negatives** or popularity-sampled negatives biases scores against popular items—and ruins predicted click probabilities!
   * In Ad Auctions (`eCPM = pCTR * Bid`), if `pCTR` is uncalibrated (e.g. predicts `0.40` when true rate is `0.05`), the auction massively overbids and loses money!

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **3-Stage Ranking Funnel (`retrieval.py`, `ranker_mmoe.py`):**
  * **Stage 1 — Retrieval (10,000+ → 200):** Two-Tower User/Item embeddings indexed in **FAISS** (`IndexFlatIP` / IVF) retrieving top candidates in `< 5 ms`.
  * **Stage 2 — Multi-Objective Scoring (200 → 20):** **MMoE-style** multi-head scorer predicting `[P(Click), P(WatchTime), P(Hide)]` and combining via Pareto utility formula $w_1 P(\text{Click}) + w_2 P(\text{Watch}) - w_3 P(\text{Hide})$.
  * **Stage 3 — Reranking (20 → 10):** Creator diversity / deduplication caps (`max_per_creator=2`) + **Position-Bias** logging (`position` feature & inverse propensity weighting).
* **Negative Sampling + `logQ` Correction (`calibration.py`):**
  * Contrast un-corrected in-batch/popularity negative sampling against **`logQ` importance-sampling correction** ($\text{logit} - \log P(\text{sampled})$) + **Platt Scaling / Isotonic Calibration**, measured via **Expected Calibration Error (ECE)** and `eCPM` error!

### Non-Functional Requirements (NFRs)
* **End-to-End Funnel Latency:** `< 20 ms` total for 10,000 items → top-10 ranked feed.
* **Probability Calibration:** $\text{ECE} < 0.02$ so `eCPM = pCTR * Bid` is revenue-accurate.

---

## 3. Capacity Estimation (TikTok / Meta Feed Scale)
* `100M` DAU, `50` feed loads/day = `~58k` avg QPS (`~175k` peak QPS).
* **Stage 1 Retrieval:** FAISS HNSW/IVF over `50M` 64-d FP16/INT8 item vectors (`~6.4 GB` index) → `1000` candidates in `~5 ms`.
* **Stage 2 Scoring:** `1,000` candidates $\times$ `128` features scored via batched matrix multiply on CPU/GPU → `~15 ms`.

---

## 4. Data Model
* **Candidate Item:** `{item_id, creator_id, category, item_emb[32], popularity_q}`
* **Multi-Objective Prediction:** `{p_click, p_watch, p_hide, utility_score, ecpm}`
* **Impression Log:** `{req_id, item_id, shown_position, p_click_raw, p_click_calibrated, clicked}`

---

## 5. Architecture
```text
  [10,000+ Corpus] ──► Stage 1: Two-Tower + FAISS ANN (<5ms) ──► [Top 200 Candidates]
                                                                        │
                                                                        ▼
  [Final Top 10] ◄── Stage 3: Diversity Reranker ◄── Stage 2: Multi-Objective MMoE + logQ/Platt Calibration
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Two-Tower + FAISS** vs. Scoring All Items | Decouples user & item computation so item vectors precompute offline and ANN runs in $O(\log N)$. | Cannot model **user $\times$ item cross-features** in Stage 1 (left to Stage 2!). |
| **MMoE Multi-Objective Fusion** vs. Single Click Model | Balances engagement (`Click`, `WatchTime`) against integrity (`Hide`/clickbait). | Requires tuning utility weights $(w_1, w_2, w_3)$ via online A/B tests. |
| **`logQ` Bias Correction + Calibration** | Restores true calibrated `pCTR` after non-uniform negative sampling so Ad `eCPM` auctions stay accurate. | Slight variance increase on extreme rare items; requires accurate sampling-probability estimates $Q(i)$. |

---

## 7. Implementation & How to Run
* **Stack:** Python + `faiss-cpu` + `numpy` + `scikit-learn` (`src/retrieval.py`, `src/ranker_mmoe.py`, `src/calibration.py`, `run_demo.py`).
```bash
docker compose -f labs/lab-15-ranking-calibration/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-15-ranking-calibration/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] STAGE 1 RETRIEVAL (TWO-TOWER + FAISS ANN: 20,000 -> 200)
  FAISS Exact Flat : 0.224 ms
  FAISS IVF ANN    : 0.255 ms | Recall@200 = 0.63

[2] STAGE 2+3 MULTI-OBJECTIVE MMoE + DIVERSITY RERANKER (2.92 ms)
  Click-only top 10     -> clickbait=10/10 | avg_hide=0.499
  MMoE + Diversity top10-> clickbait=0/10 | avg_hide=0.064 | creators_unique=9
  Position-bias logged  -> #1 pos=1 item=12325 utility=2.24

[3] BREAK IT: NEGATIVE DOWNSAMPLING (10%) BREAKS AD eCPM -> FIXED BY logQ + PLATT CALIBRATION
  True CTR               : 0.0502
  Uncalibrated (raw)     : mean_pCTR=0.2961 | ECE=0.2459 | eCPM_MAE=$1.3245 (OVERBIDS!)
  With logQ Correction   : mean_pCTR=0.0545 | ECE=0.0054
  With Platt Calibration : mean_pCTR=0.0496 | ECE=0.0048 | eCPM_MAE=$0.0299
```

### Key Takeaways From What We Observed
1. **Multi-Objective vs. Single-Objective:** Ranking by `p_click` alone filled **10/10** slots with clickbait (`avg_hide=0.499`). Multi-objective MMoE utility + diversity reranking dropped clickbait to **0/10** (`avg_hide=0.064`, `9` unique creators) in `2.92 ms`.
2. **Negative Sampling Bias & Auction Calibration:** Training with `10%` negative downsampling made raw `pCTR` predict `0.2961` instead of `0.0502` (`eCPM_MAE=$1.3245`). Applying **`logQ` correction** cut ECE **45x** (`0.2459 -> 0.0054`), and Platt calibration brought `eCPM_MAE` down to **`$0.0299`**.

---

## 9. Interview Debrief
* **When to Use:** Meta/TikTok/YouTube feeds, Amazon search, Google Ads auctions.
* **Real-World Equivalents:** FAISS / ScaNN / Milvus (Stage 1 ANN), Two-Tower + DCNv2 / MMoE / PLE (Stage 2), Thompson/Diversity Rerankers (Stage 3).
* **Common Interview Trap Questions:**
  1. *"Why didn't `FAISS IVF` beat `IndexFlatIP` on 20k vectors, and when does IVF/HNSW win?"* → On 20k vectors (`2.5 MB`), Flat fits in L3 CPU cache. At **50M–1B vectors**, Flat scans take seconds while IVF/HNSW stays `<10 ms`, trading `Recall@K` via `nprobe`/`efSearch`.
  2. *"Why does calibration matter MORE for Ads (`pCTR * Bid`) than organic feeds?"* → Organic feeds only care about **relative ordering** (AUC/NDCG), whereas Ad Auctions multiply `pCTR * Bid` against competitor bids and charge real money—uncalibrated `pCTR` breaks auction truthfulness and ROI!

