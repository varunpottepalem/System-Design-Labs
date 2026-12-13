# Lab 16 — Pattern: Online Adaptation, Delayed Feedback & Safe ML Rollouts

> **Final Phase 4 Lab (Tier-1 ML & MLOps):** Abstracted Python + `Redpanda` + `Redis` + `NumPy`/`scikit-learn`.

---

## 1. The Problem & Trigger
Deploying a static daily-batch model into production breaks in three ways:
1. **Stale Models Miss Viral Trends:** Waiting 24 hours for a Spark batch retrain misses breaking news, viral creators, or new fraud attack patterns appearing within minutes.
2. **Delayed Ground-Truth Labels:** In Ad Conversions and Fraud Chargebacks, you don't know if a prediction was truly positive until hours, days, or weeks later—so treating un-converted impressions as negatives creates **false-negative bias**, and you can't wait 30 days to notice model degradation!
3. **Unsafe Rollouts & Static A/B Regret:** Swapping 100% traffic to a new model risks revenue outages; static 50/50 A/B tests waste weeks of traffic on an inferior variant instead of dynamically routing toward the winner.

---

## 2. Requirements (FRs & NFRs)

### Functional Requirements (FRs)
* **Hybrid Batch + Online Streaming Learner (`online_learner.py`):**
  * Consumes live interaction events from **Redpanda** and performs incremental **FTRL / SGD online updates** on sparse/linear weights within seconds while preserving stability.
* **Delayed Feedback Attribution Window (`online_learner.py`):**
  * Buffers prediction logs by `pred_id`; joins delayed fraud/conversion labels arriving `T` ticks later and applies **importance-weighting** ($w = 1 / (1 - P(\text{delay} > t))$) so recent un-attributed rows don't bias CTR downward!
* **Safe Rollout & Exploration Router (`model_router.py`):**
  * Supports **Shadow** (async mirror, zero user impact), **Canary** (5% traffic), **Static A/B** (50/50), and **Thompson-Sampling Multi-Armed Bandit (MAB)** minimizing cumulative regret.
* **Interim Drift & Calibration Monitoring (`drift_monitor.py`):**
  * Computes **Population Stability Index (PSI)** and **Kolmogorov-Smirnov (KS)** covariate drift alerts + **Slice ECE** (e.g., mobile vs. desktop) before delayed labels arrive!

### Non-Functional Requirements (NFRs)
* **Zero-Risk Shadowing:** Shadow model latency/failures never block live production response.
* **Early Alerting:** PSI $> 0.25$ fires drift alert immediately on covariate shift without waiting for delayed labels.

---

## 3. Capacity Estimation
* `50,000` live inference events/s logged to Redpanda (`~300 B` = `15 MB/s`), joined asynchronously with delayed conversions (`5%` rate) in a streaming window, updating online adapter weights every `1–5s`.

---

## 4. Data Model
* **Prediction Log (`pred_id PK`):** `{pred_id, ts, features_vec, p_pred, variant, slice_key}`
* **Delayed Label Event:** `{pred_id, label_ts, true_label}`
* **Bandit Posterior State (Beta):** `{alpha_success, beta_fail}` per model arm.

---

## 5. Architecture
```text
  [ Live Requests ] ──► [ Model Router (Shadow / Canary / A/B / Thompson MAB) ]
                              │                              │ (async mirror)
                              ▼                              ▼
                       [ Prod Model ]                 [ Shadow Candidate ]
                              │
                              ▼
                     [ Redpanda: pred-logs ] ──► [ PSI / KS Drift Monitor ] (instant alert!)
                              │
                              ▼ (+ delayed labels T ticks later)
                    [ Delayed Join + Importance Weighting ] ──► [ Online FTRL/SGD Updater ]
```

---

## 6. Design Decisions & Tradeoffs (Why Each Choice?)

| Decision | Why We Chose It | Tradeoff / Alternative Rejected |
| :--- | :--- | :--- |
| **Hybrid Batch + Online Learning** | Captures minute-level trends via lightweight online updates while daily batch resets prevent catastrophic forgetting. | Pure online deep-net training risks instability/feedback echo chambers without regular batch checkpoints & exploration. |
| **Thompson-Sampling MAB** vs. Static A/B | Automatically shifts traffic to the better model, cutting **regret** by $>50\%$. | Harder to compute classical fixed-horizon p-values than static 50/50 A/B tests. |
| **PSI / KS Drift Monitor** | Detects upstream data/feature shifts immediately—even when ground-truth chargebacks take 30 days. | Covariate drift doesn't always prove accuracy drop (still need delayed label join for true AUC/ECE). |

---

## 7. Implementation & How to Run
* **Stack:** `redpandadata/redpanda:latest` (`pred-logs`), `redis:7-alpine`, Python (`numpy`, `scikit-learn`, `scipy`, `src/online_learner.py`, `src/model_router.py`, `src/drift_monitor.py`).
```bash
docker compose -f labs/lab-16-online-ml-rollouts/docker-compose.yml --profile tools run --rm --build runner python run_demo.py
docker compose -f labs/lab-16-online-ml-rollouts/docker-compose.yml down -v
```

---

## 8. Observed Results ("Break It on Purpose" Output)
```text
[1] BREAK IT: CONCEPT SHIFT + DELAYED LABELS (REDPANDA PREDICTION LOGS)
  Static Batch Model (post-shift)     : AUC = 0.4268 (STALE!)
  Naive Immediate Label Update        : mean_p = 0.1209 vs true=0.34 (BIASED LOW!)
  Online Delayed-Join Update          : AUC = 0.9122 | mean_p = 0.3558 (ADAPTED!)

[2] SAFE ROLLOUTS: SHADOW ISOLATION + STATIC A/B VS THOMPSON-SAMPLING MAB (2,000 ROUNDS)
  Shadow Mode Errors Isolated         : 5/5 (0 prod impact)
  Static 50/50 A/B Test               : arm_B=50.0% | regret=90.0
  Thompson-Sampling MAB               : arm_B=98.3% | regret=3.1 (96.6% less regret!)

[3] INTERIM MONITORING (BEFORE DELAYED LABELS): PSI/KS DRIFT & SLICE ECE
  Stable Window  : PSI = 0.0047 (<0.1 ok) | KS p=0.3703
  Drifted Window : PSI = 1.01 (>0.25 ALERT!) | KS p=1.26e-233
  Slice ECE Trap : global_ECE=0.0595 (looks fine!) vs mobile_slice_ECE=0.4067 (BROKEN!) desktop=0.0018
```

### Key Takeaways From What We Observed
1. **Delayed Labels + Online Learning:** Under concept shift, a stale static batch model fell to `0.4268` AUC. Updating immediately on un-attributed labels severely underestimated positive rate (`0.1209` vs `0.34`), whereas joining delayed labels recovered **`0.9122` AUC** and calibrated `mean_p=0.3558`.
2. **Thompson-Sampling MAB:** Automatically shifted `98.3%` of traffic to the winning model, slashing cumulative regret by **96.6%** (`90.0 -> 3.1`) vs. static 50/50 A/B.
3. **PSI + Slice ECE:** PSI jumped from `0.0047 -> 1.01` immediately on covariate shift (before delayed labels arrived!), while Slice ECE exposed a `0.4067` mobile calibration bug masked by `0.0595` global ECE.

---

## 9. Interview Debrief
* **When to Use:** Fraud detection (30–90d chargebacks), Ad conversions, trending feeds, dynamic pricing.
* **Real-World Equivalents:** FTRL-Proximal (Google Ads online learning), Seldon Core / BentoML / KServe (Shadow/Canary/MAB), Evidently / WhyLogs (PSI/Drift).
* **Common Interview Trap Questions:**
  1. *"What happens if you continuously update an online model ONLY on items the current model chose to show?"* → **Echo Chamber / Selection Bias**: reserve `1%–5%` exploration traffic (Thompson Sampling / Epsilon-Greedy) to keep collecting unbiased feedback on unseen items.
  2. *"Why not wait for 100% of delayed chargebacks before updating the model?"* → Fraudsters drain millions before day 30; use short-window **proxy labels** (24h account lock / manual review) + **importance-weighted delayed updates** + **PSI covariate alerts** in the interim.

