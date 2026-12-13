"""Lab 15 Verification & Break-It Suite: FAISS Funnel, Multi-Objective MMoE & logQ/Platt Calibration."""

from __future__ import annotations

import time

from src.calibration import run_calibration_experiment
from src.ranker_mmoe import rerank_with_diversity, score_multi_objective
from src.retrieval import build_corpus_and_retrieve


def main() -> None:
    print("=" * 72)
    print("LAB 15: PATTERN — MULTI-STAGE RANKING, BIAS CORRECTION & CALIBRATION")
    print("=" * 72)

    item_vecs, user_vec, ret = build_corpus_and_retrieve(corpus_size=20_000, dim=32, top_k=200)
    print("\n[1] STAGE 1 RETRIEVAL (TWO-TOWER + FAISS ANN: 20,000 -> 200)")
    print(f"  FAISS Exact Flat : {ret.flat_ms} ms")
    print(f"  FAISS IVF ANN    : {ret.ivf_ms} ms | Recall@200 = {ret.ivf_recall_at_k}")

    t0 = time.perf_counter()
    scored = score_multi_objective(item_vecs, user_vec, ret.candidate_ids)
    click_only_top10 = sorted(scored, key=lambda x: x.p_click, reverse=True)[:10]
    mmoe_div_top10 = rerank_with_diversity(scored, top_n=10, max_per_creator=2)
    stage23_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    click_only_cb = sum(1 for x in click_only_top10 if x.is_clickbait)
    click_only_avg_hide = round(sum(x.p_hide for x in click_only_top10) / 10, 3)
    mmoe_cb = sum(1 for x in mmoe_div_top10 if x.is_clickbait)
    mmoe_avg_hide = round(sum(x.p_hide for x in mmoe_div_top10) / 10, 3)

    print(f"\n[2] STAGE 2+3 MULTI-OBJECTIVE MMoE + DIVERSITY RERANKER ({stage23_ms} ms)")
    print(f"  Click-only top 10     -> clickbait={click_only_cb}/10 | avg_hide={click_only_avg_hide}")
    print(f"  MMoE + Diversity top10-> clickbait={mmoe_cb}/10 | avg_hide={mmoe_avg_hide} | creators_unique={len({x.creator_id for x in mmoe_div_top10})}")
    print(f"  Position-bias logged  -> #1 pos={mmoe_div_top10[0].shown_position} item={mmoe_div_top10[0].item_id} utility={mmoe_div_top10[0].utility}")

    cal = run_calibration_experiment(n_samples=25_000, neg_sample_rate=0.10)
    print("\n[3] BREAK IT: NEGATIVE DOWNSAMPLING (10%) BREAKS AD eCPM -> FIXED BY logQ + PLATT CALIBRATION")
    print(f"  True CTR               : {cal.true_ctr}")
    print(f"  Uncalibrated (raw)     : mean_pCTR={cal.raw_mean_pctr} | ECE={cal.raw_ece} | eCPM_MAE=${cal.raw_ecpm_mae} (OVERBIDS!)")
    print(f"  With logQ Correction   : mean_pCTR={cal.logq_mean_pctr} | ECE={cal.logq_ece}")
    print(f"  With Platt Calibration : mean_pCTR={cal.platt_mean_pctr} | ECE={cal.platt_ece} | eCPM_MAE=${cal.platt_ecpm_mae}")


if __name__ == "__main__":
    main()
