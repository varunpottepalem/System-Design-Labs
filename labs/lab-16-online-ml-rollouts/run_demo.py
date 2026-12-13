"""Lab 16 Verification & Break-It Suite: Online Adaptation, Delayed Labels, MAB & Drift."""

from __future__ import annotations

import os

from src.drift_monitor import run_drift_and_slice_checks
from src.model_router import run_router_and_bandit
from src.online_learner import run_online_and_delayed_feedback

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def main() -> None:
    print("=" * 72)
    print("LAB 16: PATTERN — ONLINE ADAPTATION, DELAYED FEEDBACK & SAFE ROLLOUTS")
    print("=" * 72)

    ol = run_online_and_delayed_feedback(BOOTSTRAP)
    print("\n[1] BREAK IT: CONCEPT SHIFT + DELAYED LABELS (REDPANDA PREDICTION LOGS)")
    print(f"  Static Batch Model (post-shift)     : AUC = {ol.static_post_shift_auc} (STALE!)")
    print(f"  Naive Immediate Label Update        : mean_p = {ol.naive_immediate_mean_p} vs true={ol.true_post_shift_pos_rate} (BIASED LOW!)")
    print(f"  Online Delayed-Join Update          : AUC = {ol.online_delayed_join_auc} | mean_p = {ol.online_delayed_mean_p} (ADAPTED!)")

    mab = run_router_and_bandit(rounds=2000)
    print("\n[2] SAFE ROLLOUTS: SHADOW ISOLATION + STATIC A/B VS THOMPSON-SAMPLING MAB (2,000 ROUNDS)")
    print(f"  Shadow Mode Errors Isolated         : {mab.shadow_errors_isolated}/5 (0 prod impact)")
    print(f"  Static 50/50 A/B Test               : arm_B={mab.ab_arm_b_pct}% | regret={mab.ab_regret}")
    print(f"  Thompson-Sampling MAB               : arm_B={mab.mab_arm_b_pct}% | regret={mab.mab_regret} ({mab.regret_reduction_pct}% less regret!)")

    dr = run_drift_and_slice_checks()
    print("\n[3] INTERIM MONITORING (BEFORE DELAYED LABELS): PSI/KS DRIFT & SLICE ECE")
    print(f"  Stable Window  : PSI = {dr.stable_psi} (<0.1 ok) | KS p={dr.stable_ks_p}")
    print(f"  Drifted Window : PSI = {dr.drifted_psi} (>0.25 ALERT!) | KS p={dr.drifted_ks_p}")
    print(f"  Slice ECE Trap : global_ECE={dr.global_ece} (looks fine!) vs mobile_slice_ECE={dr.mobile_slice_ece} (BROKEN!) desktop={dr.desktop_slice_ece}")


if __name__ == "__main__":
    main()
