"""Strict TDD (RED phase): Unit tests written BEFORE RecSys & Ads ML services."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.ranking_svc.ml_core import (  # noqa: E402
    calibrate_logq_platt,
    compute_mmoe_utility,
    compute_psi,
    pit_asof_feature_join,
    salt_partition_key,
    ThompsonMAB,
)


def test_pit_asof_prevents_future_leakage() -> None:
    events = [{"user_id": "u1", "ts": 100}, {"user_id": "u1", "ts": 300}]
    snapshots = [
        {"user_id": "u1", "ts": 50, "hist_ctr": 0.10},
        {"user_id": "u1", "ts": 250, "hist_ctr": 0.45},
    ]
    joined = pit_asof_feature_join(events, snapshots)
    assert joined[0]["hist_ctr"] == 0.10
    assert joined[1]["hist_ctr"] == 0.45


def test_logq_platt_calibration_restores_ece_and_ecpm() -> None:
    ece_before, ece_after, ecpm_err = calibrate_logq_platt(seed=42)
    assert ece_before > 0.10
    assert ece_after < 0.025
    assert ecpm_err < 0.15


def test_mmoe_suppresses_clickbait_and_mab_minimizes_regret() -> None:
    clickbait_u = compute_mmoe_utility(p_click=0.80, p_watch=0.05, p_hide=0.45)
    quality_u = compute_mmoe_utility(p_click=0.35, p_watch=0.75, p_hide=0.02)
    assert quality_u > clickbait_u

    mab = ThompsonMAB(true_ctrs={"A": 0.04, "B": 0.12}, seed=42)
    summary = mab.run(rounds=800)
    assert summary["chosen_pct"]["B"] > 75.0
    assert summary["regret"] < summary["ab_regret"]


def test_skew_salting_spreads_keys_and_psi_detects_drift() -> None:
    salts = {salt_partition_key("celeb-1", shard_idx=i, num_shards=8) for i in range(64)}
    assert len(salts) == 8

    import numpy as np

    rng = np.random.default_rng(7)
    base = rng.normal(0.0, 1.0, size=1000)
    drifted = rng.normal(1.2, 1.1, size=1000)
    assert compute_psi(base, base) < 0.05
    assert compute_psi(base, drifted) > 0.25
