"""Covariate Drift (PSI + KS-Test) and Slice Calibration (ECE) Monitor."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from scipy.stats import ks_2samp


def compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    quantiles = np.linspace(0, 1, bins + 1)
    edges = np.unique(np.quantile(expected, quantiles))
    if len(edges) < 3:
        return 0.0
    edges[0], edges[-1] = -np.inf, np.inf
    exp_counts, _ = np.histogram(expected, bins=edges)
    act_counts, _ = np.histogram(actual, bins=edges)
    exp_pct = np.clip(exp_counts / len(expected), 1e-4, 1.0)
    act_pct = np.clip(act_counts / len(actual), 1e-4, 1.0)
    return float(np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct)))


@dataclass(frozen=True)
class DriftReport:
    stable_psi: float
    stable_ks_p: float
    drifted_psi: float
    drifted_ks_p: float
    global_ece: float
    mobile_slice_ece: float
    desktop_slice_ece: float


def run_drift_and_slice_checks() -> DriftReport:
    rng = np.random.default_rng(101)
    baseline = rng.normal(0.0, 1.0, size=3000)
    stable_live = rng.normal(0.02, 1.02, size=3000)
    drifted_live = rng.normal(1.25, 1.4, size=3000)  # Covariate shift!

    _, p_stable = ks_2samp(baseline, stable_live)
    _, p_drift = ks_2samp(baseline, drifted_live)

    # Slice ECE: Desktop (85% traffic) well-calibrated; Mobile (15% traffic) severely miscalibrated!
    y_desk = rng.binomial(1, 0.20, size=1700)
    p_desk = np.full(1700, 0.20)
    y_mob = rng.binomial(1, 0.05, size=300)
    p_mob = np.full(300, 0.45)  # Broken mobile feature!

    global_ece = abs(float(np.mean(np.concatenate([y_desk, y_mob]))) - float(np.mean(np.concatenate([p_desk, p_mob]))))
    desk_ece = abs(float(np.mean(y_desk)) - float(np.mean(p_desk)))
    mob_ece = abs(float(np.mean(y_mob)) - float(np.mean(p_mob)))

    return DriftReport(
        stable_psi=round(compute_psi(baseline, stable_live), 4),
        stable_ks_p=round(float(p_stable), 4),
        drifted_psi=round(compute_psi(baseline, drifted_live), 4),
        drifted_ks_p=float(f"{p_drift:.2e}"),
        global_ece=round(global_ece, 4),
        mobile_slice_ece=round(mob_ece, 4),
        desktop_slice_ece=round(desk_ece, 4),
    )
