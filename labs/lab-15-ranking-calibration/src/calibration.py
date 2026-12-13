"""Negative Sampling Bias (logQ Correction) & Platt Probability Calibration for Ad eCPM."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from sklearn.linear_model import LogisticRegression


def expected_calibration_error(y_true: np.ndarray, probs: np.ndarray, bins: int = 10) -> float:
    edges = np.linspace(0.0, 1.0, bins + 1)
    ece = 0.0
    n = len(y_true)
    for i in range(bins):
        mask = (probs >= edges[i]) & (probs < edges[i + 1] if i < bins - 1 else probs <= edges[i + 1])
        if np.any(mask):
            acc = float(np.mean(y_true[mask]))
            conf = float(np.mean(probs[mask]))
            ece += (np.sum(mask) / n) * abs(acc - conf)
    return float(ece)


@dataclass(frozen=True)
class CalibrationReport:
    true_ctr: float
    raw_mean_pctr: float
    raw_ece: float
    raw_ecpm_mae: float
    logq_mean_pctr: float
    logq_ece: float
    platt_mean_pctr: float
    platt_ece: float
    platt_ecpm_mae: float


def run_calibration_experiment(n_samples: int = 25_000, neg_sample_rate: float = 0.10) -> CalibrationReport:
    rng = np.random.default_rng(2026)
    X = rng.normal(0, 1, size=(n_samples, 4))
    # True underlying CTR ~ 4.5%
    true_logits = -3.4 + 0.9 * X[:, 0] - 0.6 * X[:, 1] + 0.4 * X[:, 2]
    true_probs = 1.0 / (1.0 + np.exp(-true_logits))
    y = rng.binomial(1, true_probs)
    bids = rng.uniform(1.0, 10.0, size=n_samples)

    split = int(n_samples * 0.7)
    X_tr, y_tr = X[:split], y[:split]
    X_te, y_te, bids_te, true_p_te = X[split:], y[split:], bids[split:], true_probs[split:]

    # Downsample negatives (keep 100% positives, only 10% negatives) -> classic Ads training skew!
    keep_mask = (y_tr == 1) | (rng.random(len(y_tr)) < neg_sample_rate)
    X_ds, y_ds = X_tr[keep_mask], y_tr[keep_mask]

    clf = LogisticRegression(max_iter=500)
    clf.fit(X_ds, y_ds)

    raw_logits_te = clf.decision_function(X_te)
    raw_probs_te = 1.0 / (1.0 + np.exp(-raw_logits_te))

    # Fix 1: Analytical logQ / prior-odds correction: log(P(neg_sampled)/P(pos_sampled)) = log(neg_sample_rate)
    logq_logits_te = raw_logits_te + np.log(neg_sample_rate)
    logq_probs_te = 1.0 / (1.0 + np.exp(-logq_logits_te))

    # Fix 2: Platt Scaling fitted on unbiased validation slice (first 2k of test) -> evaluated on rest
    cal_split = 2_000
    platt = LogisticRegression(max_iter=500)
    platt.fit(raw_logits_te[:cal_split].reshape(-1, 1), y_te[:cal_split])
    platt_probs_te = platt.predict_proba(raw_logits_te[cal_split:].reshape(-1, 1))[:, 1]

    y_eval = y_te[cal_split:]
    bids_eval = bids_te[cal_split:]
    true_ecpm = true_p_te[cal_split:] * bids_eval
    raw_ecpm = raw_probs_te[cal_split:] * bids_eval
    platt_ecpm = platt_probs_te * bids_eval

    return CalibrationReport(
        true_ctr=round(float(np.mean(y_eval)), 4),
        raw_mean_pctr=round(float(np.mean(raw_probs_te[cal_split:])), 4),
        raw_ece=round(expected_calibration_error(y_eval, raw_probs_te[cal_split:]), 4),
        raw_ecpm_mae=round(float(np.mean(np.abs(raw_ecpm - true_ecpm))), 4),
        logq_mean_pctr=round(float(np.mean(logq_probs_te[cal_split:])), 4),
        logq_ece=round(expected_calibration_error(y_eval, logq_probs_te[cal_split:]), 4),
        platt_mean_pctr=round(float(np.mean(platt_probs_te)), 4),
        platt_ece=round(expected_calibration_error(y_eval, platt_probs_te), 4),
        platt_ecpm_mae=round(float(np.mean(np.abs(platt_ecpm - true_ecpm))), 4),
    )
