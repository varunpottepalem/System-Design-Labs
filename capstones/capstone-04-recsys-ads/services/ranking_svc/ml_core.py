"""Core Tier-1 RecSys & Ads ML primitives: PIT ASOF, logQ+Platt, MMoE, MAB, Salting & PSI."""

from __future__ import annotations

import math

import duckdb
import numpy as np
from sklearn.linear_model import LogisticRegression


def _sigmoid(z: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))


def pit_asof_feature_join(events: list[dict], snapshots: list[dict]) -> list[dict]:
    """Point-in-Time ASOF join using DuckDB to guarantee zero future feature leakage."""
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE ev (user_id VARCHAR, ts BIGINT);")
    con.execute("CREATE TABLE snap (user_id VARCHAR, ts BIGINT, hist_ctr DOUBLE);")
    con.executemany("INSERT INTO ev VALUES (?, ?);", [(e["user_id"], e["ts"]) for e in events])
    con.executemany(
        "INSERT INTO snap VALUES (?, ?, ?);",
        [(s["user_id"], s["ts"], s["hist_ctr"]) for s in snapshots],
    )
    rows = con.execute(
        """
        SELECT e.user_id, e.ts, s.hist_ctr
        FROM ev e
        ASOF JOIN snap s
          ON e.user_id = s.user_id AND e.ts >= s.ts
        ORDER BY e.ts ASC;
        """
    ).fetchall()
    return [{"user_id": r[0], "ts": r[1], "hist_ctr": r[2]} for r in rows]


def _ece(probs: np.ndarray, labels: np.ndarray, n_bins: int = 10) -> float:
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    total = len(probs)
    ece_val = 0.0
    for i in range(n_bins):
        mask = (probs >= bins[i]) & (probs < bins[i + 1] if i < n_bins - 1 else probs <= bins[i + 1])
        if np.any(mask):
            ece_val += (np.sum(mask) / total) * abs(float(np.mean(probs[mask])) - float(np.mean(labels[mask])))
    return float(ece_val)


def calibrate_logq_platt(seed: int = 42) -> tuple[float, float, float]:
    """Demonstrate biased negative sampling inflation -> logQ + Platt ECE recovery."""
    rng = np.random.default_rng(seed)
    n = 6000
    x = rng.normal(0.0, 1.0, size=(n, 3))
    true_logits = -3.1 + 1.1 * x[:, 0] + 0.8 * x[:, 1] - 0.5 * x[:, 2]
    true_probs = _sigmoid(true_logits)
    y = rng.binomial(1, true_probs)

    # Simulate 8x negative downsampling (q_neg = 0.125)
    q_neg = 0.125
    keep = (y == 1) | (rng.random(n) < q_neg)
    x_tr, y_tr = x[keep][:2000], y[keep][:2000]

    clf = LogisticRegression(max_iter=500).fit(x_tr, y_tr)

    x_val, y_val = x[3000:4500], y[3000:4500]
    x_test, y_test = x[4500:], y[4500:]
    true_test = true_probs[4500:]

    raw_val_logits = clf.decision_function(x_val)
    raw_test_logits = clf.decision_function(x_test)
    raw_test_probs = _sigmoid(raw_test_logits)

    # Analytic log(Q) shift restores true base rate + Platt sigmoid tightens calibration
    corr_val_logits = raw_val_logits + math.log(q_neg)
    corr_test_logits = raw_test_logits + math.log(q_neg)
    platt = LogisticRegression(max_iter=500).fit(corr_val_logits.reshape(-1, 1), y_val)
    cal_test_probs = platt.predict_proba(corr_test_logits.reshape(-1, 1))[:, 1]

    ece_before = _ece(raw_test_probs, y_test)
    ece_after = _ece(cal_test_probs, y_test)
    bids = rng.uniform(1.0, 6.0, size=len(y_test))
    ecpm_mae = float(np.mean(np.abs(cal_test_probs * bids - true_test * bids)))
    return round(ece_before, 4), round(ece_after, 4), round(ecpm_mae, 4)


def compute_mmoe_utility(p_click: float, p_watch: float, p_hide: float) -> float:
    return round(0.30 * p_click + 1.00 * p_watch - 1.50 * p_hide, 5)


class ThompsonMAB:
    """Beta-Bernoulli Thompson Sampling online exploration router."""

    def __init__(self, true_ctrs: dict[str, float], seed: int = 42) -> None:
        self.true_ctrs = true_ctrs
        self.rng = np.random.default_rng(seed)
        self.alpha = {k: 1.0 for k in true_ctrs}
        self.beta = {k: 1.0 for k in true_ctrs}
        self.counts = {k: 0 for k in true_ctrs}

    def select_arm(self) -> str:
        samples = {k: float(self.rng.beta(self.alpha[k], self.beta[k])) for k in self.true_ctrs}
        return max(samples, key=samples.get)

    def update(self, arm: str, reward: int) -> None:
        self.counts[arm] += 1
        if reward:
            self.alpha[arm] += 1.0
        else:
            self.beta[arm] += 1.0

    def run(self, rounds: int = 800) -> dict:
        best_ctr = max(self.true_ctrs.values())
        regret = 0.0
        for _ in range(rounds):
            arm = self.select_arm()
            reward = int(self.rng.random() < self.true_ctrs[arm])
            self.update(arm, reward)
            regret += best_ctr - self.true_ctrs[arm]
        mean_ctr = sum(self.true_ctrs.values()) / len(self.true_ctrs)
        ab_regret = rounds * (best_ctr - mean_ctr)
        return {
            "chosen_pct": {k: round((v / rounds) * 100.0, 1) for k, v in self.counts.items()},
            "regret": round(regret, 2),
            "ab_regret": round(ab_regret, 2),
        }


def salt_partition_key(entity_id: str, shard_idx: int, num_shards: int = 8) -> str:
    return f"{entity_id}#{shard_idx % num_shards}"


def compute_psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    quantiles = np.percentile(expected, np.linspace(0, 100, bins + 1))
    quantiles[0] = -np.inf
    quantiles[-1] = np.inf
    exp_counts = np.histogram(expected, bins=quantiles)[0] / len(expected)
    act_counts = np.histogram(actual, bins=quantiles)[0] / len(actual)
    eps = 1e-6
    exp_p = np.clip(exp_counts, eps, None)
    act_p = np.clip(act_counts, eps, None)
    return round(float(np.sum((act_p - exp_p) * np.log(act_p / exp_p))), 4)
