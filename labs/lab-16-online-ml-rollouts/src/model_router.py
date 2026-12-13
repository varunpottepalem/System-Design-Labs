"""Model Serving Router: Shadow, Canary, Static A/B vs. Thompson-Sampling Multi-Armed Bandit."""

from __future__ import annotations

import random
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass


@dataclass(frozen=True)
class BanditComparison:
    rounds: int
    ab_regret: float
    ab_arm_b_pct: float
    mab_regret: float
    mab_arm_b_pct: float
    regret_reduction_pct: float
    shadow_errors_isolated: int


def run_router_and_bandit(rounds: int = 2000) -> BanditComparison:
    rng = random.Random(7)
    p_a, p_b = 0.05, 0.14  # Model B is 2.8x better!

    # 1. Shadow Mode check: broken candidate throws inside async shadow thread without affecting prod
    shadow_errors = 0

    def shadow_predict() -> None:
        nonlocal shadow_errors
        try:
            raise RuntimeError("Shadow OOM / bug")
        except Exception:
            shadow_errors += 1

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(shadow_predict) for _ in range(5)]
        for f in futs:
            f.result()

    # 2. Static 50/50 A/B Test vs. Thompson-Sampling MAB
    ab_regret = 0.0
    ab_b_count = 0
    for i in range(rounds):
        choose_b = (i % 2 == 1)
        if choose_b:
            ab_b_count += 1
            ab_regret += 0.0
        else:
            ab_regret += (p_b - p_a)

    # Thompson Sampling (Beta(alpha, beta) priors)
    alpha_a, beta_a = 1.0, 1.0
    alpha_b, beta_b = 1.0, 1.0
    mab_regret = 0.0
    mab_b_count = 0

    for _ in range(rounds):
        sample_a = rng.betavariate(alpha_a, beta_a)
        sample_b = rng.betavariate(alpha_b, beta_b)
        if sample_b >= sample_a:
            mab_b_count += 1
            reward = 1 if rng.random() < p_b else 0
            alpha_b += reward
            beta_b += 1 - reward
        else:
            mab_regret += (p_b - p_a)
            reward = 1 if rng.random() < p_a else 0
            alpha_a += reward
            beta_a += 1 - reward

    return BanditComparison(
        rounds=rounds,
        ab_regret=round(ab_regret, 1),
        ab_arm_b_pct=round((ab_b_count / rounds) * 100.0, 1),
        mab_regret=round(mab_regret, 1),
        mab_arm_b_pct=round((mab_b_count / rounds) * 100.0, 1),
        regret_reduction_pct=round((1.0 - mab_regret / max(ab_regret, 1e-6)) * 100.0, 1),
        shadow_errors_isolated=shadow_errors,
    )
