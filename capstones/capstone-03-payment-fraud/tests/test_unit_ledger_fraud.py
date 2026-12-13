"""Strict TDD (RED phase): Unit tests written BEFORE fraud ML & ledger services."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.payment_gateway.fraud_ml import FraudScorer  # noqa: E402


def test_champion_blocks_high_velocity_and_isolates_broken_shadow() -> None:
    scorer = FraudScorer()

    def failing_shadow(_features: list[float]) -> float:
        raise RuntimeError("Shadow OOM / bug!")

    safe_res = scorer.score_with_shadow(
        txn_count_1m=1, amount_cents=2500, distinct_receivers=1, shadow_fn=failing_shadow
    )
    assert safe_res["blocked"] is False
    assert safe_res["shadow_error"] is True  # Isolated without crashing champion!

    risky_res = scorer.score_with_shadow(
        txn_count_1m=12, amount_cents=95_000, distinct_receivers=6, shadow_fn=failing_shadow
    )
    assert risky_res["score"] >= 0.85
    assert risky_res["blocked"] is True


def test_online_sgd_delayed_chargeback_update_raises_risk_score() -> None:
    scorer = FraudScorer()
    feats = [3.0, 4.5, 2.0]  # borderline feature vector
    before = scorer.predict_prob(feats)
    for _ in range(5):
        scorer.online_update(feats, label=1)
    after = scorer.predict_prob(feats)
    assert after > before
