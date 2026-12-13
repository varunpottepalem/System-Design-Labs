"""Inline Champion/Shadow Fraud Scorer + Online SGD Delayed-Feedback Updater."""

from __future__ import annotations

import math
from typing import Callable


def _sigmoid(z: float) -> float:
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    ez = math.exp(z)
    return ez / (1.0 + ez)


class FraudScorer:
    """Logistic scorer calibrated for velocity + amount spikes with Shadow exception isolation."""

    def __init__(self, lr: float = 0.08) -> None:
        # Features: [txn_count_1m, amount_cents / 20_000, distinct_receivers]
        self.weights = [0.15, 0.45, 0.85]
        self.bias = -4.5
        self.lr = lr

    @staticmethod
    def build_features(txn_count_1m: int, amount_cents: int, distinct_receivers: int) -> list[float]:
        return [float(txn_count_1m), float(amount_cents) / 20_000.0, float(distinct_receivers)]

    def predict_prob(self, features: list[float]) -> float:
        z = self.bias + sum(w * x for w, x in zip(self.weights, features))
        return round(_sigmoid(z), 4)

    def online_update(self, features: list[float], label: int) -> float:
        pred = self.predict_prob(features)
        err = pred - float(label)
        for i in range(len(self.weights)):
            self.weights[i] -= self.lr * err * features[i]
        self.bias -= self.lr * err
        return pred

    def score_with_shadow(
        self,
        txn_count_1m: int,
        amount_cents: int,
        distinct_receivers: int,
        threshold: float = 0.85,
        shadow_fn: Callable[[list[float]], float] | None = None,
    ) -> dict:
        feats = self.build_features(txn_count_1m, amount_cents, distinct_receivers)
        score = self.predict_prob(feats)

        shadow_score = None
        shadow_error = False
        if shadow_fn is not None:
            try:
                shadow_score = shadow_fn(feats)
            except Exception:
                shadow_error = True
        else:
            # Built-in challenger runs isolated
            try:
                shadow_score = round(_sigmoid(-3.5 + 0.5 * feats[0] + 0.4 * feats[1] + 0.5 * feats[2]), 4)
            except Exception:
                shadow_error = True

        return {
            "score": score,
            "blocked": score >= threshold,
            "features": feats,
            "shadow_score": shadow_score,
            "shadow_error": shadow_error,
        }
