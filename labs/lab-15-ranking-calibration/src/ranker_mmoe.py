"""Stage 2 Multi-Objective Scorer (MMoE-style) + Stage 3 Diversity & Position-Bias Reranker."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class RankedItem:
    item_id: int
    creator_id: str
    is_clickbait: bool
    p_click: float
    p_watch: float
    p_hide: float
    utility: float
    shown_position: int = 0


def score_multi_objective(
    item_vecs: np.ndarray,
    user_vec: np.ndarray,
    candidate_ids: np.ndarray,
) -> list[RankedItem]:
    rng = np.random.default_rng(99)
    scored: list[RankedItem] = []

    for cid in candidate_ids:
        cid_int = int(cid)
        dot = float(np.dot(item_vecs[cid_int], user_vec))
        # Simulate popular clickbait creator who dominates raw clicks
        is_clickbait = (cid_int % 9 == 0)
        creator = "creator_viral" if (cid_int % 5 == 0) else f"creator_{cid_int % 40}"

        # Multi-task MMoE-style task heads:
        p_click = float(np.clip(0.35 + 0.45 * dot + (0.35 if is_clickbait else 0.0) + rng.normal(0, 0.04), 0.01, 0.99))
        p_watch = float(np.clip(0.40 + 0.50 * dot + (-0.30 if is_clickbait else 0.15) + rng.normal(0, 0.04), 0.01, 0.99))
        p_hide = float(np.clip(0.05 + (0.45 if is_clickbait else 0.02) + rng.normal(0, 0.02), 0.01, 0.95))

        # Pareto multi-objective utility formula
        utility = (1.0 * p_click) + (2.0 * p_watch) - (2.5 * p_hide)
        scored.append(
            RankedItem(
                item_id=cid_int,
                creator_id=creator,
                is_clickbait=is_clickbait,
                p_click=round(p_click, 3),
                p_watch=round(p_watch, 3),
                p_hide=round(p_hide, 3),
                utility=round(utility, 3),
            )
        )
    return scored


def rerank_with_diversity(items: list[RankedItem], top_n: int = 10, max_per_creator: int = 2) -> list[RankedItem]:
    """Enforce creator diversity caps & record shown_position for Position-Bias IPW logging."""
    ordered = sorted(items, key=lambda x: x.utility, reverse=True)
    creator_counts: Counter[str] = Counter()
    final: list[RankedItem] = []
    for item in ordered:
        if creator_counts[item.creator_id] >= max_per_creator:
            continue
        creator_counts[item.creator_id] += 1
        final.append(
            RankedItem(
                item_id=item.item_id,
                creator_id=item.creator_id,
                is_clickbait=item.is_clickbait,
                p_click=item.p_click,
                p_watch=item.p_watch,
                p_hide=item.p_hide,
                utility=item.utility,
                shown_position=len(final) + 1,
            )
        )
        if len(final) >= top_n:
            break
    return final
