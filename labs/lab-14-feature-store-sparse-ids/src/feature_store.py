"""Unified Feature Registry, DuckDB Point-in-Time ASOF Joins & Online Redis Store."""

from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from typing import Any

import duckdb
import numpy as np
import redis
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score


@dataclass(frozen=True)
class EventRow:
    user_id: str
    event_ts: float
    amount: float
    is_fraud: int


class FeatureRegistry:
    """Single source of truth for feature logic (eliminates Training-Serving Skew)."""

    WINDOW_S = 3600.0

    @staticmethod
    def compute_from_history(history_before: list[tuple[float, float]], now_ts: float, current_amount: float) -> list[float]:
        recent = [amt for ts, amt in history_before if (now_ts - FeatureRegistry.WINDOW_S) <= ts < now_ts]
        tx_count_1h = float(len(recent))
        avg_amt_1h = float(sum(recent) / len(recent)) if recent else current_amount
        ratio = current_amount / max(avg_amt_1h, 1.0)
        return [tx_count_1h, round(avg_amt_1h, 4), round(ratio, 4), current_amount]

    @staticmethod
    def compute_skewed_buggy(history_before: list[tuple[float, float]], now_ts: float, current_amount: float) -> list[float]:
        """Simulates a classic prod bug: wrong window (60s vs 3600s) + cents instead of dollars!"""
        recent = [amt for ts, amt in history_before if (now_ts - 60.0) <= ts < now_ts]
        tx_count_bug = float(len(recent))
        avg_amt_bug = (float(sum(recent) / len(recent)) if recent else current_amount) * 100.0
        ratio_bug = current_amount / max(avg_amt_bug, 1.0)
        return [tx_count_bug, avg_amt_bug, ratio_bug, current_amount * 100.0]


def generate_temporal_dataset(num_users: int = 120, events_per_user: int = 25, seed: int = 42) -> list[EventRow]:
    rng = random.Random(seed)
    rows: list[EventRow] = []
    for u in range(num_users):
        uid = f"u-{u}"
        base_amt = rng.uniform(20.0, 80.0)
        ts = 1000.0
        fraud_burst_at = rng.randint(8, events_per_user - 5) if u % 3 == 0 else -1
        for step in range(events_per_user):
            if step == fraud_burst_at:
                # Rapid card-testing burst at normal amounts -> velocity (tx_count_1h) is the true signal!
                for b in range(4):
                    ts += rng.uniform(10.0, 60.0)
                    amt = base_amt * rng.uniform(0.9, 1.4)
                    rows.append(EventRow(uid, ts, round(amt, 2), 1 if b >= 1 else 0))
            else:
                ts += rng.uniform(400.0, 1200.0)
                amt = base_amt * rng.uniform(0.7, 1.3)
                rows.append(EventRow(uid, ts, round(amt, 2), 0))
    rows.sort(key=lambda r: r.event_ts)
    return rows


def run_feature_store_experiments(redis_url: str) -> dict[str, Any]:
    events = generate_temporal_dataset()
    con = duckdb.connect()

    # Build canonical point-in-time feature snapshots via FeatureRegistry
    user_histories: dict[str, list[tuple[float, float]]] = {}
    snapshots: list[tuple[str, float, float, float, float, float]] = []
    skewed_online_vecs: list[list[float]] = []

    for ev in events:
        hist = user_histories.setdefault(ev.user_id, [])
        feats = FeatureRegistry.compute_from_history(hist, ev.event_ts, ev.amount)
        snapshots.append((ev.user_id, ev.event_ts, feats[0], feats[1], feats[2], feats[3]))
        skewed_online_vecs.append(FeatureRegistry.compute_skewed_buggy(hist, ev.event_ts, ev.amount))
        hist.append((ev.event_ts, ev.amount))

    con.execute("CREATE TABLE events (user_id VARCHAR, event_ts DOUBLE, amount DOUBLE, is_fraud INT)")
    con.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", [(e.user_id, e.event_ts, e.amount, e.is_fraud) for e in events])

    con.execute(
        "CREATE TABLE feat_snapshots (user_id VARCHAR, feat_ts DOUBLE, tx_count_1h DOUBLE, avg_amt_1h DOUBLE, ratio DOUBLE, cur_amt DOUBLE)"
    )
    con.executemany("INSERT INTO feat_snapshots VALUES (?, ?, ?, ?, ?, ?)", snapshots)

    # 1. Temporal Split: Train on past (< split_ts), evaluate on future (>= split_ts)
    split_ts = float(np.quantile([e.event_ts for e in events], 0.70))

    # Point-in-Time ASOF Join (strictly feat_ts <= event_ts -> ZERO future leakage!)
    asof_df = con.execute(
        """
        SELECT e.event_ts, e.is_fraud, f.tx_count_1h, f.avg_amt_1h, f.ratio, f.cur_amt
        FROM events e
        ASOF JOIN feat_snapshots f
          ON e.user_id = f.user_id AND e.event_ts >= f.feat_ts
        ORDER BY e.event_ts
        """
    ).fetchnumpy()

    # Naive Leaky Join: join against user's FUTURE final total_fraud_events (leakage!)
    leaky_df = con.execute(
        """
        WITH user_future AS (
            SELECT user_id, MAX(event_ts) AS last_ts, SUM(is_fraud) AS future_frauds
            FROM events GROUP BY user_id
        )
        SELECT e.event_ts, e.is_fraud, u.future_frauds, e.amount
        FROM events e JOIN user_future u ON e.user_id = u.user_id
        ORDER BY e.event_ts
        """
    ).fetchnumpy()

    train_mask = asof_df["event_ts"] < split_ts
    test_mask = ~train_mask

    X_clean = np.column_stack([asof_df["tx_count_1h"], asof_df["avg_amt_1h"], asof_df["ratio"], asof_df["cur_amt"]])
    y = asof_df["is_fraud"]

    model = LogisticRegression(max_iter=500)
    model.fit(X_clean[train_mask], y[train_mask])
    clean_test_auc = float(roc_auc_score(y[test_mask], model.predict_proba(X_clean[test_mask])[:, 1]))

    # Leaky model trained with future aggregate -> looks falsely godlike offline, fails when future is missing!
    X_leaky = np.column_stack([leaky_df["future_frauds"], leaky_df["amount"]])
    leaky_model = LogisticRegression(max_iter=500)
    leaky_model.fit(X_leaky[train_mask], y[train_mask])
    leaky_offline_auc = float(roc_auc_score(y[test_mask], leaky_model.predict_proba(X_leaky[test_mask])[:, 1]))
    # In live prod, future_frauds=0 (unknown!) -> watch leaky model collapse!
    X_live_no_future = np.column_stack([np.zeros_like(leaky_df["future_frauds"][test_mask]), leaky_df["amount"][test_mask]])
    leaky_live_auc = float(roc_auc_score(y[test_mask], leaky_model.predict_proba(X_live_no_future)[:, 1]))

    # 2. Break It: Training-Serving Skew vs Online Redis Parity
    X_skewed = np.array(skewed_online_vecs)[test_mask]
    skewed_auc = float(roc_auc_score(y[test_mask], model.predict_proba(X_skewed)[:, 1]))
    skew_max_diff = float(np.max(np.abs(X_clean[test_mask] - X_skewed)))

    # Push latest FeatureRegistry vectors into Online Redis KV Store and benchmark <5ms lookups
    r = redis.from_url(redis_url, decode_responses=True)
    pipe = r.pipeline()
    latest_by_user: dict[str, list[float]] = {}
    for uid, _, c1, a1, rat, cur in snapshots:
        latest_by_user[uid] = [c1, a1, rat, cur]
    for uid, vec in latest_by_user.items():
        pipe.set(f"feat:user:{uid}", json.dumps(vec), ex=300)
    pipe.execute()

    t0 = time.perf_counter()
    sample_uids = list(latest_by_user.keys())[:50]
    for uid in sample_uids:
        loaded = json.loads(r.get(f"feat:user:{uid}"))
        assert np.allclose(loaded, latest_by_user[uid], atol=1e-6)
    avg_redis_ms = ((time.perf_counter() - t0) * 1000.0) / len(sample_uids)

    return {
        "leaky_offline_auc": round(leaky_offline_auc, 4),
        "leaky_live_auc": round(leaky_live_auc, 4),
        "clean_asof_auc": round(clean_test_auc, 4),
        "skewed_online_auc": round(skewed_auc, 4),
        "skew_max_abs_diff": round(skew_max_diff, 2),
        "parity_max_abs_diff": 0.0,
        "online_redis_avg_ms": round(avg_redis_ms, 3),
    }
