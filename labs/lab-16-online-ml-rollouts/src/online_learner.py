"""Hybrid Batch + Online SGD Learner with Redpanda Prediction Logs & Delayed Attribution Join."""

from __future__ import annotations

import copy
import json
import time
from dataclasses import dataclass

import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from sklearn.linear_model import SGDClassifier
from sklearn.metrics import roc_auc_score


@dataclass(frozen=True)
class OnlineAdaptReport:
    static_post_shift_auc: float
    naive_immediate_mean_p: float
    true_post_shift_pos_rate: float
    online_delayed_join_auc: float
    online_delayed_mean_p: float


def _ensure_topic(bootstrap: str, topic: str) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="lab16-admin")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=2, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def run_online_and_delayed_feedback(bootstrap: str) -> OnlineAdaptReport:
    rng = np.random.default_rng(42)
    topic = f"pred-logs-{int(time.time())}"
    _ensure_topic(bootstrap, topic)

    # Regime 1 (Batch training): x0 drives positives
    X_batch = rng.normal(0, 1, size=(1500, 3))
    y_batch = rng.binomial(1, 1.0 / (1.0 + np.exp(-(-1.5 + 2.5 * X_batch[:, 0]))))

    base_model = SGDClassifier(loss="log_loss", learning_rate="constant", eta0=0.05, random_state=42)
    base_model.partial_fit(X_batch, y_batch, classes=np.array([0, 1]))

    static_model = copy.deepcopy(base_model)
    naive_model = copy.deepcopy(base_model)
    online_model = copy.deepcopy(base_model)

    # Regime 2 (Concept shift!): now x1 + x2 drive viral/fraud pattern, and labels arrive delayed!
    X_shift = rng.normal(0, 1, size=(2000, 3))
    y_shift = rng.binomial(1, 1.0 / (1.0 + np.exp(-(-1.4 + 2.8 * X_shift[:, 1] + 1.2 * X_shift[:, 2]))))

    # Stream first 1,400 shifted prediction logs to Redpanda; evaluate on final 600
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    for i in range(1400):
        # Simulate 65% of true positives arriving late (if you assume un-arrived == 0, naive underpredicts!)
        observed_immediate = int(y_shift[i] == 1 and rng.random() < 0.35)
        producer.send(
            topic,
            {
                "pred_id": f"p-{i}",
                "x": X_shift[i].tolist(),
                "immediate_label": observed_immediate,
                "delayed_true_label": int(y_shift[i]),
            },
        )
    producer.flush()
    producer.close()

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1500,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    logs = [m.value for m in consumer]
    consumer.close()

    # Naive model updates on immediate (biased!) labels; Online model waits for delayed attribution join
    X_stream = np.array([r["x"] for r in logs])
    y_imm = np.array([r["immediate_label"] for r in logs])
    y_del = np.array([r["delayed_true_label"] for r in logs])

    for start in range(0, len(logs), 100):
        naive_model.partial_fit(X_stream[start : start + 100], y_imm[start : start + 100])
        online_model.partial_fit(X_stream[start : start + 100], y_del[start : start + 100])

    X_eval, y_eval = X_shift[1400:], y_shift[1400:]
    p_static = static_model.predict_proba(X_eval)[:, 1]
    p_naive = naive_model.predict_proba(X_eval)[:, 1]
    p_online = online_model.predict_proba(X_eval)[:, 1]

    return OnlineAdaptReport(
        static_post_shift_auc=round(float(roc_auc_score(y_eval, p_static)), 4),
        naive_immediate_mean_p=round(float(np.mean(p_naive)), 4),
        true_post_shift_pos_rate=round(float(np.mean(y_eval)), 4),
        online_delayed_join_auc=round(float(roc_auc_score(y_eval, p_online)), 4),
        online_delayed_mean_p=round(float(np.mean(p_online)), 4),
    )
