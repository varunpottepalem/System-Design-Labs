"""Dynamic Key Salting on Redpanda 4-Partition Stream Join."""

from __future__ import annotations

import hashlib
import json
import tempfile
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from src.state_store import DiskStateStore
from src.stream_join import StreamJoinProcessor


def ensure_topic(bootstrap: str, topic: str, partitions: int = 4) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="lab13-admin")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def _partition_for_key(key: str, num_partitions: int = 4) -> int:
    # Deterministic partitioner so partition skew is 100% reproducible
    return int.from_bytes(hashlib.sha256(key.encode()).digest()[:4], "big") % num_partitions


@dataclass
class SkewExperimentReport:
    mode: str
    partition_counts: dict[int, int]
    max_partition_pct: float
    matched_attributions: int


def run_redpanda_skew_join(bootstrap: str, salted: bool, salt_factor: int = 4) -> SkewExperimentReport:
    topic = f"attr-{'salted' if salted else 'naive'}-{int(time.time())}"
    ensure_topic(bootstrap, topic, partitions=4)

    hot_campaign = "flash_sale"
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        partitioner=lambda key_bytes, all_parts, avail: all_parts[_partition_for_key(key_bytes.decode(), len(all_parts))],
    )

    # 400 impressions + 40 matching clicks: 80% on hot_campaign, 20% across 8 normal campaigns
    total_pairs = 200
    expected_imp_ids: set[str] = set()
    for i in range(total_pairs):
        is_hot = i < int(total_pairs * 0.80)
        camp = hot_campaign if is_hot else f"normal_{i % 8}"
        user = f"u-{i}"
        imp_id = f"imp-{i}"
        click_id = f"clk-{i}"
        expected_imp_ids.add(imp_id)

        if salted and is_hot:
            salt_bucket = i % salt_factor
            left_key = f"{camp}:{user}#salt_{salt_bucket}"
            producer.send(
                topic,
                key=f"{camp}#salt_{salt_bucket}",
                value={
                    "stream": "impression",
                    "imp_id": imp_id,
                    "campaign_id": camp,
                    "join_key": left_key,
                    "event_ts": 100.0 + (i * 0.01),
                },
            )
            # Replicate right-stream click across all S salts so partition-local join matches!
            for s in range(salt_factor):
                producer.send(
                    topic,
                    key=f"{camp}#salt_{s}",
                    value={
                        "stream": "click",
                        "click_id": click_id,
                        "campaign_id": camp,
                        "join_key": f"{camp}:{user}#salt_{s}",
                        "event_ts": 100.5 + (i * 0.01),
                    },
                )
        else:
            p_key = camp
            j_key = f"{camp}:{user}"
            producer.send(
                topic,
                key=p_key,
                value={
                    "stream": "impression",
                    "imp_id": imp_id,
                    "campaign_id": camp,
                    "join_key": j_key,
                    "event_ts": 100.0 + (i * 0.01),
                },
            )
            producer.send(
                topic,
                key=p_key,
                value={
                    "stream": "click",
                    "click_id": click_id,
                    "campaign_id": camp,
                    "join_key": j_key,
                    "event_ts": 100.5 + (i * 0.01),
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

    part_counts: Counter[int] = Counter({0: 0, 1: 0, 2: 0, 3: 0})
    with tempfile.TemporaryDirectory() as tmp:
        processors: dict[int, StreamJoinProcessor] = {}
        stores: list[DiskStateStore] = []
        for p in range(4):
            st = DiskStateStore(Path(tmp) / f"part_{p}.db")
            stores.append(st)
            processors[p] = StreamJoinProcessor(st, window_s=10.0, allowed_lateness_s=5.0)

        for msg in consumer:
            part_counts[msg.partition] += 1
            processors[msg.partition].process(msg.value)
        consumer.close()

        unique_matched_imps = {m.imp_id for proc in processors.values() for m in proc.matches}
        for st in stores:
            st.close()

    total_msgs = sum(part_counts.values())
    max_pct = round((max(part_counts.values()) / max(1, total_msgs)) * 100.0, 1)
    return SkewExperimentReport(
        mode="dynamic_salted(S=4)" if salted else "naive_hash(campaign_id)",
        partition_counts=dict(sorted(part_counts.items())),
        max_partition_pct=max_pct,
        matched_attributions=len(unique_matched_imps),
    )
