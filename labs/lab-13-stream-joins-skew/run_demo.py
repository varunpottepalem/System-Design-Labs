"""Lab 13 Verification & Chaos Suite: Watermarks, Disk-State TTL & Dynamic Key Salting."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from src.salting import run_redpanda_skew_join
from src.state_store import DiskStateStore
from src.stream_join import StreamJoinProcessor

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def demo_1_watermarks_and_ttl() -> None:
    print("\n[1] EVENT-TIME WATERMARKS, OUT-OF-ORDER ARRIVAL & DISK STATE TTL EVICTION")
    with tempfile.TemporaryDirectory() as tmp:
        store = DiskStateStore(Path(tmp) / "join_state.db")
        proc = StreamJoinProcessor(store, window_s=10.0, allowed_lateness_s=3.0)

        # Out-of-order: Click at t=12s arrives BEFORE Impression at t=10s -> still joins!
        proc.process({"stream": "click", "click_id": "c1", "campaign_id": "c", "join_key": "u1", "event_ts": 12.0})
        proc.process({"stream": "impression", "imp_id": "i1", "campaign_id": "c", "join_key": "u1", "event_ts": 10.0})

        # Advance time to t=30s -> watermark moves to 27.0s -> expires old window state!
        proc.process({"stream": "impression", "imp_id": "i2", "campaign_id": "c", "join_key": "u2", "event_ts": 30.0})

        # Late click from t=15s arrives AFTER watermark=27.0s -> routed to late_side_output!
        proc.process({"stream": "click", "click_id": "c_late", "campaign_id": "c", "join_key": "u2", "event_ts": 15.0})

        print(f"  Out-of-order match (c1@12s + i1@10s) -> matches={len(proc.matches)} ({proc.matches[0].imp_id}->{proc.matches[0].click_id})")
        print(f"  Watermark={proc.watermark}s | Expired rows evicted={proc.evicted_count} | Remaining buffered={store.count_buffered()}")
        print(f"  Late event (t=15s < watermark=27s) -> side_output={[e['click_id'] for e in proc.late_side_output]}")
        store.close()


def demo_2_skew_and_salting() -> None:
    print("\n[2] BREAK IT: 80% CELEBRITY CAMPAIGN SKEW ON 4 REDPANDA PARTITIONS -> DYNAMIC SALTING")
    naive = run_redpanda_skew_join(BOOTSTRAP, salted=False)
    salted = run_redpanda_skew_join(BOOTSTRAP, salted=True, salt_factor=4)
    print(
        f"  {naive.mode:24s} -> partitions={naive.partition_counts} "
        f"| max_part={naive.max_partition_pct}% (HOTSPOT!) | matched={naive.matched_attributions}/200"
    )
    print(
        f"  {salted.mode:24s} -> partitions={salted.partition_counts} "
        f"| max_part={salted.max_partition_pct}% (BALANCED!) | matched={salted.matched_attributions}/200"
    )


def main() -> None:
    print("=" * 72)
    print("LAB 13: PATTERN — STATEFUL STREAM-STREAM JOINS & SKEW MITIGATION")
    print("=" * 72)
    demo_1_watermarks_and_ttl()
    demo_2_skew_and_salting()


if __name__ == "__main__":
    main()
