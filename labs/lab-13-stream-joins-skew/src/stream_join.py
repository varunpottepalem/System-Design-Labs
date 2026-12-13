"""Event-Time Watermarked Interval Stream-Stream Join Processor."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from src.state_store import DiskStateStore


@dataclass(frozen=True)
class AttributedMatch:
    imp_id: str
    click_id: str
    campaign_id: str
    imp_ts: float
    click_ts: float


class StreamJoinProcessor:
    """Joins Impressions (left) and Clicks (right) within [t_imp, t_imp + window_s] with Watermarks."""

    def __init__(self, store: DiskStateStore, window_s: float = 10.0, allowed_lateness_s: float = 3.0) -> None:
        self.store = store
        self.window_s = window_s
        self.allowed_lateness_s = allowed_lateness_s
        self.max_event_ts = 0.0
        self.watermark = 0.0
        self.matches: list[AttributedMatch] = []
        self.late_side_output: list[dict[str, Any]] = []
        self.evicted_count = 0

    def process(self, event: dict[str, Any]) -> None:
        ev_ts = float(event["event_ts"])
        if ev_ts < self.watermark:
            self.late_side_output.append(event)
            return

        if ev_ts > self.max_event_ts:
            self.max_event_ts = ev_ts
            self.watermark = max(0.0, self.max_event_ts - self.allowed_lateness_s)
            self.evicted_count += self.store.evict_expired(self.watermark - self.window_s)

        join_key = event["join_key"]
        if event["stream"] == "impression":
            self.store.put_left(join_key, event["imp_id"], ev_ts, event)
            for click in self.store.find_right_for_impression(join_key, ev_ts, self.window_s):
                self.matches.append(
                    AttributedMatch(
                        imp_id=event["imp_id"],
                        click_id=click["click_id"],
                        campaign_id=event["campaign_id"],
                        imp_ts=ev_ts,
                        click_ts=float(click["event_ts"]),
                    )
                )
        elif event["stream"] == "click":
            self.store.put_right(join_key, event["click_id"], ev_ts, event)
            for imp in self.store.find_left_for_click(join_key, ev_ts, self.window_s):
                self.matches.append(
                    AttributedMatch(
                        imp_id=imp["imp_id"],
                        click_id=event["click_id"],
                        campaign_id=event["campaign_id"],
                        imp_ts=float(imp["event_ts"]),
                        click_ts=ev_ts,
                    )
                )
