"""Disaggregated Prefill & Decode (PD) vs Co-located HoL latency simulator."""

from __future__ import annotations

import heapq
import random
from collections import deque
from dataclasses import dataclass, field

import numpy as np


@dataclass
class _Req:
    req_id: int
    arrival_ms: float
    prompt_tokens: int
    max_new_tokens: int
    first_token_ms: float = 0.0
    last_token_ms: float = 0.0
    tokens_generated: int = 0
    tpots: list[float] = field(default_factory=list)


def _prefill_ms(prompt_tokens: int) -> float:
    return 6.0 + prompt_tokens * 0.042


def _decode_ms(batch_size: int, total_kv: int) -> float:
    return 12.5 + 0.18 * batch_size + 0.00045 * total_kv


def _rdma_ms(prompt_tokens: int) -> float:
    return 3.0 + (prompt_tokens * 320 * 1024 / (50.0 * 1e9)) * 1000.0


def _workload(n: int = 120, seed: int = 42) -> list[_Req]:
    rng = random.Random(seed)
    return [
        _Req(
            req_id=i,
            arrival_ms=float(i * 50),
            prompt_tokens=8_192 if (i % 7 == 3) else rng.randint(192, 320),
            max_new_tokens=32 if (i % 7 == 3) else rng.randint(40, 56),
        )
        for i in range(n)
    ]


def compare_colocated_vs_disaggregated(seed: int = 42) -> tuple[dict, dict]:
    base = _workload(120, seed=seed)

    # 1. Co-located 4 GPUs
    reqs_c = [_Req(r.req_id, r.arrival_ms, r.prompt_tokens, r.max_new_tokens) for r in base]
    p_q: list[deque[_Req]] = [deque() for _ in range(4)]
    d_act: list[list[_Req]] = [[] for _ in range(4)]
    busy = [False] * 4
    seq = 0
    pq: list[tuple[float, int, str, int, object]] = []
    for r in reqs_c:
        seq += 1
        heapq.heappush(pq, (r.arrival_ms, seq, "ARR", -1, r))

    def sched_c(w: int, now: float) -> None:
        nonlocal seq
        if busy[w]:
            return
        if p_q[w]:
            rq = p_q[w].popleft()
            busy[w] = True
            seq += 1
            heapq.heappush(pq, (now + _prefill_ms(rq.prompt_tokens), seq, "PDONE", w, rq))
        elif d_act[w]:
            kv = sum(x.prompt_tokens + x.tokens_generated for x in d_act[w])
            busy[w] = True
            seq += 1
            heapq.heappush(pq, (now + _decode_ms(len(d_act[w]), kv), seq, "DDONE", w, None))

    while pq:
        now, _, kind, wid, pl = heapq.heappop(pq)
        if kind == "ARR":
            w = min(range(4), key=lambda k: len(p_q[k]) + len(d_act[k]))
            p_q[w].append(pl)  # type: ignore[arg-type]
            sched_c(w, now)
        elif kind == "PDONE":
            busy[wid] = False
            rq: _Req = pl  # type: ignore[assignment]
            rq.first_token_ms = now
            rq.last_token_ms = now
            rq.tokens_generated = 1
            if rq.tokens_generated < rq.max_new_tokens:
                d_act[wid].append(rq)
            sched_c(wid, now)
        else:
            busy[wid] = False
            nxt = []
            for rq in d_act[wid]:
                rq.tpots.append(now - rq.last_token_ms)
                rq.last_token_ms = now
                rq.tokens_generated += 1
                if rq.tokens_generated < rq.max_new_tokens:
                    nxt.append(rq)
            d_act[wid] = nxt
            sched_c(wid, now)

    tpots_c = [x for r in reqs_c for x in r.tpots]
    coloc_summary = {
        "tpot_p95_ms": round(float(np.percentile(tpots_c, 95)), 1),
        "tpot_p99_ms": round(float(np.percentile(tpots_c, 99)), 1),
        "slo_violation_pct": round(sum(t > 35.0 for t in tpots_c) / max(1, len(tpots_c)) * 100.0, 2),
    }

    # 2. Disaggregated 2P + 2D
    reqs_d = [_Req(r.req_id, r.arrival_ms, r.prompt_tokens, r.max_new_tokens) for r in base]
    pq_p: list[deque[_Req]] = [deque() for _ in range(2)]
    p_busy = [False, False]
    d_list: list[list[_Req]] = [[], []]
    d_busy = [False, False]
    seq = 0
    pq = []
    for r in reqs_d:
        seq += 1
        heapq.heappush(pq, (r.arrival_ms, seq, "ARR", -1, r))

    def sched_p(pid: int, now: float) -> None:
        nonlocal seq
        if p_busy[pid] or not pq_p[pid]:
            return
        rq = pq_p[pid].popleft()
        p_busy[pid] = True
        seq += 1
        heapq.heappush(pq, (now + _prefill_ms(rq.prompt_tokens) + _rdma_ms(rq.prompt_tokens), seq, "PDONE", pid, rq))

    def sched_d(did: int, now: float) -> None:
        nonlocal seq
        if d_busy[did] or not d_list[did]:
            return
        kv = sum(x.prompt_tokens + x.tokens_generated for x in d_list[did])
        d_busy[did] = True
        seq += 1
        heapq.heappush(pq, (now + _decode_ms(len(d_list[did]), kv), seq, "DDONE", did, None))

    while pq:
        now, _, kind, wid, pl = heapq.heappop(pq)
        if kind == "ARR":
            pid = min(range(2), key=lambda k: len(pq_p[k]) + (1 if p_busy[k] else 0))
            pq_p[pid].append(pl)  # type: ignore[arg-type]
            sched_p(pid, now)
        elif kind == "PDONE":
            p_busy[wid] = False
            rq: _Req = pl  # type: ignore[assignment]
            rq.first_token_ms = now
            rq.last_token_ms = now
            rq.tokens_generated = 1
            if rq.tokens_generated < rq.max_new_tokens:
                did = min(range(2), key=lambda k: len(d_list[k]))
                d_list[did].append(rq)
                sched_d(did, now)
            sched_p(wid, now)
        else:
            d_busy[wid] = False
            nxt = []
            for rq in d_list[wid]:
                rq.tpots.append(now - rq.last_token_ms)
                rq.last_token_ms = now
                rq.tokens_generated += 1
                if rq.tokens_generated < rq.max_new_tokens:
                    nxt.append(rq)
            d_list[wid] = nxt
            sched_d(wid, now)

    tpots_d = [x for r in reqs_d for x in r.tpots]
    disagg_summary = {
        "tpot_p95_ms": round(float(np.percentile(tpots_d, 95)), 1),
        "tpot_p99_ms": round(float(np.percentile(tpots_d, 99)), 1),
        "slo_violation_pct": round(sum(t > 35.0 for t in tpots_d) / max(1, len(tpots_d)) * 100.0, 2),
    }
    return coloc_summary, disagg_summary
