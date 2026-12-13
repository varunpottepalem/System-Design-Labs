"""Discrete-event GPU cluster simulator: Co-located vs Disaggregated Prefill & Decode (PD)."""

from __future__ import annotations

import heapq
import random
from collections import deque
from dataclasses import dataclass, field

import numpy as np


@dataclass
class InferenceRequest:
    req_id: int
    arrival_ms: float
    prompt_tokens: int
    max_new_tokens: int
    is_long_prompt: bool = False
    prefix_cached_tokens: int = 0

    prefill_start_ms: float = 0.0
    first_token_ms: float = 0.0
    last_token_ms: float = 0.0
    completion_ms: float = 0.0
    tokens_generated: int = 0
    tpot_samples_ms: list[float] = field(default_factory=list)


@dataclass
class ClusterMetrics:
    topology: str
    requests_completed: int
    ttft_p50_ms: float
    ttft_p95_ms: float
    tpot_p50_ms: float
    tpot_p95_ms: float
    tpot_p99_ms: float
    tpot_slo_violation_pct: float
    throughput_tok_s: float
    makespan_ms: float


def prefill_duration_ms(uncached_prompt_tokens: int) -> float:
    """Compute-bound prefill timing (~24k tok/s/GPU + kernel launch overhead)."""
    return 6.0 + uncached_prompt_tokens * 0.042


def decode_step_duration_ms(batch_size: int, total_kv_tokens: int) -> float:
    """HBM-bandwidth-bound decode step (reads model weights + batched KV cache)."""
    return 12.5 + 0.18 * batch_size + 0.00045 * total_kv_tokens


def rdma_kv_transfer_ms(prompt_tokens: int) -> float:
    """400 Gbps InfiniBand RDMA KV-cache transfer (~320 KB/tok @ 50 GB/s + header)."""
    kv_bytes = prompt_tokens * 320 * 1024
    transfer_ms = (kv_bytes / (50.0 * 1e9)) * 1000.0
    return 3.0 + transfer_ms


def build_mixed_workload(num_requests: int = 180, seed: int = 42) -> list[InferenceRequest]:
    """85% short interactive chat (256 in, 48 out) + 15% heavy 8,192-tok RAG prompts."""
    rng = random.Random(seed)
    reqs: list[InferenceRequest] = []
    for i in range(num_requests):
        arrival_ms = float(i * 50)  # 20 req/s over 9 seconds
        is_long = (i % 7 == 3)  # ~14% long 8K context bursts
        prompt_toks = 8_192 if is_long else rng.randint(192, 320)
        out_toks = 32 if is_long else rng.randint(40, 56)
        cached = 1_024 if (is_long and i > 10) else 0
        reqs.append(
            InferenceRequest(
                req_id=i,
                arrival_ms=arrival_ms,
                prompt_tokens=prompt_toks,
                max_new_tokens=out_toks,
                is_long_prompt=is_long,
                prefix_cached_tokens=cached,
            )
        )
    return reqs


def _clone_requests(reqs: list[InferenceRequest]) -> list[InferenceRequest]:
    return [
        InferenceRequest(
            req_id=r.req_id,
            arrival_ms=r.arrival_ms,
            prompt_tokens=r.prompt_tokens,
            max_new_tokens=r.max_new_tokens,
            is_long_prompt=r.is_long_prompt,
            prefix_cached_tokens=r.prefix_cached_tokens,
        )
        for r in reqs
    ]


def _summarize(topology: str, reqs: list[InferenceRequest]) -> ClusterMetrics:
    ttfts = [r.first_token_ms - r.arrival_ms for r in reqs]
    tpots = [sample for r in reqs for sample in r.tpot_samples_ms]
    total_out_tokens = sum(r.max_new_tokens for r in reqs)
    makespan = max(r.completion_ms for r in reqs) - min(r.arrival_ms for r in reqs)
    violations = sum(1 for t in tpots if t > 35.0)
    return ClusterMetrics(
        topology=topology,
        requests_completed=len(reqs),
        ttft_p50_ms=round(float(np.percentile(ttfts, 50)), 1),
        ttft_p95_ms=round(float(np.percentile(ttfts, 95)), 1),
        tpot_p50_ms=round(float(np.percentile(tpots, 50)), 1),
        tpot_p95_ms=round(float(np.percentile(tpots, 95)), 1),
        tpot_p99_ms=round(float(np.percentile(tpots, 99)), 1),
        tpot_slo_violation_pct=round((violations / max(1, len(tpots))) * 100.0, 2),
        throughput_tok_s=round(total_out_tokens / (makespan / 1000.0), 1),
        makespan_ms=round(makespan, 1),
    )


def simulate_colocated(base_reqs: list[InferenceRequest], num_gpus: int = 4) -> ClusterMetrics:
    """Co-located continuous batching: each GPU handles both prefill and decode steps."""
    reqs = _clone_requests(base_reqs)
    pending_prefill: list[deque[InferenceRequest]] = [deque() for _ in range(num_gpus)]
    active_decode: list[list[InferenceRequest]] = [[] for _ in range(num_gpus)]
    busy = [False] * num_gpus

    # Event heap: (time_ms, seq_order, kind, worker_id, payload)
    # kind: "ARRIVE" | "PREFILL_DONE" | "DECODE_DONE"
    ev_seq = 0
    pq: list[tuple[float, int, str, int, object]] = []
    for r in reqs:
        ev_seq += 1
        heapq.heappush(pq, (r.arrival_ms, ev_seq, "ARRIVE", -1, r))

    def schedule_worker(wid: int, now_ms: float) -> None:
        nonlocal ev_seq
        if busy[wid]:
            return
        if pending_prefill[wid]:
            req = pending_prefill[wid].popleft()
            req.prefill_start_ms = now_ms
            dur = prefill_duration_ms(req.prompt_tokens)
            busy[wid] = True
            ev_seq += 1
            heapq.heappush(pq, (now_ms + dur, ev_seq, "PREFILL_DONE", wid, req))
        elif active_decode[wid]:
            batch = active_decode[wid]
            total_kv = sum(r.prompt_tokens + r.tokens_generated for r in batch)
            dur = decode_step_duration_ms(len(batch), total_kv)
            busy[wid] = True
            ev_seq += 1
            heapq.heappush(pq, (now_ms + dur, ev_seq, "DECODE_DONE", wid, None))

    while pq:
        now_ms, _, kind, wid, payload = heapq.heappop(pq)
        if kind == "ARRIVE":
            req = payload
            assert isinstance(req, InferenceRequest)
            # Route to least-loaded worker queue
            best_w = min(range(num_gpus), key=lambda w: len(pending_prefill[w]) + len(active_decode[w]))
            pending_prefill[best_w].append(req)
            schedule_worker(best_w, now_ms)
        elif kind == "PREFILL_DONE":
            busy[wid] = False
            req = payload
            assert isinstance(req, InferenceRequest)
            req.first_token_ms = now_ms
            req.last_token_ms = now_ms
            req.tokens_generated = 1
            if req.tokens_generated >= req.max_new_tokens:
                req.completion_ms = now_ms
            else:
                active_decode[wid].append(req)
            schedule_worker(wid, now_ms)
        elif kind == "DECODE_DONE":
            busy[wid] = False
            still_active: list[InferenceRequest] = []
            for req in active_decode[wid]:
                req.tpot_samples_ms.append(now_ms - req.last_token_ms)
                req.last_token_ms = now_ms
                req.tokens_generated += 1
                if req.tokens_generated >= req.max_new_tokens:
                    req.completion_ms = now_ms
                else:
                    still_active.append(req)
            active_decode[wid] = still_active
            schedule_worker(wid, now_ms)

    return _summarize(f"Co-located ({num_gpus} unified GPUs)", reqs)


def simulate_disaggregated(
    base_reqs: list[InferenceRequest],
    num_prefill_gpus: int = 2,
    num_decode_gpus: int = 2,
    use_prefix_cache: bool = False,
) -> ClusterMetrics:
    """Disaggregated PD cluster: Prefill pool isolates Decode pool from HoL blocking."""
    reqs = _clone_requests(base_reqs)
    p_queues: list[deque[InferenceRequest]] = [deque() for _ in range(num_prefill_gpus)]
    p_busy = [False] * num_prefill_gpus
    d_active: list[list[InferenceRequest]] = [[] for _ in range(num_decode_gpus)]
    d_busy = [False] * num_decode_gpus

    ev_seq = 0
    pq: list[tuple[float, int, str, int, object]] = []
    for r in reqs:
        ev_seq += 1
        heapq.heappush(pq, (r.arrival_ms, ev_seq, "ARRIVE", -1, r))

    def schedule_prefill(pid: int, now_ms: float) -> None:
        nonlocal ev_seq
        if p_busy[pid] or not p_queues[pid]:
            return
        req = p_queues[pid].popleft()
        req.prefill_start_ms = now_ms
        uncached = req.prompt_tokens - (req.prefix_cached_tokens if use_prefix_cache else 0)
        dur = prefill_duration_ms(uncached) + rdma_kv_transfer_ms(req.prompt_tokens)
        p_busy[pid] = True
        ev_seq += 1
        heapq.heappush(pq, (now_ms + dur, ev_seq, "P_DONE", pid, req))

    def schedule_decode(did: int, now_ms: float) -> None:
        nonlocal ev_seq
        if d_busy[did] or not d_active[did]:
            return
        batch = d_active[did]
        total_kv = sum(r.prompt_tokens + r.tokens_generated for r in batch)
        dur = decode_step_duration_ms(len(batch), total_kv)
        d_busy[did] = True
        ev_seq += 1
        heapq.heappush(pq, (now_ms + dur, ev_seq, "D_DONE", did, None))

    while pq:
        now_ms, _, kind, wid, payload = heapq.heappop(pq)
        if kind == "ARRIVE":
            req = payload
            assert isinstance(req, InferenceRequest)
            best_p = min(range(num_prefill_gpus), key=lambda p: len(p_queues[p]) + (1 if p_busy[p] else 0))
            p_queues[best_p].append(req)
            schedule_prefill(best_p, now_ms)
        elif kind == "P_DONE":
            p_busy[wid] = False
            req = payload
            assert isinstance(req, InferenceRequest)
            req.first_token_ms = now_ms
            req.last_token_ms = now_ms
            req.tokens_generated = 1
            if req.tokens_generated >= req.max_new_tokens:
                req.completion_ms = now_ms
            else:
                best_d = min(range(num_decode_gpus), key=lambda d: len(d_active[d]))
                d_active[best_d].append(req)
                schedule_decode(best_d, now_ms)
            schedule_prefill(wid, now_ms)
        elif kind == "D_DONE":
            d_busy[wid] = False
            still: list[InferenceRequest] = []
            for req in d_active[wid]:
                req.tpot_samples_ms.append(now_ms - req.last_token_ms)
                req.last_token_ms = now_ms
                req.tokens_generated += 1
                if req.tokens_generated >= req.max_new_tokens:
                    req.completion_ms = now_ms
                else:
                    still.append(req)
            d_active[wid] = still
            schedule_decode(wid, now_ms)

    label = f"Disaggregated ({num_prefill_gpus}P+{num_decode_gpus}D"
    label += "+PrefixCache)" if use_prefix_cache else ")"
    return _summarize(label, reqs)
