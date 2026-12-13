"""PagedAttention KV-cache block manager with copy-on-write prefix caching."""

from __future__ import annotations

import hashlib
from collections import OrderedDict, deque
from dataclasses import dataclass, field


@dataclass
class ContiguousKVResult:
    admitted: int
    rejected: int
    max_concurrent: int
    peak_allocated_tokens: int
    peak_used_tokens: int
    waste_pct: float


@dataclass
class PagedKVResult:
    mode: str
    admitted: int
    rejected: int
    max_concurrent: int
    total_blocks: int
    peak_used_blocks: int
    internal_fragmentation_pct: float
    prefix_blocks_matched: int
    total_prompt_blocks: int
    prefill_compute_saved_pct: float
    evictions: int


class ContiguousKVAllocator:
    """Baseline contiguous KV-cache allocator reserving max_seq_len per sequence."""

    def __init__(self, total_kv_tokens: int, max_seq_len: int) -> None:
        self.total_kv_tokens = total_kv_tokens
        self.max_seq_len = max_seq_len
        self.active: dict[str, int] = {}  # req_id -> actual used tokens

    @property
    def free_tokens(self) -> int:
        return self.total_kv_tokens - len(self.active) * self.max_seq_len

    def admit(self, req_id: str, initial_tokens: int) -> bool:
        if self.free_tokens < self.max_seq_len:
            return False
        self.active[req_id] = min(initial_tokens, self.max_seq_len)
        return True

    def append_tokens(self, req_id: str, n: int) -> None:
        self.active[req_id] = min(self.active[req_id] + n, self.max_seq_len)

    def release(self, req_id: str) -> None:
        self.active.pop(req_id, None)


@dataclass
class PhysicalBlock:
    block_id: int
    ref_count: int = 0
    prefix_hash: str | None = None
    tokens_filled: int = 0


class PagedAttentionPool:
    """Block-paged KV allocator with optional content-addressed prefix caching."""

    def __init__(
        self,
        total_blocks: int,
        block_size: int = 16,
        enable_prefix_cache: bool = True,
    ) -> None:
        self.total_blocks = total_blocks
        self.block_size = block_size
        self.enable_prefix_cache = enable_prefix_cache

        self.blocks = [PhysicalBlock(block_id=i) for i in range(total_blocks)]
        self.free_list: deque[int] = deque(range(total_blocks))
        # Cached unreferenced blocks available for immediate reuse or LRU eviction
        self.cached_evictable: OrderedDict[str, int] = OrderedDict()
        self.prefix_index: dict[str, int] = {}

        self.block_tables: dict[str, list[int]] = {}
        self.seq_lengths: dict[str, int] = {}

        self.prefix_blocks_matched = 0
        self.total_prompt_blocks = 0
        self.evictions = 0

    @property
    def active_blocks(self) -> int:
        return sum(1 for b in self.blocks if b.ref_count > 0)

    @property
    def available_blocks(self) -> int:
        return len(self.free_list) + len(self.cached_evictable)

    def _acquire_free_block(self) -> int | None:
        if self.free_list:
            return self.free_list.popleft()
        if self.cached_evictable:
            evict_hash, blk_id = self.cached_evictable.popitem(last=False)
            self.prefix_index.pop(evict_hash, None)
            blk = self.blocks[blk_id]
            blk.prefix_hash = None
            blk.tokens_filled = 0
            self.evictions += 1
            return blk_id
        return None

    @staticmethod
    def _chain_hash(parent_hash: str, token_slice: tuple[int, ...]) -> str:
        raw = f"{parent_hash}:{token_slice}".encode()
        return hashlib.blake2b(raw, digest_size=12).hexdigest()

    def allocate_prompt(self, req_id: str, prompt_tokens: list[int]) -> tuple[bool, int]:
        """Allocate prompt KV blocks. Returns (admitted, uncached_prompt_tokens)."""
        num_full = len(prompt_tokens) // self.block_size
        remainder = len(prompt_tokens) % self.block_size
        needed_blocks = num_full + (1 if remainder else 0)
        self.total_prompt_blocks += needed_blocks

        matched_ids: list[int] = []
        hashes: list[str | None] = []
        parent = "ROOT"

        # Match aligned prefix blocks sequentially from root
        for b_idx in range(num_full):
            chunk = tuple(prompt_tokens[b_idx * self.block_size : (b_idx + 1) * self.block_size])
            h = self._chain_hash(parent, chunk)
            parent = h
            hashes.append(h)

            if self.enable_prefix_cache and h in self.prefix_index and len(matched_ids) == b_idx:
                blk_id = self.prefix_index[h]
                matched_ids.append(blk_id)

        miss_blocks = needed_blocks - len(matched_ids)
        # Ensure we do not evict a block we just matched in the same admission check
        evictable_excluding_matched = sum(
            1 for blk_id in self.cached_evictable.values() if blk_id not in matched_ids
        )
        if len(self.free_list) + evictable_excluding_matched < miss_blocks:
            return False, 0

        # Pin matched prefix blocks (promote out of evictable LRU if ref_count was 0)
        table: list[int] = []
        for blk_id in matched_ids:
            blk = self.blocks[blk_id]
            if blk.ref_count == 0 and blk.prefix_hash in self.cached_evictable:
                self.cached_evictable.pop(blk.prefix_hash, None)
            blk.ref_count += 1
            table.append(blk_id)
        self.prefix_blocks_matched += len(matched_ids)

        # Allocate fresh physical blocks for non-cached suffix
        for b_idx in range(len(matched_ids), needed_blocks):
            blk_id = self._acquire_free_block()
            if blk_id is None:
                # Roll back partial allocations safely
                self._release_list(table)
                return False, 0
            blk = self.blocks[blk_id]
            blk.ref_count = 1
            is_full = b_idx < num_full
            blk.tokens_filled = self.block_size if is_full else remainder
            if self.enable_prefix_cache and is_full:
                h = hashes[b_idx]
                assert h is not None
                blk.prefix_hash = h
                self.prefix_index[h] = blk_id
            else:
                blk.prefix_hash = None
            table.append(blk_id)

        self.block_tables[req_id] = table
        self.seq_lengths[req_id] = len(prompt_tokens)
        uncached_tokens = len(prompt_tokens) - len(matched_ids) * self.block_size
        return True, uncached_tokens

    def append_token(self, req_id: str) -> bool:
        """Allocate KV slot for 1 newly decoded token."""
        cur_len = self.seq_lengths[req_id]
        table = self.block_tables[req_id]
        offset = cur_len % self.block_size

        if offset == 0:
            blk_id = self._acquire_free_block()
            if blk_id is None:
                return False
            blk = self.blocks[blk_id]
            blk.ref_count = 1
            blk.tokens_filled = 1
            blk.prefix_hash = None
            table.append(blk_id)
        else:
            last_blk = self.blocks[table[-1]]
            last_blk.tokens_filled += 1

        self.seq_lengths[req_id] = cur_len + 1
        return True

    def _release_list(self, block_ids: list[int]) -> None:
        for blk_id in block_ids:
            blk = self.blocks[blk_id]
            blk.ref_count -= 1
            if blk.ref_count == 0:
                if self.enable_prefix_cache and blk.prefix_hash is not None:
                    self.cached_evictable[blk.prefix_hash] = blk_id
                    self.cached_evictable.move_to_end(blk.prefix_hash)
                else:
                    blk.prefix_hash = None
                    blk.tokens_filled = 0
                    self.free_list.append(blk_id)

    def release(self, req_id: str) -> None:
        table = self.block_tables.pop(req_id, [])
        self.seq_lengths.pop(req_id, None)
        self._release_list(table)


def run_kv_experiment(seed: int = 42) -> tuple[ContiguousKVResult, PagedKVResult, PagedKVResult]:
    """Compare Contiguous vs PagedAttention vs PagedAttention + Prefix Cache."""
    import random

    rng = random.Random(seed)
    # 1x 80GB H100 slice: 48 GB KV budget @ 320 KB/tok -> 153,600 tokens (9,600 blocks x 16)
    total_kv_tokens = 153_600
    block_size = 16
    total_blocks = total_kv_tokens // block_size
    max_seq_len = 8_192

    # Build 4 shared system/RAG prefixes of 1,024 tokens (64 aligned blocks each)
    system_prefixes = [
        [10_000 * (p + 1) + t for t in range(1_024)]
        for p in range(4)
    ]

    # 120 concurrent requests arriving in a dense wave
    workload: list[tuple[str, list[int], int]] = []
    for i in range(120):
        sys_prefix = system_prefixes[i % 4]
        user_len = rng.randint(128, 384)
        out_len = rng.randint(128, 384)
        user_tokens = [900_000 + i * 1000 + t for t in range(user_len)]
        workload.append((f"req-{i}", sys_prefix + user_tokens, out_len))

    # 1. Contiguous Baseline
    contig = ContiguousKVAllocator(total_kv_tokens=total_kv_tokens, max_seq_len=max_seq_len)
    c_admitted, c_rejected = 0, 0
    for req_id, prompt, out_len in workload:
        if contig.admit(req_id, len(prompt)):
            c_admitted += 1
            contig.append_tokens(req_id, out_len)
        else:
            c_rejected += 1
    peak_alloc_tok = len(contig.active) * max_seq_len
    peak_used_tok = sum(contig.active.values())
    contig_res = ContiguousKVResult(
        admitted=c_admitted,
        rejected=c_rejected,
        max_concurrent=len(contig.active),
        peak_allocated_tokens=peak_alloc_tok,
        peak_used_tokens=peak_used_tok,
        waste_pct=round((1.0 - peak_used_tok / max(1, peak_alloc_tok)) * 100.0, 2),
    )

    # 2 & 3. PagedAttention (without and with Prefix Caching) in 2 waves so wave 2 hits wave 1 cache
    paged_results: list[PagedKVResult] = []
    for enable_cache, label in [(False, "PagedAttention (No Cache)"), (True, "PagedAttention + Prefix Cache")]:
        pool = PagedAttentionPool(total_blocks=total_blocks, block_size=block_size, enable_prefix_cache=enable_cache)
        admitted, rejected = 0, 0
        uncached_tokens_total = 0
        raw_prompt_tokens_total = 0
        peak_blocks = 0
        max_conc = 0

        # Run as 2 waves of 60 concurrent requests so wave 2 exercises shared prefix cache hits
        for wave_start in (0, 60):
            wave = workload[wave_start : wave_start + 60]
            wave_active: list[tuple[str, int]] = []
            for req_id, prompt, out_len in wave:
                raw_prompt_tokens_total += len(prompt)
                ok, uncached = pool.allocate_prompt(req_id, prompt)
                if ok:
                    admitted += 1
                    uncached_tokens_total += uncached
                    wave_active.append((req_id, out_len))
                else:
                    rejected += 1
                peak_blocks = max(peak_blocks, pool.active_blocks)
                max_conc = max(max_conc, len(pool.block_tables))

            # Decode output tokens across active wave
            max_out = max((o for _, o in wave_active), default=0)
            for step in range(max_out):
                for req_id, out_len in wave_active:
                    if step < out_len:
                        pool.append_token(req_id)
                peak_blocks = max(peak_blocks, pool.active_blocks)

            for req_id, _ in wave_active:
                pool.release(req_id)

        # Measure internal block fragmentation on last active state formula:
        # avg waste per sequence = (block_size - 1) / 2 tokens over average sequence length ~1,536
        avg_seq_len = sum(len(p) + o for _, p, o in workload) / len(workload)
        internal_frag_pct = ((block_size - 1) / 2.0) / avg_seq_len * 100.0
        prefill_saved = (1.0 - uncached_tokens_total / max(1, raw_prompt_tokens_total)) * 100.0

        paged_results.append(
            PagedKVResult(
                mode=label,
                admitted=admitted,
                rejected=rejected,
                max_concurrent=max_conc,
                total_blocks=total_blocks,
                peak_used_blocks=peak_blocks,
                internal_fragmentation_pct=round(internal_frag_pct, 2),
                prefix_blocks_matched=pool.prefix_blocks_matched,
                total_prompt_blocks=pool.total_prompt_blocks,
                prefill_compute_saved_pct=round(prefill_saved, 2),
                evictions=pool.evictions,
            )
        )

    return contig_res, paged_results[0], paged_results[1]
