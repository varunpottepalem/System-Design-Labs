"""Core capacity estimation formulas for Web/Backend, Vector/ML, and LLM workloads."""

from __future__ import annotations

from dataclasses import dataclass

SECONDS_PER_DAY = 86_400
DAYS_PER_YEAR = 365


def format_bytes(num_bytes: float) -> str:
    units = ["B", "KB", "MB", "GB", "TB", "PB"]
    val = float(num_bytes)
    for unit in units:
        if val < 1024.0 or unit == units[-1]:
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} PB"


def format_bps(bits_per_sec: float) -> str:
    units = ["bps", "Kbps", "Mbps", "Gbps", "Tbps"]
    val = float(bits_per_sec)
    for unit in units:
        if val < 1000.0 or unit == units[-1]:
            return f"{val:.2f} {unit}"
        val /= 1000.0
    return f"{val:.2f} Tbps"


@dataclass(frozen=True)
class WebWorkload:
    name: str
    dau: int
    reads_per_user_day: float
    writes_per_user_day: float
    read_kb: float
    write_kb: float
    record_bytes: int
    retention_years: int = 5
    replication_factor: int = 3
    peak_multiplier: float = 3.0


@dataclass(frozen=True)
class WebEstimate:
    name: str
    avg_read_qps: float
    peak_read_qps: float
    avg_write_qps: float
    peak_write_qps: float
    ingress_bps: float
    egress_bps: float
    raw_storage_bytes: float
    replicated_storage_bytes: float
    cache_ram_80_20_bytes: float
    bottlenecks: list[str]


def estimate_web(w: WebWorkload) -> WebEstimate:
    daily_reads = w.dau * w.reads_per_user_day
    daily_writes = w.dau * w.writes_per_user_day

    avg_read_qps = daily_reads / SECONDS_PER_DAY
    avg_write_qps = daily_writes / SECONDS_PER_DAY
    peak_read_qps = avg_read_qps * w.peak_multiplier
    peak_write_qps = avg_write_qps * w.peak_multiplier

    ingress_bps = peak_write_qps * w.write_kb * 1024 * 8
    egress_bps = peak_read_qps * w.read_kb * 1024 * 8

    total_records = daily_writes * DAYS_PER_YEAR * w.retention_years
    raw_storage = total_records * w.record_bytes
    replicated_storage = raw_storage * w.replication_factor

    # 80/20 rule: cache 20% of unique daily read payload volume
    daily_read_payload_bytes = daily_reads * w.read_kb * 1024
    cache_ram = daily_read_payload_bytes * 0.20

    bottlenecks: list[str] = []
    if peak_read_qps > 10_000:
        bottlenecks.append("Peak Read QPS > 10k -> Use Lab 1 (CDN + Read Replicas + L1/L2 Cache)")
    if peak_write_qps > 5_000:
        bottlenecks.append("Peak Write QPS > 5k -> Use Lab 2 (Sharding + WAL/LSM + Queue Smoothing)")
    if egress_bps > 10e9:
        bottlenecks.append("Peak Egress > 10 Gbps NIC -> Use Lab 1/4 (CDN + Presigned S3 Direct Download)")
    if replicated_storage > 4 * (1024**4):
        bottlenecks.append("Storage > 4 TB -> Horizontal Partitioning / Object Storage required")

    return WebEstimate(
        name=w.name,
        avg_read_qps=avg_read_qps,
        peak_read_qps=peak_read_qps,
        avg_write_qps=avg_write_qps,
        peak_write_qps=peak_write_qps,
        ingress_bps=ingress_bps,
        egress_bps=egress_bps,
        raw_storage_bytes=raw_storage,
        replicated_storage_bytes=replicated_storage,
        cache_ram_80_20_bytes=cache_ram,
        bottlenecks=bottlenecks,
    )


@dataclass(frozen=True)
class VectorWorkload:
    name: str
    num_vectors: int
    dim: int
    dtype_bytes: int = 4  # FP32 = 4, FP16 = 2, INT8 = 1
    hnsw_m: int = 16


@dataclass(frozen=True)
class VectorEstimate:
    name: str
    raw_vector_bytes: float
    hnsw_graph_bytes: float
    total_ram_bytes: float
    bottlenecks: list[str]


def estimate_vector_index(v: VectorWorkload) -> VectorEstimate:
    raw = v.num_vectors * v.dim * v.dtype_bytes
    # HNSW stores ~2*M neighbor links (4-byte uint32) per node at layer 0
    graph_overhead = v.num_vectors * (v.hnsw_m * 2 * 4)
    total = raw + graph_overhead
    bottlenecks: list[str] = []
    if total > 64 * (1024**3):
        bottlenecks.append("Index > 64 GB RAM -> Shard across vector nodes or apply PQ/SQ8 quantization (Lab 14/15)")
    return VectorEstimate(
        name=v.name,
        raw_vector_bytes=raw,
        hnsw_graph_bytes=graph_overhead,
        total_ram_bytes=total,
        bottlenecks=bottlenecks,
    )


@dataclass(frozen=True)
class LLMWorkload:
    name: str
    params_b: float
    layers: int
    kv_heads: int
    head_dim: int
    seq_len: int
    batch_size: int
    weight_bytes: int = 2  # FP16/BF16 = 2, INT8/FP8 = 1, INT4 = 0.5
    kv_bytes: int = 2
    gpu_vram_gb: int = 80


@dataclass(frozen=True)
class LLMEstimate:
    name: str
    weights_vram_bytes: float
    kv_per_seq_bytes: float
    kv_batch_bytes: float
    total_vram_bytes: float
    min_gpus_needed: int
    max_batch_on_single_gpu: int
    bottlenecks: list[str]


def estimate_llm_serving(m: LLMWorkload) -> LLMEstimate:
    weights_bytes = m.params_b * 1e9 * m.weight_bytes
    # 2 (K and V) * layers * kv_heads * head_dim * seq_len * dtype_bytes
    kv_per_seq = 2 * m.layers * m.kv_heads * m.head_dim * m.seq_len * m.kv_bytes
    kv_batch = kv_per_seq * m.batch_size
    total_vram = weights_bytes + kv_batch

    gpu_bytes = m.gpu_vram_gb * (1024**3)
    # Leave ~10% headroom for activations & CUDA graphs
    usable_gpu_bytes = gpu_bytes * 0.90
    min_gpus = max(1, int(-(-total_vram // usable_gpu_bytes)))

    remaining_for_kv = usable_gpu_bytes - weights_bytes
    max_batch = max(0, int(remaining_for_kv // kv_per_seq)) if kv_per_seq > 0 else 0

    bottlenecks: list[str] = []
    if weights_bytes > usable_gpu_bytes:
        bottlenecks.append(f"Weights alone exceed 1x {m.gpu_vram_gb}GB GPU -> Tensor Parallelism (TP) or FP8/AWQ quantization needed")
    if total_vram > gpu_bytes:
        bottlenecks.append("Total VRAM OOMs single GPU -> Use Lab 17 (PagedAttention + Prefix Caching + Disaggregated PD)")
    if m.seq_len >= 16_384:
        bottlenecks.append("Long context >= 16k -> Prefill will cause HoL blocking on Decode; use PD Disaggregation (Lab 17)")

    return LLMEstimate(
        name=m.name,
        weights_vram_bytes=weights_bytes,
        kv_per_seq_bytes=kv_per_seq,
        kv_batch_bytes=kv_batch,
        total_vram_bytes=total_vram,
        min_gpus_needed=min_gpus,
        max_batch_on_single_gpu=max_batch,
        bottlenecks=bottlenecks,
    )
