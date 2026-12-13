"""Non-blocking per-rank async sharded checkpointing + elastic recovery on MinIO S3."""

from __future__ import annotations

import hashlib
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import boto3
import numpy as np
from botocore.exceptions import ClientError


class Rank0GatherOOMError(MemoryError):
    """Raised when synchronous Rank-0 gather exceeds host/GPU memory budget."""


@dataclass
class CheckpointExperimentResult:
    mode: str
    steps_target: int
    checkpoints_committed: int
    total_gpu_pause_ms: float
    total_wall_ms: float
    wasted_steps_on_crash: int
    recovery_mttr_ms: float
    goodput_pct: float
    note: str = ""


def make_s3_client():
    endpoint = os.environ.get("S3_ENDPOINT", "http://minio:9000")
    access = os.environ.get("S3_ACCESS_KEY", "minioadmin")
    secret = os.environ.get("S3_SECRET_KEY", "minioadmin")
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name="us-east-1",
    )
    return client


def ensure_bucket_ready(s3, bucket: str, retries: int = 20) -> None:
    for attempt in range(retries):
        try:
            existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
            if bucket not in existing:
                s3.create_bucket(Bucket=bucket)
            return
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(0.5)


def init_sharded_cluster_state(
    world_size: int = 8,
    shard_floats: int = 262_144,  # ~1 MB float32 per array (3 MB per rank = 24 MB cluster)
    seed: int = 42,
) -> list[dict[str, np.ndarray]]:
    rng = np.random.default_rng(seed)
    shards: list[dict[str, np.ndarray]] = []
    for _ in range(world_size):
        shards.append(
            {
                "weight": rng.normal(0.0, 0.02, size=shard_floats).astype(np.float32),
                "adam_m": np.zeros(shard_floats, dtype=np.float32),
                "adam_v": np.zeros(shard_floats, dtype=np.float32),
            }
        )
    return shards


def _serialize_shard(state: dict[str, np.ndarray]) -> tuple[bytes, str]:
    buf = io.BytesIO()
    np.savez(buf, weight=state["weight"], adam_m=state["adam_m"], adam_v=state["adam_v"])
    raw = buf.getvalue()
    sha = hashlib.sha256(raw).hexdigest()
    return raw, sha


def _deserialize_shard(raw: bytes) -> dict[str, np.ndarray]:
    with np.load(io.BytesIO(raw)) as data:
        return {
            "weight": data["weight"].copy(),
            "adam_m": data["adam_m"].copy(),
            "adam_v": data["adam_v"].copy(),
        }


def run_sync_rank0_baseline(s3, bucket: str) -> tuple[str, CheckpointExperimentResult]:
    """Demonstrate (1) 70B Rank-0 gather OOM, and (2) Sync Rank-0 blocking stall on MinIO."""
    # Check 1: 70B scale Rank-0 gather OOM trap (64 ranks x 17.5 GB/rank = 1,120 GB -> host 256GB OOM!)
    try:
        ranks_70b, shard_gb_70b, rank0_host_ram_gb = 64, 17.5, 256.0
        gathered_gb = ranks_70b * shard_gb_70b
        if gathered_gb > rank0_host_ram_gb:
            raise Rank0GatherOOMError(
                f"Rank 0 OOM gathering {gathered_gb:.1f} GB across {ranks_70b} ranks (host DRAM={rank0_host_ram_gb:.0f} GB)"
            )
    except Rank0GatherOOMError as exc:
        oom_msg = str(exc)

    # Check 2: Runnable 8-rank synchronous Rank-0 gather baseline (save every 5 steps over 20 steps)
    shards = init_sharded_cluster_state(world_size=8, shard_floats=262_144)
    compute_step_ms = 45.0
    total_gpu_pause_ms = 0.0
    committed = 0
    wall_start = time.perf_counter()

    for step in range(1, 21):
        # Useful compute step
        for rank_state in shards:
            rank_state["weight"] += np.float32(0.001)
            rank_state["adam_m"] = 0.9 * rank_state["adam_m"] + np.float32(0.0001)
        time.sleep(compute_step_ms / 1000.0)

        if step % 5 == 0:
            # BLOCKING SYNC PAUSE: GPUs sit idle while Rank 0 gathers all shards and PUTs to MinIO
            pause_t0 = time.perf_counter()
            gathered_buf = io.BytesIO()
            for r_idx, st in enumerate(shards):
                raw, _ = _serialize_shard(st)
                gathered_buf.write(len(raw).to_bytes(4, "big"))
                gathered_buf.write(raw)
            payload = gathered_buf.getvalue()
            s3.put_object(Bucket=bucket, Key=f"sync-run/step-{step:05d}/rank0_full.ckpt", Body=payload)
            total_gpu_pause_ms += (time.perf_counter() - pause_t0) * 1000.0
            committed += 1

    total_wall_ms = (time.perf_counter() - wall_start) * 1000.0
    useful_compute_ms = 20 * compute_step_ms
    goodput = (useful_compute_ms / total_wall_ms) * 100.0

    return oom_msg, CheckpointExperimentResult(
        mode="Sync Rank-0 Gather (Blocking S3)",
        steps_target=20,
        checkpoints_committed=committed,
        total_gpu_pause_ms=round(total_gpu_pause_ms, 1),
        total_wall_ms=round(total_wall_ms, 1),
        wasted_steps_on_crash=0,
        recovery_mttr_ms=0.0,
        goodput_pct=round(goodput, 1),
        note="GPUs blocked on every S3 write; OOMs at 70B scale",
    )


def _upload_one_shard(s3, bucket: str, prefix: str, rank: int, raw: bytes, sha: str) -> dict:
    key = f"{prefix}/rank-{rank}.shard"
    s3.put_object(Bucket=bucket, Key=key, Body=raw)
    return {"rank": rank, "key": key, "bytes": len(raw), "sha256": sha}


def run_async_sharded_with_crash(s3, bucket: str) -> tuple[CheckpointExperimentResult, dict[str, float]]:
    """Non-blocking per-rank async S3 checkpoints + injected Rank-3 crash + elastic resharding."""
    world_size = 8
    shards = init_sharded_cluster_state(world_size=world_size, shard_floats=262_144)
    compute_step_ms = 45.0
    run_prefix = "async-run"

    total_gpu_pause_ms = 0.0
    committed_steps: list[int] = []
    bg_futures: list[tuple[int, str, list]] = []

    executor = ThreadPoolExecutor(max_workers=world_size)
    wall_start = time.perf_counter()

    def poll_completed_async() -> None:
        nonlocal bg_futures
        remaining = []
        for ckpt_step, step_prefix, futs in bg_futures:
            if all(f.done() for f in futs):
                shard_metas = [f.result() for f in futs]
                manifest = {"step": ckpt_step, "world_size": world_size, "shards": shard_metas}
                s3.put_object(
                    Bucket=bucket,
                    Key=f"{step_prefix}/_MANIFEST.json",
                    Body=json.dumps(manifest).encode(),
                )
                committed_steps.append(ckpt_step)
            else:
                remaining.append((ckpt_step, step_prefix, futs))
        bg_futures = remaining

    # Run steps 1..17; checkpoint at 5, 10, 15; INJECT RANK-3 CRASH at step 15 mid-upload + step 17!
    crashed_at_step = 17
    for step in range(1, crashed_at_step + 1):
        for rank_state in shards:
            rank_state["weight"] += np.float32(0.001)
            rank_state["adam_m"] = 0.9 * rank_state["adam_m"] + np.float32(0.0001)
        time.sleep(compute_step_ms / 1000.0)
        poll_completed_async()

        if step in (5, 10, 15):
            # TINY GPU PAUSE: serialize/snapshot into host DRAM, then release GPUs immediately!
            snap_t0 = time.perf_counter()
            host_snapshots = [_serialize_shard(st) for st in shards]
            total_gpu_pause_ms += (time.perf_counter() - snap_t0) * 1000.0

            step_prefix = f"{run_prefix}/step-{step:05d}"
            if step == 15:
                # Crash simulation: Rank 3 dies before uploading its shard -> NO _MANIFEST.json written!
                futs = [
                    executor.submit(_upload_one_shard, s3, bucket, step_prefix, r, raw, sha)
                    for r, (raw, sha) in enumerate(host_snapshots)
                    if r != 3
                ]
                for f in futs:
                    f.result()  # Partial shards exist in MinIO, manifest absent!
            else:
                futs = [
                    executor.submit(_upload_one_shard, s3, bucket, step_prefix, r, raw, sha)
                    for r, (raw, sha) in enumerate(host_snapshots)
                ]
                bg_futures.append((step, step_prefix, futs))

    # Drain any still-running clean background checkpoint (step 10) before crash occurs
    poll_completed_async()
    while bg_futures:
        time.sleep(0.005)
        poll_completed_async()

    # Capture ground-truth total weight sum at last committed checkpoint (step 10) to prove lossless recovery
    expected_step10_sum = float(sum(st["weight"].sum() for st in init_sharded_cluster_state(world_size=8, shard_floats=262_144)) + 10 * 8 * 262_144 * 0.001)

    # CRASH RECOVERY & ELASTIC RESHARDING (8 saved shards -> 7 surviving workers!)
    rec_t0 = time.perf_counter()
    objs = s3.list_objects_v2(Bucket=bucket, Prefix=f"{run_prefix}/").get("Contents", [])
    manifest_keys = sorted(o["Key"] for o in objs if o["Key"].endswith("_MANIFEST.json"))
    latest_manifest_key = manifest_keys[-1]  # step-00010/_MANIFEST.json (ignores incomplete step-00015!)
    manifest = json.loads(s3.get_object(Bucket=bucket, Key=latest_manifest_key)["Body"].read())

    loaded_weights: list[np.ndarray] = []
    for meta in sorted(manifest["shards"], key=lambda m: m["rank"]):
        body = s3.get_object(Bucket=bucket, Key=meta["key"])["Body"].read()
        assert hashlib.sha256(body).hexdigest() == meta["sha256"], "Shard checksum mismatch!"
        loaded_weights.append(_deserialize_shard(body)["weight"])

    # Elastic Resharding: redistribute flat parameter vector from 8 ranks -> 7 surviving ranks!
    flat_weights = np.concatenate(loaded_weights)
    new_world_size = 7
    elastic_shards = np.array_split(flat_weights, new_world_size)
    recovered_sum = float(sum(arr.sum() for arr in elastic_shards))
    recovery_mttr_ms = (time.perf_counter() - rec_t0) * 1000.0

    # Resume remaining steps (11..20) on surviving 7 elastic ranks
    wasted_steps = crashed_at_step - manifest["step"]
    for step in range(manifest["step"] + 1, 21):
        for w_idx in range(new_world_size):
            elastic_shards[w_idx] += np.float32(0.001)
        time.sleep(compute_step_ms / 1000.0)

    total_wall_ms = (time.perf_counter() - wall_start) * 1000.0
    useful_compute_ms = 20 * compute_step_ms
    goodput = (useful_compute_ms / total_wall_ms) * 100.0
    executor.shutdown(wait=True)

    integrity = {
        "recovered_step": manifest["step"],
        "ignored_incomplete_step": 15,
        "old_world": world_size,
        "elastic_new_world": new_world_size,
        "weight_sum_delta": abs(recovered_sum - expected_step10_sum),
    }
    return (
        CheckpointExperimentResult(
            mode="Async Sharded + Elastic Reshard (MinIO)",
            steps_target=20,
            checkpoints_committed=len(committed_steps),
            total_gpu_pause_ms=round(total_gpu_pause_ms, 1),
            total_wall_ms=round(total_wall_ms, 1),
            wasted_steps_on_crash=wasted_steps,
            recovery_mttr_ms=round(recovery_mttr_ms, 1),
            goodput_pct=round(goodput, 1),
            note=f"Resumed cleanly from step {manifest['step']} onto {new_world_size} ranks",
        ),
        integrity,
    )


def verify_minio_roundtrip(s3, bucket: str) -> None:
    try:
        ensure_bucket_ready(s3, bucket)
    except ClientError:
        raise
