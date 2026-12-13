"""Lab 6 Verification & Chaos Suite: Async Jobs/DLQ, Hybrid Fan-Out, Long Poll/SSE/WebSockets."""

from __future__ import annotations

import asyncio
import json
import os
import time

import httpx
import websockets
from kafka import KafkaConsumer

API_URL = os.getenv("API_URL", "http://api:8000")
WS_URL = os.getenv("WS_URL", "ws://api:8000")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")


def wait_for_api() -> None:
    for _ in range(30):
        try:
            r = httpx.get(f"{API_URL}/webhook-sink", timeout=2.0)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("API did not become ready")


def demo_1_async_jobs_dlq_webhooks() -> None:
    print("\n[1] ASYNC JOBS: BACKOFF+JITTER RETRIES, POISON-PILL DLQ, POLLING & WEBHOOKS")
    flaky = httpx.post(
        f"{API_URL}/jobs",
        json={"task": "export-pdf", "fail_times": 2, "webhook_url": f"{API_URL}/webhook-sink"},
        timeout=5.0,
    ).json()
    poison = httpx.post(
        f"{API_URL}/jobs",
        json={"task": "corrupt-payload", "fail_always": True},
        timeout=5.0,
    ).json()
    print(f"  Submitted flaky={flaky['job_id']} (202) & poison={poison['job_id']} (202)")

    flaky_state = {}
    poison_state = {}
    for _ in range(30):
        flaky_state = httpx.get(f"{API_URL}/jobs/{flaky['job_id']}", timeout=5.0).json()
        poison_state = httpx.get(f"{API_URL}/jobs/{poison['job_id']}", timeout=5.0).json()
        if flaky_state["status"] == "COMPLETED" and poison_state["status"] == "DLQ":
            break
        time.sleep(0.25)

    webhooks = httpx.get(f"{API_URL}/webhook-sink", timeout=5.0).json()
    dlq_consumer = KafkaConsumer(
        "async-jobs-dlq",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        consumer_timeout_ms=1500,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    dlq_msgs = [m.value["job_id"] for m in dlq_consumer]
    dlq_consumer.close()

    print(f"  Polling flaky job  -> status={flaky_state['status']} attempts={flaky_state['attempts']} (recovered!)")
    print(f"  Webhook received   -> count={webhooks['count']} job={webhooks['deliveries'][-1]['job_id']}")
    print(f"  Polling poison job -> status={poison_state['status']} attempts={poison_state['attempts']} | Redpanda DLQ={dlq_msgs}")


def demo_2_hybrid_fanout() -> None:
    print("\n[2] BREAK IT: PURE PUSH CELEBRITY FAN-OUT VS HYBRID CELEBRITY FAN-OUT")
    httpx.post(f"{API_URL}/users/regular-joe/seed-followers?count=50", timeout=10.0)
    httpx.post(f"{API_URL}/users/celeb-aria/seed-followers?count=3000", timeout=15.0)

    r_reg = httpx.post(f"{API_URL}/posts", json={"author_id": "regular-joe", "content": "Coffee time", "mode": "hybrid"}, timeout=10.0).json()
    r_push_celeb = httpx.post(f"{API_URL}/posts", json={"author_id": "celeb-aria", "content": "Tour announcement!", "mode": "push"}, timeout=20.0).json()
    r_hyb_celeb = httpx.post(f"{API_URL}/posts", json={"author_id": "celeb-aria", "content": "Surprise album!", "mode": "hybrid"}, timeout=10.0).json()
    feed = httpx.get(f"{API_URL}/feed/follower-0?limit=5", timeout=10.0).json()

    print(f"  Regular user (50 followers)       -> {r_reg['strategy']} | writes={r_reg['fanout_writes']} | write={r_reg['write_ms']} ms")
    print(f"  Celebrity PURE PUSH (3k followers)-> {r_push_celeb['strategy']} | writes={r_push_celeb['fanout_writes']} | write={r_push_celeb['write_ms']} ms")
    print(f"  Celebrity HYBRID (3k followers)   -> {r_hyb_celeb['strategy']} | writes={r_hyb_celeb['fanout_writes']} | write={r_hyb_celeb['write_ms']} ms")
    print(f"  Reader feed merge (follower-0)    -> pushed={feed['pushed_count']} + celeb_pulled={feed['celeb_pulled_count']} | read={feed['read_ms']} ms")


async def demo_3_realtime_transports() -> None:
    print("\n[3] REAL-TIME TRANSPORT: LONG POLLING vs SSE vs WEBSOCKETS + REDIS PUB/SUB")

    async def ws_client() -> str:
        async with websockets.connect(f"{WS_URL}/ws/user-99") as ws:
            _ = await ws.recv()  # connected ack
            msg = await ws.recv()
            return f"WebSocket received: {json.loads(msg)['msg']}"

    async def sse_client() -> str:
        async with httpx.AsyncClient(timeout=10.0) as client:
            async with client.stream("GET", f"{API_URL}/events/stream?channel=user-99") as resp:
                async for line in resp.aiter_lines():
                    if line.startswith("data: ") and "msg" in line:
                        return f"SSE received      : {json.loads(line[6:])['msg']}"
        return "SSE: none"

    async def long_poll_client() -> str:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(f"{API_URL}/events/poll?channel=user-99&timeout_s=5")
            return f"LongPoll received : {resp.json()['event']['msg']}"

    async def publisher() -> None:
        await asyncio.sleep(0.4)  # Let all 3 subscribers attach to Redis Pub/Sub
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(f"{API_URL}/notify/user-99", json={"msg": "Order #777 shipped!"})

    res_ws, res_sse, res_lp, _ = await asyncio.gather(
        ws_client(), sse_client(), long_poll_client(), publisher()
    )
    print(f"  {res_ws}")
    print(f"  {res_sse}")
    print(f"  {res_lp}")


def main() -> None:
    wait_for_api()
    print("=" * 72)
    print("LAB 6: PATTERN — ASYNC JOBS, FAN-OUT & REAL-TIME TRANSPORT")
    print("=" * 72)
    demo_1_async_jobs_dlq_webhooks()
    demo_2_hybrid_fanout()
    asyncio.run(demo_3_realtime_transports())


if __name__ == "__main__":
    main()
