"""Chaos test: verify Transactional Outbox survives a complete Redpanda broker outage."""

from __future__ import annotations

import argparse
import os
import time

import httpx

ORDERS_URL = os.getenv("ORDERS_URL", "http://orders:8001")
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://orchestrator:8004")


def create_while_broker_down() -> None:
    resp = httpx.post(
        f"{ORDERS_URL}/orders",
        json={"user_id": "u-rich", "sku": "laptop-pro", "qty": 1, "amount_cents": 5000},
        timeout=5.0,
    )
    resp.raise_for_status()
    order_id = resp.json()["id"]
    time.sleep(0.5)
    outbox = httpx.get(f"{ORDERS_URL}/orders/{order_id}/outbox", timeout=5.0).json()
    assert outbox["published_at"] is None, f"Expected unpublished while Redpanda is down, got {outbox}"
    print(f"OUTBOX_CHAOS_ORDER_ID={order_id}")
    print(f"While Redpanda stopped: order={order_id} status=PENDING outbox_published_at={outbox['published_at']}")


def verify_after_broker_recovers(order_id: str) -> None:
    final_order = {}
    outbox = {}
    for _ in range(40):
        final_order = httpx.get(f"{ORDERS_URL}/orders/{order_id}", timeout=5.0).json()
        outbox = httpx.get(f"{ORDERS_URL}/orders/{order_id}/outbox", timeout=5.0).json()
        if final_order["status"] == "CONFIRMED" and outbox["published_at"] is not None:
            break
        time.sleep(0.5)
    assert final_order["status"] == "CONFIRMED", f"Expected CONFIRMED, got {final_order}"
    saga = httpx.get(f"{ORCHESTRATOR_URL}/sagas/{order_id}", timeout=5.0).json()
    print(
        f"After Redpanda restarted: order={order_id} status={final_order['status']} "
        f"outbox_published_at={outbox['published_at']} saga_state={saga['state']}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["create", "verify"], required=True)
    parser.add_argument("--order-id", default="")
    args = parser.parse_args()
    if args.phase == "create":
        create_while_broker_down()
    else:
        verify_after_broker_recovers(args.order_id)


if __name__ == "__main__":
    main()
