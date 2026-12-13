"""Strict TDD tests for Transactional Outbox, Idempotency, and Saga Compensation."""

from __future__ import annotations

import os
import time

import httpx
import pytest

ORDERS_URL = os.getenv("ORDERS_URL", "http://orders:8001")
INVENTORY_URL = os.getenv("INVENTORY_URL", "http://inventory:8002")
PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8003")
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://orchestrator:8004")


@pytest.fixture(scope="module", autouse=True)
def wait_for_services() -> None:
    for url in (ORDERS_URL, INVENTORY_URL, PAYMENTS_URL, ORCHESTRATOR_URL):
        for _ in range(30):
            try:
                if httpx.get(f"{url}/health/ready", timeout=2.0).status_code == 200:
                    break
            except Exception:
                pass
            time.sleep(0.4)


def test_happy_path_outbox_and_saga_completes() -> None:
    inv_before = httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0)
    assert inv_before.status_code == 200
    stock_before = inv_before.json()["available"]

    bal_before = httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-rich", timeout=5.0)
    assert bal_before.status_code == 200
    cents_before = bal_before.json()["balance_cents"]

    order_resp = httpx.post(
        f"{ORDERS_URL}/orders",
        json={"user_id": "u-rich", "sku": "laptop-pro", "qty": 2, "amount_cents": 20_000},
        timeout=5.0,
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    # Poll until Outbox -> Redpanda -> Saga Orchestrator completes
    final_order = {}
    for _ in range(30):
        final_order = httpx.get(f"{ORDERS_URL}/orders/{order_id}", timeout=5.0).json()
        if final_order["status"] in ("CONFIRMED", "CANCELLED"):
            break
        time.sleep(0.25)

    assert final_order["status"] == "CONFIRMED"
    assert httpx.get(f"{ORDERS_URL}/orders/{order_id}/outbox", timeout=5.0).json()["published_at"] is not None
    assert httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"] == stock_before - 2
    assert httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-rich", timeout=5.0).json()["balance_cents"] == cents_before - 20_000
    assert httpx.get(f"{ORCHESTRATOR_URL}/sagas/{order_id}", timeout=5.0).json()["state"] == "COMPLETED"


def test_compensation_saga_rolls_back_on_payment_failure() -> None:
    stock_before = httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"]
    cents_before = httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-broke", timeout=5.0).json()["balance_cents"]

    # u-broke has only 500 cents; order costs 15000 cents -> reserve succeeds, payment fails -> must compensate!
    order_resp = httpx.post(
        f"{ORDERS_URL}/orders",
        json={"user_id": "u-broke", "sku": "laptop-pro", "qty": 3, "amount_cents": 15_000},
        timeout=5.0,
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    final_order = {}
    for _ in range(30):
        final_order = httpx.get(f"{ORDERS_URL}/orders/{order_id}", timeout=5.0).json()
        if final_order["status"] in ("CONFIRMED", "CANCELLED"):
            break
        time.sleep(0.25)

    assert final_order["status"] == "CANCELLED"
    assert httpx.get(f"{ORCHESTRATOR_URL}/sagas/{order_id}", timeout=5.0).json()["state"] == "FAILED_COMPENSATED"
    # Inventory & balance must be completely restored!
    assert httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"] == stock_before
    assert httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-broke", timeout=5.0).json()["balance_cents"] == cents_before


def test_idempotent_reserve_release_and_charge_on_replay() -> None:
    stock_before = httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"]
    cents_before = httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-rich", timeout=5.0).json()["balance_cents"]

    replay_oid = "ord-replay-test-1"
    for _ in range(3):
        r1 = httpx.post(f"{INVENTORY_URL}/inventory/reserve", json={"order_id": replay_oid, "sku": "laptop-pro", "qty": 1}, timeout=5.0)
        assert r1.status_code == 200
    assert httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"] == stock_before - 1

    for _ in range(3):
        r2 = httpx.post(f"{PAYMENTS_URL}/payments/charge", json={"order_id": replay_oid, "user_id": "u-rich", "amount_cents": 1000}, timeout=5.0)
        assert r2.status_code == 200
    assert httpx.get(f"{PAYMENTS_URL}/payments/accounts/u-rich", timeout=5.0).json()["balance_cents"] == cents_before - 1000

    for _ in range(3):
        r3 = httpx.post(f"{INVENTORY_URL}/inventory/release", json={"order_id": replay_oid}, timeout=5.0)
        assert r3.status_code == 200
    assert httpx.get(f"{INVENTORY_URL}/inventory/laptop-pro", timeout=5.0).json()["available"] == stock_before
