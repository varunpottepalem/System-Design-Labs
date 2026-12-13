"""Strict TDD (RED phase): Integration tests written BEFORE CAS ledger & Saga stack."""

from __future__ import annotations

import asyncio
import os
import time
import uuid

import httpx
import pytest

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")


def _wait_for_edge(timeout_s: float = 25.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            r = httpx.get(f"{EDGE_URL}/healthz", timeout=2.0)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("Payment API Gateway did not become ready")


@pytest.fixture(scope="module", autouse=True)
def edge_ready() -> None:
    _wait_for_edge()


def test_hot_wallet_50_concurrent_cas_drains_conservation() -> None:
    suffix = uuid.uuid4().hex[:6]
    buyer = f"buyer-{suffix}"
    merchant = f"merch-{suffix}"

    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        c.post("/v1/accounts", json={"account_id": buyer, "balance_cents": 1000}).raise_for_status()
        c.post("/v1/accounts", json={"account_id": merchant, "balance_cents": 0}).raise_for_status()

    async def storm() -> list[int]:
        async with httpx.AsyncClient(base_url=EDGE_URL, timeout=10.0) as ac:
            tasks = [
                ac.post(
                    "/v1/payments/transfer",
                    json={"from_account": buyer, "to_account": merchant, "amount_cents": 100},
                    headers={"Idempotency-Key": f"drain-{suffix}-{i}"},
                )
                for i in range(50)
            ]
            resps = await asyncio.gather(*tasks)
            return [r.status_code for r in resps]

    codes = asyncio.run(storm())
    assert codes.count(201) == 10
    assert codes.count(409) == 40

    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        b_bal = c.get(f"/v1/accounts/{buyer}").json()["balance_cents"]
        m_bal = c.get(f"/v1/accounts/{merchant}").json()["balance_cents"]
        assert b_bal == 0
        assert m_bal == 1000


def test_idempotency_fraud_block_and_saga_compensation() -> None:
    suffix = uuid.uuid4().hex[:6]
    sender = f"sender-{suffix}"
    recv = f"recv-{suffix}"

    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        c.post("/v1/accounts", json={"account_id": sender, "balance_cents": 200_000}).raise_for_status()
        c.post("/v1/accounts", json={"account_id": recv, "balance_cents": 10_000}).raise_for_status()

        # 1. Idempotency check
        idem = f"idem-{suffix}"
        t1 = c.post(
            "/v1/payments/transfer",
            json={"from_account": sender, "to_account": recv, "amount_cents": 500},
            headers={"Idempotency-Key": idem},
        )
        t2 = c.post(
            "/v1/payments/transfer",
            json={"from_account": sender, "to_account": recv, "amount_cents": 500},
            headers={"Idempotency-Key": idem},
        )
        assert t1.status_code == 201
        assert t2.status_code == 200
        assert t1.json()["tx_id"] == t2.json()["tx_id"]

        # Wait for settlement
        tx_id = t1.json()["tx_id"]
        deadline = time.time() + 15.0
        status = ""
        while time.time() < deadline:
            s = c.get(f"/v1/payments/{tx_id}").json()
            status = s["status"]
            if status == "SETTLED":
                break
            time.sleep(0.3)
        assert status == "SETTLED"

        # 2. Trigger compensating Saga via downstream clearing failure
        fail_r = c.post(
            "/v1/payments/transfer",
            json={
                "from_account": sender,
                "to_account": recv,
                "amount_cents": 2000,
                "clearing_mode": "FAIL_CLEAR",
            },
            headers={"Idempotency-Key": f"saga-{suffix}"},
        )
        assert fail_r.status_code == 201
        fail_tx = fail_r.json()["tx_id"]

        deadline = time.time() + 15.0
        comp_status = ""
        while time.time() < deadline:
            s = c.get(f"/v1/payments/{fail_tx}").json()
            comp_status = s["status"]
            if comp_status == "COMPENSATED":
                break
            time.sleep(0.3)
        assert comp_status == "COMPENSATED"
        # After compensation, sender only lost the original 500 settled tx
        assert c.get(f"/v1/accounts/{sender}").json()["balance_cents"] == 199_500
        assert c.get(f"/v1/accounts/{recv}").json()["balance_cents"] == 10_500

        # 3. Velocity feature buildup -> Fraud Gate blocks extreme spike (403)
        fraud_sender = f"vel-{suffix}"
        c.post("/v1/accounts", json={"account_id": fraud_sender, "balance_cents": 2_000_000}).raise_for_status()
        blocked = False
        for i in range(15):
            tgt = f"fdest-{suffix}-{i}"
            c.post("/v1/accounts", json={"account_id": tgt, "balance_cents": 0}).raise_for_status()
            resp = c.post(
                "/v1/payments/transfer",
                json={"from_account": fraud_sender, "to_account": tgt, "amount_cents": 90_000},
                headers={"Idempotency-Key": f"fraud-{suffix}-{i}"},
            )
            if resp.status_code == 403:
                blocked = True
                break
        assert blocked is True

        # 4. Delayed Chargeback Join updates Online Fraud Trainer
        before_stats = c.get("/v1/fraud/stats").json()["online_updates"]
        cb = c.post("/v1/fraud/chargeback", json={"tx_id": tx_id, "label": 1})
        assert cb.status_code == 202
        deadline = time.time() + 12.0
        after_stats = before_stats
        while time.time() < deadline:
            after_stats = c.get("/v1/fraud/stats").json()["online_updates"]
            if after_stats > before_stats:
                break
            time.sleep(0.3)
        assert after_stats > before_stats

        # 5. Verify Prometheus RED metrics & 3-hop Jaeger trace (payment-gateway -> outbox-relay -> settlement-worker)
        prom_url = os.getenv("PROM_URL", "http://prometheus:9090")
        jaeger_url = os.getenv("JAEGER_URL", "http://jaeger:16686")
        deadline = time.time() + 15.0
        prom_ok = False
        linked_3hop = False
        while time.time() < deadline:
            pr = httpx.get(f"{prom_url}/api/v1/query", params={"query": "http_requests_total"}, timeout=3.0)
            pe = httpx.get(f"{prom_url}/api/v1/query", params={"query": "async_events_processed_total"}, timeout=3.0)
            if pr.status_code == 200 and pe.status_code == 200:
                svcs = {x["metric"].get("service", "") for x in pr.json().get("data", {}).get("result", [])}
                ev_svcs = {x["metric"].get("service", "") for x in pe.json().get("data", {}).get("result", [])}
                if "payment-gateway" in svcs and {"outbox-relay", "settlement-worker"}.issubset(ev_svcs):
                    prom_ok = True
            jr = httpx.get(f"{jaeger_url}/api/traces", params={"service": "payment-gateway", "limit": 20}, timeout=3.0)
            if jr.status_code == 200:
                for tr in jr.json().get("data", []):
                    tr_svcs = {p["serviceName"] for p in tr.get("processes", {}).values()}
                    if {"payment-gateway", "outbox-relay", "settlement-worker"}.issubset(tr_svcs):
                        linked_3hop = True
                        break
            if prom_ok and linked_3hop:
                break
            time.sleep(0.5)

        assert prom_ok is True
        assert linked_3hop is True
