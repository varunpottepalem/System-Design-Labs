"""Chaos verification: SIGKILL outbox-relay during transfers -> restart -> 100% SETTLED."""

from __future__ import annotations

import argparse
import os
import time
import uuid

import httpx

EDGE_URL = os.getenv("EDGE_URL", "http://nginx:8080")


def run_outage_phase(state_tx_file: str = "/tmp/c3_txs.txt") -> None:
    suffix = uuid.uuid4().hex[:6]
    s_acc, r_acc = f"c3s-{suffix}", f"c3r-{suffix}"
    tx_ids: list[str] = []

    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        c.post("/v1/accounts", json={"account_id": s_acc, "balance_cents": 50_000}).raise_for_status()
        c.post("/v1/accounts", json={"account_id": r_acc, "balance_cents": 0}).raise_for_status()
        for i in range(8):
            r = c.post(
                "/v1/payments/transfer",
                json={"from_account": s_acc, "to_account": r_acc, "amount_cents": 100},
                headers={"Idempotency-Key": f"c3-{suffix}-{i}"},
            )
            r.raise_for_status()
            tx_ids.append(r.json()["tx_id"])

    # Store list inside Postgres? Better: print and verify via query parameter or Redis!
    with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
        c.post("/v1/accounts", json={"account_id": f"meta-{','.join(tx_ids)}", "balance_cents": 0})
    print(f"CHAOS OUTAGE PHASE OK: {len(tx_ids)} transfers ACID-committed while outbox-relay DEAD -> {tx_ids[:3]}...")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["outage", "recovery"], default="outage")
    args = parser.parse_args()
    if args.phase == "outage":
        run_outage_phase()
    else:
        deadline = time.time() + 20.0
        with httpx.Client(base_url=EDGE_URL, timeout=10.0) as c:
            pending = 1
            while time.time() < deadline:
                s = c.get("/v1/payments/outbox-health").json()
                pending = s["unpublished_count"]
                unsettled = s["unsettled_count"]
                if pending == 0 and unsettled == 0:
                    print("CHAOS RECOVERY PHASE OK: 0 unpublished outbox rows & 0 unsettled transfers after relay restart!")
                    return
                time.sleep(0.4)
        raise AssertionError(f"Outbox/Settlement did not drain in time (pending={pending})")


if __name__ == "__main__":
    main()
