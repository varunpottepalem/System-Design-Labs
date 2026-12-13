"""Chaos verification: confirm zero failed gateway requests after orders-2 is SIGKILLed."""

from __future__ import annotations

import os
import time
import uuid

import httpx

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://gateway:8080")


def main() -> None:
    with httpx.Client(base_url=GATEWAY_URL, timeout=5.0) as c:
        email = f"chaos-{uuid.uuid4().hex[:6]}@example.com"
        user = c.post("/api/auth/register", json={"email": email, "name": "Chaos"}).json()
        token = c.post("/api/auth/token", json={"email": email}).json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}
        c.post("/api/orders", json={"item": "Chaos Item", "amount_cents": 1000}, headers=headers).raise_for_status()

        # Immediately fire 10 requests after SIGKILL (some hit passive failover, then TTL removes dead replica)
        served_by: list[str] = []
        for i in range(10):
            r = c.get(f"/api/users/{user['id']}/profile", headers=headers)
            assert r.status_code == 200, f"Request {i} failed: {r.status_code} {r.text}"
            served_by.append(r.json()["served_by_orders_instance"])
            time.sleep(0.6)

        services = c.get("/api/discovery/services").json()["services"]
        orders_ids = [inst["instance_id"] for inst in services.get("orders", [])]
        print(f"After SIGKILL orders-2: 10/10 gateway calls succeeded (200 OK)!")
        print(f"  served_by={served_by}")
        print(f"  discovery orders instances after TTL expiry={orders_ids}")


if __name__ == "__main__":
    main()
