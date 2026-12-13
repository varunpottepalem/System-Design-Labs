"""Payment Gateway & ACID CAS Double-Entry Ledger + Transactional Outbox API."""

from __future__ import annotations

import asyncio
import json
import os
import random
import uuid
from contextlib import asynccontextmanager

import psycopg
import redis
from fastapi import FastAPI, Header, HTTPException, Response
from kafka import KafkaProducer
from pydantic import BaseModel, Field

from services.payment_gateway.fraud_ml import FraudScorer
from shared.observability import inject_trace_carrier, instrument_fastapi

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
CHARGEBACK_TOPIC = os.getenv("CHARGEBACK_TOPIC", "fraud.chargebacks")

r_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
scorer = FraudScorer()
cb_producer: KafkaProducer | None = None


def _get_cb_producer() -> KafkaProducer:
    global cb_producer
    if cb_producer is None:
        cb_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=3,
        )
    return cb_producer


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    if cb_producer:
        cb_producer.close()


app = FastAPI(title="Payment Ledger & Fraud Gateway", lifespan=lifespan)
instrument_fastapi(app, "payment-gateway")


class AccountReq(BaseModel):
    account_id: str
    balance_cents: int = Field(ge=0)


class TransferReq(BaseModel):
    from_account: str
    to_account: str
    amount_cents: int = Field(gt=0)
    clearing_mode: str = "NORMAL"


class ChargebackReq(BaseModel):
    tx_id: str
    label: int = 1


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/accounts", status_code=201)
def create_account(req: AccountReq) -> dict:
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        conn.execute(
            """
            INSERT INTO accounts (account_id, balance_cents, version)
            VALUES (%s, %s, 0)
            ON CONFLICT (account_id) DO NOTHING;
            """,
            (req.account_id, req.balance_cents),
        )
        row = conn.execute(
            "SELECT account_id, balance_cents, version FROM accounts WHERE account_id = %s;",
            (req.account_id,),
        ).fetchone()
    return {"account_id": row[0], "balance_cents": int(row[1]), "version": int(row[2])}


@app.get("/v1/accounts/{account_id}")
def get_account(account_id: str) -> dict:
    with psycopg.connect(POSTGRES_DSN) as conn:
        row = conn.execute(
            "SELECT account_id, balance_cents, version FROM accounts WHERE account_id = %s;",
            (account_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Account not found")
    return {"account_id": row[0], "balance_cents": int(row[1]), "version": int(row[2])}


def _execute_cas_transfer(
    from_acc: str,
    to_acc: str,
    amount: int,
    clearing_mode: str,
    idem_key: str,
) -> tuple[int, dict]:
    """Run optimistic CAS debit+credit, double-entry ledger, and outbox insert in 1 ACID tx."""
    with psycopg.connect(POSTGRES_DSN, autocommit=False) as conn:
        for attempt in range(120):
            existing = conn.execute(
                "SELECT tx_id, status, amount_cents FROM transfers WHERE idempotency_key = %s;",
                (idem_key,),
            ).fetchone()
            if existing:
                conn.rollback()
                return 200, {
                    "tx_id": existing[0],
                    "status": existing[1],
                    "amount_cents": int(existing[2]),
                    "idempotent_replay": True,
                }

            src = conn.execute(
                "SELECT balance_cents, version FROM accounts WHERE account_id = %s;",
                (from_acc,),
            ).fetchone()
            dst = conn.execute(
                "SELECT balance_cents, version FROM accounts WHERE account_id = %s;",
                (to_acc,),
            ).fetchone()
            if not src or not dst:
                conn.rollback()
                raise HTTPException(status_code=404, detail="Source or destination account missing")

            src_bal, src_ver = int(src[0]), int(src[1])
            _dst_bal, dst_ver = int(dst[0]), int(dst[1])
            if src_bal < amount:
                conn.rollback()
                raise HTTPException(status_code=409, detail="Insufficient funds")

            # Optimistic CAS on sender (must preserve balance >= amount and exact version)
            upd_src = conn.execute(
                """
                UPDATE accounts
                SET balance_cents = balance_cents - %s, version = version + 1
                WHERE account_id = %s AND version = %s AND balance_cents >= %s;
                """,
                (amount, from_acc, src_ver, amount),
            )
            if upd_src.rowcount != 1:
                conn.rollback()
                import time
                time.sleep(random.uniform(0.002, 0.012))
                continue

            upd_dst = conn.execute(
                """
                UPDATE accounts
                SET balance_cents = balance_cents + %s, version = version + 1
                WHERE account_id = %s AND version = %s;
                """,
                (amount, to_acc, dst_ver),
            )
            if upd_dst.rowcount != 1:
                conn.rollback()
                import time
                time.sleep(random.uniform(0.002, 0.012))
                continue

            tx_id = f"tx-{uuid.uuid4().hex[:12]}"
            conn.execute(
                """
                INSERT INTO transfers (tx_id, from_account, to_account, amount_cents, clearing_mode, status, idempotency_key)
                VALUES (%s, %s, %s, %s, %s, 'AUTHORIZED', %s);
                """,
                (tx_id, from_acc, to_acc, amount, clearing_mode, idem_key),
            )
            conn.execute(
                "INSERT INTO ledger_entries (tx_id, account_id, delta_cents, kind) VALUES (%s, %s, %s, 'TRANSFER');",
                (tx_id, from_acc, -amount),
            )
            conn.execute(
                "INSERT INTO ledger_entries (tx_id, account_id, delta_cents, kind) VALUES (%s, %s, %s, 'TRANSFER');",
                (tx_id, to_acc, amount),
            )
            outbox_payload = inject_trace_carrier(
                {
                    "tx_id": tx_id,
                    "from_account": from_acc,
                    "to_account": to_acc,
                    "amount_cents": amount,
                    "clearing_mode": clearing_mode,
                }
            )
            conn.execute(
                """
                INSERT INTO outbox_events (event_id, topic, payload, published)
                VALUES (%s, 'payment.authorized', %s::jsonb, FALSE);
                """,
                (f"evt-{tx_id}", json.dumps(outbox_payload)),
            )
            conn.commit()
            return 201, {
                "tx_id": tx_id,
                "status": "AUTHORIZED",
                "amount_cents": amount,
                "idempotent_replay": False,
            }

    raise HTTPException(status_code=503, detail="High CAS contention, please retry")


@app.post("/v1/payments/transfer")
async def create_transfer(
    req: TransferReq,
    response: Response,
    idempotency_key: str | None = Header(default=None),
) -> dict:
    idem = idempotency_key or f"auto-{uuid.uuid4().hex}"

    # 1. Online Feature Store lookup (Redis velocity features)
    cnt_key = f"vel:cnt:{req.from_account}"
    recv_key = f"vel:recvs:{req.from_account}"
    txn_cnt = int(r_client.get(cnt_key) or 0) + 1
    dist_recvs = int(r_client.scard(recv_key)) + (0 if r_client.sismember(recv_key, req.to_account) else 1)

    ml = scorer.score_with_shadow(
        txn_count_1m=txn_cnt,
        amount_cents=req.amount_cents,
        distinct_receivers=dist_recvs,
    )
    if ml["blocked"]:
        raise HTTPException(
            status_code=403,
            detail=f"Transfer blocked by Fraud Gate (score={ml['score']})",
        )

    # 2. ACID CAS Transfer + Outbox
    code, payload = await asyncio.to_thread(
        _execute_cas_transfer,
        req.from_account,
        req.to_account,
        req.amount_cents,
        req.clearing_mode,
        idem,
    )
    response.status_code = code

    if code == 201:
        pipe = r_client.pipeline()
        pipe.incr(cnt_key)
        pipe.expire(cnt_key, 60)
        pipe.sadd(recv_key, req.to_account)
        pipe.expire(recv_key, 60)
        pipe.set(f"pred:{payload['tx_id']}", json.dumps({"features": ml["features"], "score": ml["score"]}), ex=3600)
        pipe.execute()

    payload["fraud_score"] = ml["score"]
    return payload


@app.get("/v1/payments/outbox-health")
def outbox_health() -> dict[str, int]:
    with psycopg.connect(POSTGRES_DSN) as conn:
        unpub = conn.execute("SELECT COUNT(*) FROM outbox_events WHERE published = FALSE;").fetchone()[0]
        unset = conn.execute("SELECT COUNT(*) FROM transfers WHERE status = 'AUTHORIZED';").fetchone()[0]
    return {"unpublished_count": int(unpub), "unsettled_count": int(unset)}


@app.get("/v1/payments/{tx_id}")
def get_transfer(tx_id: str) -> dict:
    with psycopg.connect(POSTGRES_DSN) as conn:
        row = conn.execute(
            "SELECT tx_id, from_account, to_account, amount_cents, status FROM transfers WHERE tx_id = %s;",
            (tx_id,),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Transfer not found")
    return {
        "tx_id": row[0],
        "from_account": row[1],
        "to_account": row[2],
        "amount_cents": int(row[3]),
        "status": row[4],
    }


@app.post("/v1/fraud/chargeback", status_code=202)
def report_chargeback(req: ChargebackReq) -> dict:
    p = _get_cb_producer()
    p.send(CHARGEBACK_TOPIC, value={"tx_id": req.tx_id, "label": req.label}).get(timeout=5.0)
    return {"accepted": True, "tx_id": req.tx_id}


@app.get("/v1/fraud/stats")
def fraud_stats() -> dict:
    updates = int(r_client.get("fraud:online_updates") or 0)
    return {"online_updates": updates}
