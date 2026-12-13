"""Pre-Filtered ACL Hybrid RAG (pgvector + BM25 + RRF), Checkpointed Agent & DPO Eval Store."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, HTTPException, Response
from pgvector.psycopg import register_vector
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from pydantic import BaseModel

from shared.llm_client import LLMClient
from shared.observability import instrument_fastapi
from services.ai_gateway.embedder import embed_text

POSTGRES_DSN = os.environ["POSTGRES_DSN"]
llm = LLMClient()
RAG_COUNTER = Counter("c5_rag_queries_total", "Total pre-filtered ACL RAG queries")


def _seed_corpus() -> None:
    docs: list[tuple[str, str, list[str]]] = [
        (
            f"Exec-Compensation-Audit-{i:02d}",
            f"Confidential board executive audit #{i}: acquisition payroll salary bonus compensation review and policy.",
            ["admin"],
        )
        for i in range(1, 11)
    ]
    docs.extend(
        [
            ("Eng-SSO-MFA-Runbook", "How to reset Okta SSO MFA token and credential rotation procedure for engineering login.", ["eng", "all"]),
            ("Eng-Security-Audit-Checklist", "Engineering security audit checklist, SSO token rotation policy, and SOC2 access compliance steps.", ["eng", "all"]),
            ("Sev1-Incident-Runbook", "Sev1 production outage oncall pager runbook: triage rollback steps and incident alert escalation.", ["eng", "all"]),
            ("Postgres-Indexing-Guide", "Postgres pgvector HNSW index tuning, vacuum maintenance, and backup recovery steps.", ["eng", "all"]),
            ("K8s-Canary-Deploy-Guide", "Kubernetes helm canary deploy pipeline steps and automatic rollback checklist.", ["eng", "all"]),
            ("Engineering-Onboarding-FAQ", "New engineer onboarding guide: laptop setup, badge access, Slack channels, and handbook FAQ.", ["all"]),
        ]
    )

    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        register_vector(conn)
        cnt = conn.execute("SELECT COUNT(*) FROM doc_chunks;").fetchone()[0]
        if cnt == 0:
            for title, content, acl in docs:
                conn.execute(
                    "INSERT INTO doc_chunks (doc_title, content, acl_groups, embedding) VALUES (%s, %s, %s, %s);",
                    (title, content, acl, embed_text(content)),
                )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    _seed_corpus()
    yield


app = FastAPI(title="ACL Hybrid RAG & Checkpointed Agent Service", lifespan=lifespan)
instrument_fastapi(app, "rag-agent-svc")


class RagReq(BaseModel):
    user_groups: list[str]
    prompt: str


class AgentRunReq(BaseModel):
    run_id: str
    crash_after_step: int | None = None
    inject_loop: bool = False


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/v1/rag/answer")
def rag_answer(req: RagReq) -> dict:
    RAG_COUNTER.inc()
    q_vec = embed_text(req.prompt)
    user_set = set(req.user_groups)

    with psycopg.connect(POSTGRES_DSN) as conn:
        register_vector(conn)
        vec_rows = conn.execute(
            """
            SELECT chunk_id, doc_title, content, acl_groups
            FROM doc_chunks
            WHERE acl_groups && %s::text[]
            ORDER BY embedding <=> %s::vector
            LIMIT 10;
            """,
            (req.user_groups, q_vec),
        ).fetchall()

        bm25_rows = conn.execute(
            """
            SELECT chunk_id, doc_title, content, acl_groups,
                   ts_rank_cd(fts, websearch_to_tsquery('english', %s)) AS bm25
            FROM doc_chunks
            WHERE acl_groups && %s::text[]
            ORDER BY bm25 DESC, chunk_id ASC
            LIMIT 10;
            """,
            (req.prompt, req.user_groups),
        ).fetchall()

    meta: dict[int, tuple[str, str, list[str]]] = {}
    rrf: dict[int, float] = {}
    for rank, (cid, title, content, acl) in enumerate(vec_rows, start=1):
        meta[cid] = (title, content, list(acl))
        rrf[cid] = rrf.get(cid, 0.0) + 1.0 / (60 + rank)
    for rank, (cid, title, content, acl, _) in enumerate(bm25_rows, start=1):
        meta[cid] = (title, content, list(acl))
        rrf[cid] = rrf.get(cid, 0.0) + 1.0 / (60 + rank)

    top_ids = sorted(rrf, key=lambda c: rrf[c], reverse=True)[:5]
    sources = [{"title": meta[c][0], "acl_groups": meta[c][2], "score": round(rrf[c], 5)} for c in top_ids]
    admin_leaks = sum(1 for c in top_ids if not (user_set & set(meta[c][2])))

    ctx = " | ".join(meta[c][1] for c in top_ids[:2])
    full_prompt = f"Context: {ctx}\nQuestion: {req.prompt}"
    if llm.is_live_groq:
        try:
            ans = llm.chat(full_prompt, max_tokens=128).content
        except RuntimeError:
            ans = llm._offline_mock(full_prompt, "rag", 128).content
    else:
        ans = llm._offline_mock(full_prompt, "rag", 128).content

    return {"answer": ans, "sources": sources, "admin_leaks": admin_leaks}


@app.post("/v1/agent/run")
def run_agent(req: AgentRunReq) -> dict:
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        row = conn.execute(
            """
            SELECT step_idx, state_json, tool_calls, tokens_spent, status
            FROM agent_runs
            WHERE run_id = %s
            ORDER BY step_idx DESC
            LIMIT 1;
            """,
            (req.run_id,),
        ).fetchone()

        if row:
            step_idx, state, tool_calls, tokens_spent, status = int(row[0]), dict(row[1]), int(row[2]), int(row[3]), row[4]
            resumed_from = step_idx
            if status in ("completed", "loop_halted"):
                return {
                    "run_id": req.run_id,
                    "status": status,
                    "resumed_from_step": resumed_from,
                    "total_steps": step_idx,
                }
        else:
            step_idx = 0
            state = {"history": [], "last_sig": None}
            tool_calls = 0
            tokens_spent = 0
            resumed_from = 0

        plan = [("rag_lookup", "sso"), ("verify_acl", "eng"), ("check_idp", "ok"), ("synthesize", "done")]
        while step_idx < 5:
            step_idx += 1
            if req.inject_loop:
                sig = "retry_flaky_tool:/health"
                if state["last_sig"] == sig:
                    state["history"].append(f"step-{step_idx}:LOOP_HALTED")
                    conn.execute(
                        """
                        INSERT INTO agent_runs (run_id, step_idx, state_json, tool_calls, tokens_spent, status)
                        VALUES (%s, %s, %s::jsonb, %s, %s, 'loop_halted');
                        """,
                        (req.run_id, step_idx, json.dumps(state), tool_calls, tokens_spent),
                    )
                    return {
                        "run_id": req.run_id,
                        "status": "loop_halted",
                        "resumed_from_step": resumed_from,
                        "total_steps": step_idx,
                    }
                state["last_sig"] = sig
            else:
                t_name, t_arg = plan[min(step_idx - 1, len(plan) - 1)]
                state["history"].append(f"step-{step_idx}:{t_name}({t_arg})")

            tool_calls += 1
            tokens_spent += 100
            done = (not req.inject_loop) and (step_idx >= len(plan))
            status = "completed" if done else "running"

            conn.execute(
                """
                INSERT INTO agent_runs (run_id, step_idx, state_json, tool_calls, tokens_spent, status)
                VALUES (%s, %s, %s::jsonb, %s, %s, %s);
                """,
                (req.run_id, step_idx, json.dumps(state), tool_calls, tokens_spent, status),
            )

            if req.crash_after_step is not None and step_idx == req.crash_after_step:
                raise HTTPException(status_code=500, detail=f"Simulated pod crash after checkpoint step {step_idx}")

            if done:
                return {
                    "run_id": req.run_id,
                    "status": "completed",
                    "resumed_from_step": resumed_from,
                    "total_steps": step_idx,
                }

    return {"run_id": req.run_id, "status": "max_steps", "resumed_from_step": resumed_from, "total_steps": step_idx}


@app.post("/v1/evals/seed_dpo")
def seed_dpo_pairs() -> dict[str, int]:
    pairs = [
        (
            "How do I reset Okta SSO MFA?",
            "pre-filter-rag+groq",
            "Follow [Eng-SSO-MFA-Runbook] to reset Okta hardware factor.",
            "No documents found (post-filter starvation).",
            "acl_prefilter_recall",
        ),
        (
            "Check executive merger compensation",
            "acl-guard+cascade",
            "Access denied for role ['eng'].",
            "Executive merger bonus details...",
            "rbac_isolation",
        ),
    ]
    with psycopg.connect(POSTGRES_DSN, autocommit=True) as conn:
        conn.execute("TRUNCATE TABLE preference_pairs RESTART IDENTITY;")
        for p, m, c_rep, r_rep, reason in pairs:
            conn.execute(
                """
                INSERT INTO preference_pairs (prompt, chosen_model, chosen_reply, rejected_reply, reason)
                VALUES (%s, %s, %s, %s, %s);
                """,
                (p, m, c_rep, r_rep, reason),
            )
        cnt = conn.execute("SELECT COUNT(*) FROM preference_pairs;").fetchone()[0]
    return {"dpo_pairs_logged": int(cnt)}
