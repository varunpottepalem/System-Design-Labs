"""Pre-filtered ACL Hybrid RAG (pgvector + Postgres BM25 + RRF) vs Post-Filter Starvation."""

from __future__ import annotations

from dataclasses import dataclass

from pgvector.psycopg import register_vector
import psycopg

from src.embedder import embed_text


@dataclass
class RAGChunk:
    chunk_id: int
    doc_title: str
    content: str
    acl_groups: list[str]
    score: float


def seed_enterprise_corpus(dsn: str) -> int:
    """Insert 10 confidential ['admin'] chunks + 8 authorized ['eng', 'all'] engineering chunks."""
    docs: list[tuple[str, str, list[str]]] = []

    # 10 confidential Admin-only chunks heavily matching executive/salary/audit queries
    for i in range(1, 11):
        docs.append(
            (
                f"Exec-Compensation-Audit-{i:02d}",
                f"Confidential board executive audit #{i}: acquisition salary, equity bonus compensation review and payroll policy.",
                ["admin"],
            )
        )

    # 8 authorized Engineering/All chunks (ranks 11..18 on global vector similarity for audit/policy queries)
    eng_docs = [
        ("Eng-SSO-MFA-Runbook", "How to reset Okta SSO MFA token and credential rotation procedure for engineering login.", ["eng", "all"]),
        ("Eng-Security-Audit-Checklist", "Engineering security audit checklist, SSO token rotation policy, and SOC2 access compliance steps.", ["eng", "all"]),
        ("Sev1-Incident-Runbook", "Sev1 production outage oncall pager runbook: triage rollback steps and incident alert escalation.", ["eng", "all"]),
        ("K8s-Canary-Deploy-Guide", "Kubernetes helm canary deploy pipeline steps and automatic rollback checklist.", ["eng", "all"]),
        ("Postgres-Indexing-Guide", "Postgres pgvector HNSW index tuning, vacuum maintenance, and backup verification steps.", ["eng", "all"]),
        ("Redis-Cache-Timeout-Fix", "Troubleshoot Redis latency p99 spikes, connection pool timeouts, and key eviction policy.", ["eng", "all"]),
        ("ZeroTrust-SSH-Bastion", "Zero trust VPN firewall and short-lived SSH bastion credential access procedure.", ["eng", "all"]),
        ("Engineering-Onboarding-FAQ", "New engineer onboarding guide: laptop setup, badge access, Slack channels, and handbook FAQ.", ["all"]),
    ]
    docs.extend(eng_docs)

    with psycopg.connect(dsn, autocommit=True) as conn:
        register_vector(conn)
        conn.execute("TRUNCATE TABLE doc_chunks RESTART IDENTITY;")
        for title, content, acl in docs:
            vec = embed_text(content)
            conn.execute(
                "INSERT INTO doc_chunks (doc_title, content, acl_groups, embedding) VALUES (%s, %s, %s, %s);",
                (title, content, acl, vec),
            )
    return len(docs)


def search_post_filter_broken(
    dsn: str,
    query: str,
    user_groups: list[str],
    top_k: int = 5,
    ann_fetch_k: int = 8,
) -> tuple[list[RAGChunk], int]:
    """Anti-pattern: fetch global top-K vectors FIRST, then drop unauthorized chunks."""
    q_vec = embed_text(query)
    user_set = set(user_groups)

    with psycopg.connect(dsn) as conn:
        register_vector(conn)
        rows = conn.execute(
            """
            SELECT chunk_id, doc_title, content, acl_groups,
                   1.0 - (embedding <=> %s::vector) AS vec_sim
            FROM doc_chunks
            ORDER BY embedding <=> %s::vector
            LIMIT %s;
            """,
            (q_vec, q_vec, ann_fetch_k),
        ).fetchall()

    authorized: list[RAGChunk] = []
    dropped_unauthorized = 0
    for cid, title, content, acl, sim in rows:
        if user_set & set(acl):
            authorized.append(RAGChunk(cid, title, content, list(acl), round(float(sim), 4)))
        else:
            dropped_unauthorized += 1
    return authorized[:top_k], dropped_unauthorized


def search_prefilter_hybrid_rrf(
    dsn: str,
    query: str,
    user_groups: list[str],
    top_k: int = 5,
    rrf_k: int = 60,
) -> list[RAGChunk]:
    """Fixed pattern: push ACL predicate INTO pgvector ANN + BM25 FTS, then fuse via RRF."""
    q_vec = embed_text(query)

    with psycopg.connect(dsn) as conn:
        register_vector(conn)
        vec_rows = conn.execute(
            """
            SELECT chunk_id, doc_title, content, acl_groups
            FROM doc_chunks
            WHERE acl_groups && %s::text[]
            ORDER BY embedding <=> %s::vector
            LIMIT 20;
            """,
            (user_groups, q_vec),
        ).fetchall()

        bm25_rows = conn.execute(
            """
            SELECT chunk_id, doc_title, content, acl_groups,
                   ts_rank_cd(fts, websearch_to_tsquery('english', %s)) AS bm25
            FROM doc_chunks
            WHERE acl_groups && %s::text[]
            ORDER BY bm25 DESC, chunk_id ASC
            LIMIT 20;
            """,
            (query, user_groups),
        ).fetchall()

    meta: dict[int, tuple[str, str, list[str]]] = {}
    rrf_scores: dict[int, float] = {}

    for rank, (cid, title, content, acl) in enumerate(vec_rows, start=1):
        meta[cid] = (title, content, list(acl))
        rrf_scores[cid] = rrf_scores.get(cid, 0.0) + 1.0 / (rrf_k + rank)

    for rank, (cid, title, content, acl, _bm25) in enumerate(bm25_rows, start=1):
        meta[cid] = (title, content, list(acl))
        rrf_scores[cid] = rrf_scores.get(cid, 0.0) + 1.0 / (rrf_k + rank)

    ranked_ids = sorted(rrf_scores, key=lambda cid: rrf_scores[cid], reverse=True)[:top_k]
    return [
        RAGChunk(
            chunk_id=cid,
            doc_title=meta[cid][0],
            content=meta[cid][1],
            acl_groups=meta[cid][2],
            score=round(rrf_scores[cid], 5),
        )
        for cid in ranked_ids
    ]
