"""Deterministic 32-dim semantic topic embedder for pgvector RAG and semantic cache."""

from __future__ import annotations

import hashlib
import re

import numpy as np

# 16 semantic concept clusters + 16 character trigram hash dimensions = 32 dims
CONCEPT_AXES: list[tuple[str, ...]] = [
    ("sso", "mfa", "login", "password", "auth", "okta", "token", "multi", "factor", "reset", "credential"),
    ("rotate", "rotation", "secret", "key", "vault", "api", "cert", "tls"),
    ("incident", "outage", "pager", "oncall", "sev1", "runbook", "rollback", "alert"),
    ("payroll", "salary", "compensation", "bonus", "equity", "pay", "raise"),
    ("executive", "board", "acquisition", "merger", "layoff", "confidential", "audit"),
    ("deploy", "kubernetes", "docker", "helm", "ci", "cd", "pipeline", "canary"),
    ("database", "postgres", "pgvector", "index", "sql", "migration", "backup"),
    ("latency", "cache", "redis", "timeout", "p99", "throughput", "scaling"),
    ("refund", "billing", "invoice", "stripe", "chargeback", "ledger"),
    ("vpn", "network", "firewall", "zero", "trust", "bastion", "ssh"),
    ("onboarding", "laptop", "access", "badge", "slack", "guide", "handbook"),
    ("compliance", "soc2", "gdpr", "pii", "hipaa", "retention", "privacy"),
    ("kafka", "redpanda", "stream", "consumer", "lag", "partition"),
    ("model", "llm", "inference", "lora", "kv", "gpu", "prompt"),
    ("help", "how", "steps", "procedure", "policy", "faq"),
    ("error", "fix", "debug", "troubleshoot", "broken", "fail"),
]


def embed_text(text: str) -> list[float]:
    """Compute unit-normalized 32-dim embedding blending semantic concept axes + trigram residual."""
    vec = np.zeros(32, dtype=np.float32)
    tokens = re.findall(r"[a-z0-9]+", text.lower())

    for tok in tokens:
        for ax_idx, keywords in enumerate(CONCEPT_AXES):
            if tok in keywords or any(tok.startswith(k[:4]) and len(k) >= 4 for k in keywords):
                vec[ax_idx] += 2.0

    # Small residual from word bigrams/trigrams into dims 16..31 for lexical nuance
    joined = " ".join(tokens)
    for i in range(max(0, len(joined) - 2)):
        tri = joined[i : i + 3]
        bucket = 16 + (int(hashlib.md5(tri.encode()).hexdigest(), 16) % 16)
        vec[bucket] += 0.15

    norm = float(np.linalg.norm(vec))
    if norm > 0:
        vec /= norm
    else:
        vec[0] = 1.0
    return vec.tolist()
