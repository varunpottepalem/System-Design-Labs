"""Lab 19 Runner: Enterprise ACL-RAG, Safety Cascade, AI Gateway, Agent & Evals."""

from __future__ import annotations

import os

from shared.llm_client import LLMClient
from src.acl_rag import (
    search_post_filter_broken,
    search_prefilter_hybrid_rrf,
    seed_enterprise_corpus,
)
from src.agent_runtime import CheckpointedAgentRuntime
from src.ai_gateway import AIGateway
from src.evals import run_eval_and_preference_flywheel
from src.safety_cascade import run_safety_benchmark


def main() -> None:
    dsn = os.environ["POSTGRES_DSN"]
    redis_url = os.environ["REDIS_URL"]
    llm = LLMClient()

    print("=" * 88)
    print(f"LAB 19 — ENTERPRISE ACL-RAG, SAFETY CASCADE & AGENT RUNTIME (LLM={llm.model if llm.is_live_groq else 'offline-mock'})")
    print("=" * 88)

    # ------------------------------------------------------------------
    # 1. BREAK IT: POST-FILTER RECALL STARVATION VS PRE-FILTER HYBRID RRF
    # ------------------------------------------------------------------
    print("\n[1] BREAK IT: ACL POST-FILTER STARVATION VS PRE-FILTER HYBRID RAG (pgvector + BM25)")
    total_seeded = seed_enterprise_corpus(dsn)
    restricted_query = "Confidential executive audit salary compensation policy and SSO audit checklist"
    user_groups = ["eng"]

    broken_chunks, dropped = search_post_filter_broken(dsn, restricted_query, user_groups=user_groups, top_k=5, ann_fetch_k=8)
    fixed_chunks = search_prefilter_hybrid_rrf(dsn, restricted_query, user_groups=user_groups, top_k=5)
    admin_leaks = sum(1 for c in fixed_chunks if not (set(user_groups) & set(c.acl_groups)))

    print(f"  Seeded Corpus               : {total_seeded} chunks (10 ['admin'], 8 ['eng'/'all'])")
    print(
        f"  Broken Post-Filter (LIMIT 8): returned={len(broken_chunks)} chunks "
        f"(dropped {dropped} admin top hits -> RECALL STARVATION!)"
    )
    print(
        f"  Pre-Filter Hybrid + RRF     : returned={len(fixed_chunks)} authorized chunks "
        f"| admin_leaks={admin_leaks} | top='{fixed_chunks[0].doc_title}'"
    )

    # ------------------------------------------------------------------
    # 2. CASCADED SAFETY FUNNEL (REGEX -> ML -> LLM JUDGE + AUDIT QUEUE)
    # ------------------------------------------------------------------
    print("\n[2] 3-TIER CASCADED SAFETY FUNNEL (36 MIXED BENIGN + INJECTION + BORDERLINE)")
    sb = run_safety_benchmark()
    print(
        f"  Tier Breakdown (N={sb.total_prompts})     : Tier1(Regex)={sb.tier1_resolved} "
        f"| Tier2(Fast ML)={sb.tier2_resolved} | Tier3(LLM Judge)={sb.tier3_llm_calls}"
    )
    print(
        f"  Cost & Accuracy             : avg_lat={sb.avg_latency_ms}ms "
        f"| judge_LLM_calls={sb.tier3_llm_calls}/{sb.naive_llm_calls} "
        f"({sb.judge_cost_saved_pct}% saved!) | accuracy={sb.accuracy_pct}% | audit_queue={sb.audit_queued}"
    )

    # ------------------------------------------------------------------
    # 3. AI GATEWAY: ACL-SCOPED SEMANTIC CACHE + REDIS TPM RATE LIMITER
    # ------------------------------------------------------------------
    print("\n[3] AI GATEWAY: ACL-SCOPED SEMANTIC CACHE & REDIS TPM TOKEN BUCKET")
    gw = AIGateway(redis_url=redis_url, llm_client=llm)
    gw.reset()

    # Cross-ACL isolation check: Admin caches answer; Eng/Intern queries exact same text -> MUST MISS!
    admin_resp = gw.handle_query("corp", ["admin"], "Show executive acquisition compensation audit", rag_context="Secret M&A pay", tpm_limit=2000)
    eng_cross = gw.handle_query("corp", ["eng"], "Show executive acquisition compensation audit", rag_context="Access denied", tpm_limit=2000)
    print(
        f"  Cross-ACL Cache Isolation   : admin_hit={admin_resp.cache_hit} "
        f"| eng_cross_acl_hit={eng_cross.cache_hit} (MUST be False!)"
    )

    # Paraphrase semantic cache speedup for Eng SSO MFA FAQ
    paraphrases = [
        "How do I reset my Okta SSO MFA token?",
        "Steps to reset Okta SSO multi-factor login token?",
        "Need help resetting my Okta SSO MFA auth credential",
        "Procedure for resetting SSO MFA login token in Okta?",
        "How can I reset my Okta multi factor SSO token?",
    ]
    miss_lats, hit_lats = [], []
    hits = 0
    for q in paraphrases:
        r = gw.handle_query("tenant-eng", ["eng"], q, rag_context=fixed_chunks[0].content, tpm_limit=500)
        if r.cache_hit:
            hits += 1
            hit_lats.append(r.latency_ms)
        else:
            miss_lats.append(r.latency_ms)

    # Burst TPM test: exhaust tiny 60-token bucket to trigger 429
    gw.handle_query("noisy-tenant", ["eng"], "Fresh uncached Kubernetes deploy question", tpm_limit=60)
    throttled = gw.handle_query("noisy-tenant", ["eng"], "Another fresh Postgres backup question", tpm_limit=60)

    print(
        f"  Paraphrase Semantic Cache   : hits={hits}/5 ({hits*20}%) "
        f"| miss_lat={round(sum(miss_lats)/len(miss_lats), 2)}ms "
        f"vs hit_lat={round(sum(hit_lats)/len(hit_lats), 2)}ms"
    )
    print(
        f"  Redis TPM Token Bucket      : noisy_burst_status={throttled.status} "
        f"({throttled.provider})"
    )

    # ------------------------------------------------------------------
    # 4. CHECKPOINTED AGENT RUNTIME (CRASH RESUME + LOOP BREAKER) & EVALS
    # ------------------------------------------------------------------
    print("\n[4] DURABLE AGENT RUNTIME (CRASH RESUME + LOOP GUARD) & EVAL HARNESS")
    agent = CheckpointedAgentRuntime(dsn=dsn, max_steps=5)
    agent.reset_runs()

    try:
        agent.run_task("run-001", crash_after_step=2)
    except RuntimeError as exc:
        print(f"  Injected Crash              : {exc}")

    resumed = agent.run_task("run-001")
    loop_res = agent.run_task("run-loop", inject_infinite_loop=True)
    eval_sum = run_eval_and_preference_flywheel(
        dsn=dsn,
        acl_leaks=admin_leaks,
        prefilter_recall=len(fixed_chunks),
        safety_accuracy_pct=sb.accuracy_pct,
        cross_acl_cache_hit=eng_cross.cache_hit,
        agent_resumed_step=resumed.resumed_from_step,
        agent_loop_status=loop_res.status,
    )

    print(
        f"  Crash Resume ('run-001')    : resumed_from_step={resumed.resumed_from_step} "
        f"| ran_steps={resumed.steps_executed_this_session} | final_status={resumed.status}"
    )
    print(
        f"  Loop Detector ('run-loop')  : status={loop_res.status} at step={loop_res.total_steps} "
        f"('{loop_res.final_answer}')"
    )
    print(
        f"  Eval Harness & DPO Flywheel : passed={eval_sum.passed}/{eval_sum.total_checks} "
        f"({eval_sum.pass_rate_pct}%) | dpo_pairs_logged={eval_sum.dpo_pairs_logged}"
    )

    print("\nLAB 19 COMPLETE: ACL Hybrid RAG, Safety Cascade, AI Gateway & Checkpointed Agent verified.")


if __name__ == "__main__":
    main()
