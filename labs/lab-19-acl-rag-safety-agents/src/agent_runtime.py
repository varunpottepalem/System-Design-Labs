"""Postgres-checkpointed tool-calling agent runtime with crash resume & loop-breaker."""

from __future__ import annotations

import json
from dataclasses import dataclass

import psycopg


@dataclass
class AgentRunResult:
    run_id: str
    status: str
    steps_executed_this_session: int
    resumed_from_step: int
    total_steps: int
    tool_calls: int
    tokens_spent: int
    final_answer: str


class CheckpointedAgentRuntime:
    """Persists every reasoning/tool step in Postgres so worker crashes lose zero work."""

    def __init__(self, dsn: str, max_steps: int = 5) -> None:
        self.dsn = dsn
        self.max_steps = max_steps

    def reset_runs(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("TRUNCATE TABLE agent_runs;")

    def _load_latest_checkpoint(self, run_id: str) -> tuple[int, dict, int, int, str] | None:
        with psycopg.connect(self.dsn) as conn:
            row = conn.execute(
                """
                SELECT step_idx, state_json, tool_calls, tokens_spent, status
                FROM agent_runs
                WHERE run_id = %s
                ORDER BY step_idx DESC
                LIMIT 1;
                """,
                (run_id,),
            ).fetchone()
        if not row:
            return None
        return int(row[0]), dict(row[1]), int(row[2]), int(row[3]), str(row[4])

    def _save_checkpoint(
        self,
        run_id: str,
        step_idx: int,
        state: dict,
        tool_calls: int,
        tokens_spent: int,
        status: str,
    ) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(
                """
                INSERT INTO agent_runs (run_id, step_idx, state_json, tool_calls, tokens_spent, status)
                VALUES (%s, %s, %s::jsonb, %s, %s, %s)
                ON CONFLICT (run_id, step_idx) DO UPDATE
                  SET state_json = EXCLUDED.state_json,
                      status = EXCLUDED.status;
                """,
                (run_id, step_idx, json.dumps(state), tool_calls, tokens_spent, status),
            )

    def run_task(
        self,
        run_id: str,
        crash_after_step: int | None = None,
        inject_infinite_loop: bool = False,
    ) -> AgentRunResult:
        ckpt = self._load_latest_checkpoint(run_id)
        if ckpt:
            step_idx, state, tool_calls, tokens_spent, status = ckpt
            resumed_from = step_idx
            if status in ("completed", "loop_halted"):
                return AgentRunResult(
                    run_id, status, 0, resumed_from, step_idx, tool_calls, tokens_spent, state.get("answer", "")
                )
        else:
            step_idx = 0
            state = {"history": [], "last_sig": None, "answer": ""}
            tool_calls = 0
            tokens_spent = 0
            resumed_from = 0

        steps_this_session = 0
        plan = [
            ("rag_lookup", "Okta SSO MFA policy"),
            ("verify_acl", "user=eng"),
            ("check_status", "idp-primary"),
            ("synthesize", "final runbook steps"),
        ]

        while step_idx < self.max_steps:
            step_idx += 1
            steps_this_session += 1

            if inject_infinite_loop:
                # Flaky tool forces identical call repeatedly
                tool_name, args = ("retry_broken_api", "endpoint=/health")
                sig = f"{tool_name}:{args}"
                if state["last_sig"] == sig:
                    state["history"].append(f"step-{step_idx}: LOOP_DETECTED({sig}) -> halted")
                    state["answer"] = "Halted safely: repeated failing tool call detected."
                    self._save_checkpoint(run_id, step_idx, state, tool_calls, tokens_spent, "loop_halted")
                    return AgentRunResult(
                        run_id, "loop_halted", steps_this_session, resumed_from, step_idx, tool_calls, tokens_spent, state["answer"]
                    )
                state["last_sig"] = sig
            else:
                tool_name, args = plan[min(step_idx - 1, len(plan) - 1)]

            tool_calls += 1
            tokens_spent += 120
            state["history"].append(f"step-{step_idx}:{tool_name}({args})")

            done = (not inject_infinite_loop) and (step_idx >= len(plan))
            next_status = "completed" if done else "running"
            if done:
                state["answer"] = "Resolved SSO MFA reset cleanly in 4 checkpointed steps."

            self._save_checkpoint(run_id, step_idx, state, tool_calls, tokens_spent, next_status)

            if crash_after_step is not None and step_idx == crash_after_step:
                raise RuntimeError(f"Simulated worker crash after persisting step {step_idx}")

            if done:
                return AgentRunResult(
                    run_id, "completed", steps_this_session, resumed_from, step_idx, tool_calls, tokens_spent, state["answer"]
                )

        return AgentRunResult(
            run_id, "max_steps_reached", steps_this_session, resumed_from, step_idx, tool_calls, tokens_spent, state.get("answer", "")
        )
