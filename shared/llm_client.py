"""Zero-dependency Groq API client with automatic offline deterministic fallback."""

from __future__ import annotations

import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass


@dataclass(frozen=True)
class LLMResponse:
    content: str
    model: str
    provider: str
    prompt_tokens: int
    completion_tokens: int
    latency_ms: float


class LLMClient:
    """Calls Groq's OpenAI-compatible API when GROQ_API_KEY is set, else deterministic mock."""

    GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"

    def __init__(
        self,
        api_key: str | None = None,
        model: str | None = None,
        timeout_s: float = 15.0,
    ) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("GROQ_API_KEY", "").strip()
        self.model = model or os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
        self.timeout_s = timeout_s

    @property
    def is_live_groq(self) -> bool:
        return bool(self.api_key)

    def chat(
        self,
        prompt: str,
        system_prompt: str = "You are a concise assistant.",
        temperature: float = 0.0,
        max_tokens: int = 256,
    ) -> LLMResponse:
        if not self.is_live_groq:
            return self._offline_mock(prompt, system_prompt, max_tokens)

        started = time.perf_counter()
        body = json.dumps(
            {
                "model": self.model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": prompt},
                ],
                "temperature": temperature,
                "max_tokens": max_tokens,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            self.GROQ_URL,
            data=body,
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as exc:
            raise RuntimeError(f"Groq API request failed: {exc}") from exc

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        usage = data.get("usage", {})
        content = data["choices"][0]["message"]["content"]
        return LLMResponse(
            content=content,
            model=data.get("model", self.model),
            provider="groq",
            prompt_tokens=int(usage.get("prompt_tokens", 0)),
            completion_tokens=int(usage.get("completion_tokens", 0)),
            latency_ms=round(elapsed_ms, 2),
        )

    def _offline_mock(self, prompt: str, system_prompt: str, max_tokens: int) -> LLMResponse:
        digest = hashlib.sha256(f"{system_prompt}:{prompt}".encode()).hexdigest()[:10]
        reply = f"[offline-mock:{digest}] Response for: {prompt[:80]}"
        prompt_tokens = max(1, len(prompt.split()))
        completion_tokens = min(max_tokens, max(1, len(reply.split())))
        return LLMResponse(
            content=reply,
            model="local-deterministic-mock",
            provider="mock",
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            latency_ms=1.0,
        )
