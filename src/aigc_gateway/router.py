"""Multi-Model Smart Router, Provider Abstraction, and SSE Streaming Gateway Engine.

Supports:
- Complexity-tiered cost routing (fast/cheap model for simple rewrites, pro model for long-horizon planning)
- EWMA latency-aware selection + automatic Failover across primary/backup providers
- Per-provider CircuitBreaker protection
- Dual-dimension RPM/TPM admission control + Two-tier Exact/Semantic Caching
- Streaming SSE token generation with real TTFT (Time-To-First-Token) & TPOT tracking
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import math
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

from .circuit_breaker import CircuitBreaker
from .rate_limiter import DualDimensionRateLimiter
from .semantic_cache import TwoTierSemanticCache


@dataclass
class ProviderSpec:
    name: str
    model: str
    tier: str  # fast | pro
    base_latency_ms: float = 25.0
    cost_per_1k_tokens: float = 0.002
    weight: float = 1.0
    # Chaos injection knobs for reproducible failover benchmarks
    failure_rate: float = 0.0
    extra_spike_latency_ms: float = 0.0


class ModelProvider:
    """Async model backend supporting simulated chaos or live OpenAI-compatible HTTP upstream."""

    def __init__(self, spec: ProviderSpec, *, seed: int = 42) -> None:
        self.spec = spec
        self._rng = random.Random(seed)
        self.ewma_latency_ms: float = spec.base_latency_ms
        self.total_calls: int = 0
        self.failed_calls: int = 0

    def update_ewma(self, observed_ms: float, alpha: float = 0.3) -> None:
        self.ewma_latency_ms = alpha * observed_ms + (1.0 - alpha) * self.ewma_latency_ms

    def record_failure_latency(self, observed_ms: float) -> None:
        """A fast error must never improve a previously slow provider's rank.

        Failures approach a penalty floor; successful observations may lower EWMA
        again. This is a routing score, not a measurement of successful latency.
        """
        penalty = max(self.ewma_latency_ms, self.spec.base_latency_ms * 8, observed_ms)
        self.update_ewma(penalty)

    async def complete(self, prompt: str, *, max_tokens: int = 128, request_options: dict | None = None) -> dict[str, Any]:
        self.total_calls += 1
        t0 = time.perf_counter()
        delay_ms = self.spec.base_latency_ms + self.spec.extra_spike_latency_ms + self._rng.uniform(0, 6.0)
        await asyncio.sleep(delay_ms / 1000.0)
        if self.spec.failure_rate > 0 and self._rng.random() < self.spec.failure_rate:
            self.failed_calls += 1
            self.record_failure_latency(delay_ms)
            raise RuntimeError(f"Provider '{self.spec.name}' upstream 503 overloaded")

        latency_ms = (time.perf_counter() - t0) * 1000.0
        self.update_ewma(latency_ms)
        prompt_tokens = max(8, len(prompt) // 2)
        completion_tokens = min(max_tokens, 48)
        total_tokens = prompt_tokens + completion_tokens
        cost = round((total_tokens / 1000.0) * self.spec.cost_per_1k_tokens, 6)
        return {
            "provider": self.spec.name,
            "model": self.spec.model,
            "tier": self.spec.tier,
            "content": f"[{self.spec.model}] Creative response for: {prompt[:64]}",
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": total_tokens,
            },
            "cost_usd": cost,
            "latency_ms": round(latency_ms, 2),
        }

    async def stream_complete(self, prompt: str, *, chunks: int = 6, request_options: dict | None = None) -> AsyncIterator[dict[str, Any]]:
        """Yields incremental SSE-ready deltas with real TTFT/TPOT timestamps."""
        self.total_calls += 1
        t0 = time.perf_counter()
        ttft_delay = (self.spec.base_latency_ms * 0.4 + self.spec.extra_spike_latency_ms) / 1000.0
        await asyncio.sleep(ttft_delay)
        if self.spec.failure_rate > 0 and self._rng.random() < self.spec.failure_rate:
            self.failed_calls += 1
            self.record_failure_latency(ttft_delay * 1000)
            raise RuntimeError(f"Provider '{self.spec.name}' stream handshake 503")

        tokens = [f"chunk_{i} " for i in range(1, chunks + 1)]
        first_token_ms: float | None = None
        for idx, tok in enumerate(tokens):
            if idx > 0:
                await asyncio.sleep(0.004)
            now_ms = (time.perf_counter() - t0) * 1000.0
            if first_token_ms is None:
                first_token_ms = now_ms
            yield {
                "provider": self.spec.name,
                "model": self.spec.model,
                "delta": tok,
                "chunk_index": idx,
                "ttft_ms": round(first_token_ms, 2),
                "elapsed_ms": round(now_ms, 2),
                "done": idx == len(tokens) - 1,
            }
        self.update_ewma((time.perf_counter() - t0) * 1000.0)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Upstream redirect rejected")


def _usage_total(value: Any) -> int | None:
    """Absent/null usage is unknown; invalid reported usage must not earn refunds."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValueError("Invalid usage object")
    total = value.get("total_tokens")
    if total is not None and (type(total) is not int or total < 0):
        raise ValueError("Invalid usage.total_tokens")
    return total


def _validate_stream_event(value: Any) -> bool:
    if not isinstance(value, dict) or "error" in value or not isinstance(value.get("choices"), list):
        raise ValueError("Invalid upstream SSE event")
    _usage_total(value.get("usage"))
    choices = value["choices"]
    if not choices and not isinstance(value.get("usage"), dict):
        raise ValueError("Empty event without usage")
    for choice in choices:
        if not isinstance(choice, dict) or not isinstance(choice.get("delta"), dict):
            raise ValueError("Invalid stream choice")
        delta = choice["delta"]
        if delta.get("content") is not None and not isinstance(delta["content"], str):
            raise ValueError("Only text stream content is supported")
        if "tool_calls" in delta or "function_call" in delta:
            raise ValueError("Tool calls are outside this text proxy's contract")
    return bool(choices)


class LiveOpenAIProxyProvider(ModelProvider):
    """Text Chat Completions adapter; credentials never enter errors or results.

    urllib socket operations run outside the event loop. Read-ahead is one SSE line;
    socket timeouts and size limits bound slow or malformed upstreams. This is not
    a general OpenAI API proxy (images, audio and tool calls are out of scope).
    """

    def __init__(self, spec: ProviderSpec, *, base_url: str, api_key: str,
                 timeout_s: float = 15.0) -> None:
        super().__init__(spec)
        url = urllib.parse.urlsplit(base_url)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password or url.query or url.fragment:
            raise ValueError("base_url must be an HTTP(S) endpoint without credentials/query")
        if url.scheme == "http" and url.hostname not in {"127.0.0.1", "localhost", "::1"}:
            raise ValueError("Remote upstream requires HTTPS")
        if not api_key or timeout_s <= 0:
            raise ValueError("api_key and positive timeout_s are required")
        self.base_url = base_url.rstrip("/")
        self._api_key = api_key
        self.timeout_s = timeout_s
        self._opener = urllib.request.build_opener(_NoRedirect())

    def _open(self, prompt: str, stream: bool, max_tokens: int, request_options: dict | None):
        opts = request_options or {}
        payload = {k: opts[k] for k in ("messages", "temperature", "top_p", "response_format", "max_tokens", "max_completion_tokens", "stop", "seed") if k in opts}
        payload.setdefault("messages", [{"role": "user", "content": prompt}])
        if "max_tokens" not in payload and "max_completion_tokens" not in payload:
            payload["max_tokens"] = max_tokens
        payload.update(model=self.spec.model, stream=stream)
        if stream:
            payload["stream_options"] = {"include_usage": True}
        req = urllib.request.Request(self.base_url + "/chat/completions",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + self._api_key}, method="POST")
        try:
            return self._opener.open(req, timeout=self.timeout_s)
        except urllib.error.HTTPError as exc:
            code = exc.code
            exc.close()
            raise RuntimeError(f"Upstream HTTP {code}") from None
        except (urllib.error.URLError, TimeoutError, OSError):
            raise RuntimeError("Upstream connection failed or timed out") from None

    async def complete(self, prompt: str, *, max_tokens: int = 128, request_options: dict | None = None):
        self.total_calls += 1
        started = time.perf_counter()
        def read():
            with self._open(prompt, False, max_tokens, request_options) as response:
                raw = response.read(4 * 1024 * 1024 + 1)
                if len(raw) > 4 * 1024 * 1024:
                    raise ValueError("Upstream response exceeds size limit")
                value = json.loads(raw)
                content = value["choices"][0]["message"]["content"]
                if not isinstance(content, str):
                    raise ValueError("Upstream must return text content")
                _usage_total(value.get("usage"))
                return value, content
        try:
            value, content = await asyncio.to_thread(read)
        except Exception:
            self.failed_calls += 1
            self.record_failure_latency((time.perf_counter() - started) * 1000)
            raise RuntimeError("Upstream completion failed") from None
        elapsed = (time.perf_counter() - started) * 1000
        self.update_ewma(elapsed)
        value.update(provider=self.spec.name, tier=self.spec.tier, content=content, latency_ms=round(elapsed, 2), cost_usd=None)
        # Missing usage stays unknown; do not invent billing or refund tokens.
        value.setdefault("usage", {})
        return value

    async def stream_complete(self, prompt: str, *, chunks: int = 6, request_options: dict | None = None):
        self.total_calls += 1
        started = time.perf_counter()
        response = None
        try:
            response = await asyncio.to_thread(self._open, prompt, True, 128, request_options)
            if "text/event-stream" not in response.headers.get("Content-Type", ""):
                raise ValueError("Expected SSE response")
            data_lines = []
            consumed = 0
            saw_choice = False
            while True:
                line = await asyncio.to_thread(response.readline, 65537)
                consumed += len(line)
                if len(line) > 65536 or consumed > 4 * 1024 * 1024:
                    raise ValueError("SSE exceeds size limit")
                if not line:
                    raise ValueError("SSE ended without DONE")
                text = line.decode("utf-8").rstrip("\r\n")
                if text.startswith("data:"):
                    data_lines.append(text[5:].lstrip(" "))
                elif not text and data_lines:
                    data = "\n".join(data_lines)
                    data_lines.clear()
                    if data == "[DONE]":
                        if not saw_choice:
                            raise ValueError("Upstream completed without any choice")
                        self.update_ewma((time.perf_counter() - started) * 1000)
                        return
                    value = json.loads(data)
                    saw_choice = _validate_stream_event(value) or saw_choice
                    yield value
        except Exception:
            self.failed_calls += 1
            self.record_failure_latency((time.perf_counter() - started) * 1000)
            raise RuntimeError("Upstream stream failed") from None
        finally:
            if response is not None:
                await asyncio.to_thread(response.close)


OpenAICompatibleUpstreamProvider = LiveOpenAIProxyProvider


@dataclass
class GatewayResponse:
    ok: bool
    status_code: int
    data: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    error: str | None = None


class AIInferenceGateway:
    """Production-pattern AI Inference Gateway combining routing, rate limit, breaker, and cache."""

    def __init__(
        self,
        providers: list[ModelProvider],
        *,
        rate_limiter: DualDimensionRateLimiter | None = None,
        cache: TwoTierSemanticCache | None = None,
        enable_circuit_breaker: bool = True,
        breaker_failure_threshold: float = 0.4,
        breaker_slow_ms: float = 120.0,
        breaker_recovery_s: float = 0.5,
    ) -> None:
        self.providers = providers
        self.rate_limiter = rate_limiter or DualDimensionRateLimiter(rpm_limit=600, tpm_limit=500_000)
        self.cache = cache or TwoTierSemanticCache()
        self.enable_circuit_breaker = enable_circuit_breaker
        self.breakers: dict[str, CircuitBreaker] = {
            p.spec.name: CircuitBreaker(
                p.spec.name,
                window_size=12,
                min_calls=4,
                failure_rate_threshold=breaker_failure_threshold,
                slow_call_threshold_ms=breaker_slow_ms,
                slow_call_rate_threshold=0.6,
                recovery_timeout_s=breaker_recovery_s,
                half_open_max_probes=2,
            )
            for p in providers
        }
        self.total_requests = 0
        self.failovers = 0
        self.rate_limited_count = 0

    @staticmethod
    def estimate_tokens(prompt: str, options: dict | None = None) -> int:
        options = options or {}
        text = json.dumps(options.get("messages", [{"content": prompt}]), ensure_ascii=False)
        # Conservative byte budget, not a model tokenizer. Unknown usage is not refunded.
        return len(text.encode("utf-8")) + int(options.get("max_completion_tokens", options.get("max_tokens", 128)))

    @staticmethod
    def classify_tier(prompt: str, requested_model: str = "auto") -> str:
        """Routes short caption/rewrite prompts to fast tier; long multi-shot planning to pro tier."""
        if requested_model in {"fast", "pro"}:
            return requested_model
        if len(prompt) >= 90 or any(k in prompt.lower() for k in ("分镜", "规划", "多智能体", "plan", "architecture", "timeline")):
            return "pro"
        return "fast"

    def _select_candidates(self, tier: str) -> list[ModelProvider]:
        primary = [p for p in self.providers if p.spec.tier == tier]
        fallback = [p for p in self.providers if p.spec.tier != tier]
        # Latency-aware ordering within same tier
        primary.sort(key=lambda p: p.ewma_latency_ms)
        fallback.sort(key=lambda p: p.ewma_latency_ms)
        return primary + fallback

    async def chat_completions(
        self,
        *,
        tenant_id: str,
        prompt: str,
        model: str = "auto",
        use_cache: bool = True,
        estimated_tokens: int | None = None,
        request_options: dict | None = None,
    ) -> GatewayResponse:
        self.total_requests += 1
        est_tok = estimated_tokens if estimated_tokens is not None else self.estimate_tokens(prompt, request_options)
        tier = self.classify_tier(prompt, model)
        namespace = json.dumps([tenant_id, tier, model], ensure_ascii=False)
        strict_cache = bool(request_options) or any(isinstance(p, LiveOpenAIProxyProvider) for p in self.providers)
        if strict_cache:
            # Include exact prompt bytes too: normalization must not merge US/us
            # or whitespace-sensitive requests with otherwise identical options.
            namespace += hashlib.sha256(json.dumps([prompt, request_options], sort_keys=True, ensure_ascii=False).encode()).hexdigest()

        # 1) Dual-dimension RPM + TPM admission control
        rl = self.rate_limiter.allow(f"{tenant_id}:{tier}", estimated_tokens=est_tok)
        if not rl.allowed:
            self.rate_limited_count += 1
            if rl.reason == "request_exceeds_capacity":
                return GatewayResponse(ok=False, status_code=400, error="Estimated tokens exceed bucket capacity; reduce the request", headers={"X-RateLimit-Reason": rl.reason})
            return GatewayResponse(
                ok=False,
                status_code=429,
                headers={"Retry-After": str(max(1, math.ceil(rl.retry_after_s))), "X-RateLimit-Reason": rl.reason},
                error=f"Rate limited ({rl.reason}), retry after {rl.retry_after_s}s",
            )

        # 2) Exact + Semantic Cache lookup
        if use_cache:
            cached = self.cache.get(namespace, prompt, allow_semantic=not strict_cache)
            if cached.hit and cached.response is not None:
                self.rate_limiter.refund_tokens(f"{tenant_id}:{tier}", est_tok)
                resp_data = copy.deepcopy(cached.response)
                resp_data["cache_hit"] = cached.tier
                resp_data["cache_similarity"] = cached.similarity
                return GatewayResponse(
                    ok=True,
                    status_code=200,
                    data=resp_data,
                    headers={"X-Cache": cached.tier.upper(), "X-Model-Tier": tier},
                )

        # 3) Provider selection + CircuitBreaker + Automatic Failover
        candidates = self._select_candidates(tier)
        errors: list[str] = []
        attempted = 0
        for provider in candidates:
            breaker = self.breakers[provider.spec.name]
            if self.enable_circuit_breaker and not breaker.allow_request():
                errors.append(f"{provider.spec.name}:circuit_open")
                continue

            if attempted > 0:
                self.failovers += 1
            attempted += 1

            t0 = time.perf_counter()
            try:
                result = await provider.complete(prompt, request_options=request_options)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                actual_tokens = _usage_total(result.get("usage"))
                if actual_tokens is not None and actual_tokens < est_tok:
                    self.rate_limiter.refund_tokens(f"{tenant_id}:{tier}", est_tok - actual_tokens)

                if use_cache:
                    self.cache.put(namespace, prompt, copy.deepcopy(result), tokens_per_hit=actual_tokens or est_tok)

                if self.enable_circuit_breaker:
                    breaker.record_success(elapsed_ms)

                result["cache_hit"] = "miss"
                return GatewayResponse(
                    ok=True,
                    status_code=200,
                    data=result,
                    headers={
                        "X-Cache": "MISS",
                        "X-Provider": provider.spec.name,
                        "X-Model-Tier": tier,
                    },
                )
            except Exception as exc:
                if self.enable_circuit_breaker:
                    breaker.record_failure()
                errors.append(f"{provider.spec.name}:{exc}")

        return GatewayResponse(
            ok=False,
            status_code=503,
            error=f"All providers failed for tier '{tier}': {'; '.join(errors)}",
        )

    async def stream_sse(
        self,
        *,
        tenant_id: str,
        prompt: str,
        model: str = "auto",
        request_options: dict | None = None,
    ) -> AsyncIterator[str]:
        """Yields standard `data: {...}\\n\\n` SSE frames with automatic failover before first token."""
        self.total_requests += 1
        tier = self.classify_tier(prompt, model)
        est_tok = self.estimate_tokens(prompt, request_options)
        rl = self.rate_limiter.allow(f"{tenant_id}:{tier}", estimated_tokens=est_tok)
        if not rl.allowed:
            self.rate_limited_count += 1
            status = 400 if rl.reason == "request_exceeds_capacity" else 429
            error = {"error": rl.reason, "status": status}
            if status == 429:
                error["retry_after_s"] = max(1, math.ceil(rl.retry_after_s))
            yield f"data: {json.dumps(error, ensure_ascii=False)}\n\n"
            yield "data: [DONE]\n\n"
            return

        attempted = 0
        for provider in self._select_candidates(tier):
            breaker = self.breakers[provider.spec.name]
            if self.enable_circuit_breaker and not breaker.allow_request():
                continue
            if attempted:
                self.failovers += 1
            attempted += 1
            t0 = time.perf_counter()
            emitted = False
            actual_tokens = None
            stream = provider.stream_complete(prompt, request_options=request_options)
            try:
                async for chunk in stream:
                    emitted = True
                    if isinstance(chunk.get("usage"), dict):
                        actual_tokens = _usage_total(chunk["usage"])
                    if "choices" not in chunk:
                        chunk = {**chunk, "object": "chat.completion.chunk", "choices": [{"index": 0, "delta": {"content": chunk.get("delta", "")}, "finish_reason": "stop" if chunk.get("done") else None}]}
                    yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
                if self.enable_circuit_breaker:
                    breaker.record_success((time.perf_counter() - t0) * 1000.0)
                if actual_tokens is not None and actual_tokens < est_tok:
                    self.rate_limiter.refund_tokens(f"{tenant_id}:{tier}", est_tok - actual_tokens)
                yield "data: [DONE]\n\n"
                return
            except Exception:
                if self.enable_circuit_breaker:
                    breaker.record_failure()
                if emitted:
                    yield 'data: {"error":"upstream_stream_interrupted","status":502}\n\n'
                    yield "data: [DONE]\n\n"
                    return
                continue
            finally:
                await stream.aclose()

        yield f"data: {json.dumps({'error': 'all_providers_unavailable', 'status': 503})}\n\n"
        yield "data: [DONE]\n\n"
