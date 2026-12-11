"""Dual-dimension Token Bucket (RPM + TPM) and Sliding Window Rate Limiter.

LLM & AIGC gateways cannot rely solely on QPS/RPM limiting: a single 32k-token
long-context planning request consumes ~100x more GPU KV-cache and prefill compute
than a 300-token caption rewrite. This module enforces atomic RPM + TPM admission
control per (tenant_id, model_tier) with accurate Retry-After calculation.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass


@dataclass
class RateLimitDecision:
    allowed: bool
    reason: str = "ok"
    retry_after_s: float | None = 0.0
    remaining_rpm: float = 0.0
    remaining_tpm: float = 0.0


class _TokenBucket:
    def __init__(self, capacity: float, refill_per_sec: float, now: float) -> None:
        self.capacity = max(1.0, float(capacity))
        self.refill_per_sec = max(1e-6, float(refill_per_sec))
        self.tokens = self.capacity
        self.last_refill = now

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self.last_refill)
        if elapsed > 0:
            self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_sec)
            self.last_refill = now

    def can_consume(self, cost: float, now: float) -> tuple[bool, float]:
        self._refill(now)
        if self.tokens >= cost:
            return True, 0.0
        deficit = cost - self.tokens
        return False, deficit / self.refill_per_sec

    def consume(self, cost: float, now: float) -> None:
        self._refill(now)
        self.tokens = max(0.0, self.tokens - cost)


class DualDimensionRateLimiter:
    """Thread-safe atomic RPM + TPM Token Bucket limiter per tenant/key."""

    def __init__(
        self,
        *,
        rpm_limit: int = 60,
        tpm_limit: int = 60_000,
        burst_factor: float = 1.0,
        clock=time.monotonic,
    ) -> None:
        self.rpm_limit = max(1, rpm_limit)
        self.tpm_limit = max(1, tpm_limit)
        self.burst_factor = max(1.0, burst_factor)
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[_TokenBucket, _TokenBucket]] = {}

    def _get_buckets(self, key: str, now: float) -> tuple[_TokenBucket, _TokenBucket]:
        pair = self._buckets.get(key)
        if pair is None:
            rpm_b = _TokenBucket(
                capacity=self.rpm_limit * self.burst_factor,
                refill_per_sec=self.rpm_limit / 60.0,
                now=now,
            )
            tpm_b = _TokenBucket(
                capacity=self.tpm_limit * self.burst_factor,
                refill_per_sec=self.tpm_limit / 60.0,
                now=now,
            )
            pair = (rpm_b, tpm_b)
            self._buckets[key] = pair
        return pair

    def allow(self, key: str, estimated_tokens: int = 100) -> RateLimitDecision:
        """Atomically checks and deducts 1 request and `estimated_tokens` tokens."""
        if type(estimated_tokens) is not int or estimated_tokens <= 0:
            raise ValueError("estimated_tokens must be a positive integer")
        cost_tokens = estimated_tokens
        with self._lock:
            now = self._clock()
            rpm_b, tpm_b = self._get_buckets(key, now)
            if cost_tokens > tpm_b.capacity:
                return RateLimitDecision(allowed=False, reason="request_exceeds_capacity", retry_after_s=None,
                                         remaining_rpm=rpm_b.tokens, remaining_tpm=tpm_b.tokens)

            ok_rpm, wait_rpm = rpm_b.can_consume(1.0, now)
            ok_tpm, wait_tpm = tpm_b.can_consume(float(cost_tokens), now)

            if not ok_rpm or not ok_tpm:
                reason = "rpm_exceeded" if not ok_rpm else "tpm_exceeded"
                if not ok_rpm and not ok_tpm:
                    reason = "rpm_and_tpm_exceeded"
                return RateLimitDecision(
                    allowed=False,
                    reason=reason,
                    retry_after_s=round(max(wait_rpm, wait_tpm), 3),
                    remaining_rpm=round(rpm_b.tokens, 2),
                    remaining_tpm=round(tpm_b.tokens, 2),
                )

            rpm_b.consume(1.0, now)
            tpm_b.consume(float(cost_tokens), now)
            return RateLimitDecision(
                allowed=True,
                reason="ok",
                retry_after_s=0.0,
                remaining_rpm=round(rpm_b.tokens, 2),
                remaining_tpm=round(tpm_b.tokens, 2),
            )

    def refund_tokens(self, key: str, unused_tokens: int) -> None:
        """Post-completion token reconciliation when actual tokens < estimated tokens."""
        if unused_tokens <= 0:
            return
        with self._lock:
            pair = self._buckets.get(key)
            if pair is not None:
                _, tpm_b = pair
                tpm_b.tokens = min(tpm_b.capacity, tpm_b.tokens + unused_tokens)


class SlidingWindowCounter:
    """Exact sliding-window request rate limiter for strict burst protection."""

    def __init__(self, max_requests: int, window_seconds: float, clock=time.monotonic) -> None:
        self.max_requests = max(1, max_requests)
        self.window_seconds = max(0.01, float(window_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._events: dict[str, deque[float]] = {}

    def allow(self, key: str) -> RateLimitDecision:
        with self._lock:
            now = self._clock()
            q = self._events.setdefault(key, deque())
            cutoff = now - self.window_seconds
            while q and q[0] <= cutoff:
                q.popleft()
            if len(q) >= self.max_requests:
                retry_after = max(0.0, (q[0] + self.window_seconds) - now)
                return RateLimitDecision(
                    allowed=False,
                    reason="sliding_window_exceeded",
                    retry_after_s=round(retry_after, 3),
                    remaining_rpm=0.0,
                )
            q.append(now)
            return RateLimitDecision(
                allowed=True,
                reason="ok",
                remaining_rpm=float(self.max_requests - len(q)),
            )
