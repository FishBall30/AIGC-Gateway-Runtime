"""Three-state Circuit Breaker (CLOSED / OPEN / HALF_OPEN) for AI Provider resilience.

Protects the AI Inference Gateway from cascading failures when an upstream LLM or
AIGC provider suffers elevated error rates or severe tail-latency spikes.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from enum import Enum


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass
class CircuitSnapshot:
    name: str
    state: str
    failure_rate: float
    slow_call_rate: float
    window_size: int
    open_trips: int


class CircuitBreaker:
    """Sliding-window failure-rate & slow-call circuit breaker."""

    def __init__(
        self,
        name: str,
        *,
        window_size: int = 20,
        min_calls: int = 5,
        failure_rate_threshold: float = 0.5,
        slow_call_threshold_ms: float = 1500.0,
        slow_call_rate_threshold: float = 0.6,
        recovery_timeout_s: float = 1.0,
        half_open_max_probes: int = 2,
        clock=time.monotonic,
    ) -> None:
        self.name = name
        self.window_size = max(1, window_size)
        self.min_calls = max(1, min_calls)
        self.failure_rate_threshold = failure_rate_threshold
        self.slow_call_threshold_ms = slow_call_threshold_ms
        self.slow_call_rate_threshold = slow_call_rate_threshold
        self.recovery_timeout_s = recovery_timeout_s
        self.half_open_max_probes = max(1, half_open_max_probes)
        self._clock = clock

        self._lock = threading.Lock()
        self._state = CircuitState.CLOSED
        self._opened_at: float = 0.0
        self._half_open_in_flight: int = 0
        self._half_open_successes: int = 0
        self._outcomes: deque[tuple[bool, bool]] = deque(maxlen=self.window_size)  # (failed, slow)
        self.open_trips: int = 0

    @property
    def state(self) -> CircuitState:
        with self._lock:
            self._maybe_transition_to_half_open(self._clock())
            return self._state

    def _maybe_transition_to_half_open(self, now: float) -> None:
        if self._state == CircuitState.OPEN and (now - self._opened_at) >= self.recovery_timeout_s:
            self._state = CircuitState.HALF_OPEN
            self._half_open_in_flight = 0
            self._half_open_successes = 0

    def allow_request(self) -> bool:
        with self._lock:
            now = self._clock()
            self._maybe_transition_to_half_open(now)
            if self._state == CircuitState.CLOSED:
                return True
            if self._state == CircuitState.OPEN:
                return False
            # HALF_OPEN: admit limited probe requests
            if self._half_open_in_flight < self.half_open_max_probes:
                self._half_open_in_flight += 1
                return True
            return False

    def record_success(self, latency_ms: float) -> None:
        is_slow = latency_ms >= self.slow_call_threshold_ms
        with self._lock:
            now = self._clock()
            if self._state == CircuitState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                if is_slow:
                    self._trip_open(now)
                else:
                    self._half_open_successes += 1
                    if self._half_open_successes >= self.half_open_max_probes:
                        self._state = CircuitState.CLOSED
                        self._outcomes.clear()
                return

            self._outcomes.append((False, is_slow))
            self._evaluate_closed(now)

    def record_failure(self) -> None:
        with self._lock:
            now = self._clock()
            if self._state == CircuitState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                self._trip_open(now)
                return

            self._outcomes.append((True, False))
            self._evaluate_closed(now)

    def _evaluate_closed(self, now: float) -> None:
        if len(self._outcomes) < self.min_calls:
            return
        n = len(self._outcomes)
        fail_rate = sum(1 for f, _ in self._outcomes if f) / n
        slow_rate = sum(1 for _, s in self._outcomes if s) / n
        if fail_rate >= self.failure_rate_threshold or slow_rate >= self.slow_call_rate_threshold:
            self._trip_open(now)

    def _trip_open(self, now: float) -> None:
        self._state = CircuitState.OPEN
        self._opened_at = now
        self._half_open_in_flight = 0
        self._half_open_successes = 0
        self.open_trips += 1

    def snapshot(self) -> CircuitSnapshot:
        with self._lock:
            self._maybe_transition_to_half_open(self._clock())
            n = len(self._outcomes)
            fail_rate = sum(1 for f, _ in self._outcomes if f) / n if n else 0.0
            slow_rate = sum(1 for _, s in self._outcomes if s) / n if n else 0.0
            return CircuitSnapshot(
                name=self.name,
                state=self._state.value,
                failure_rate=round(fail_rate, 3),
                slow_call_rate=round(slow_rate, 3),
                window_size=n,
                open_trips=self.open_trips,
            )
