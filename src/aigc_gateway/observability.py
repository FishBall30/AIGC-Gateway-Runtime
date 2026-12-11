"""Structured tracing and Prometheus-compatible metrics registry."""

from __future__ import annotations

import threading
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any


@dataclass
class SpanRecord:
    trace_id: str
    span_id: str
    operation: str
    duration_ms: float
    status: str = "ok"
    attributes: dict[str, Any] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)


class MetricsRegistry:
    """Lightweight thread-safe Prometheus text-exposition metrics registry."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._histograms: dict[str, list[float]] = defaultdict(list)
        self._spans: list[SpanRecord] = []

    def inc_counter(self, name: str, amount: float = 1.0, **labels: str) -> None:
        key = (name, tuple(sorted((k, str(v)) for k, v in labels.items())))
        with self._lock:
            self._counters[key] += amount

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        key = (name, tuple(sorted((k, str(v)) for k, v in labels.items())))
        with self._lock:
            self._gauges[key] = float(value)

    def observe_latency(self, name: str, value_ms: float) -> None:
        with self._lock:
            self._histograms[name].append(float(value_ms))

    def record_span(
        self,
        operation: str,
        duration_ms: float,
        *,
        trace_id: str | None = None,
        status: str = "ok",
        attributes: dict[str, Any] | None = None,
    ) -> SpanRecord:
        span = SpanRecord(
            trace_id=trace_id or uuid.uuid4().hex[:16],
            span_id=uuid.uuid4().hex[:8],
            operation=operation,
            duration_ms=round(duration_ms, 3),
            status=status,
            attributes=attributes or {},
        )
        with self._lock:
            self._spans.append(span)
            if len(self._spans) > 2000:
                self._spans = self._spans[-1000:]
        return span

    def latency_percentiles(self, name: str) -> dict[str, float]:
        with self._lock:
            vals = sorted(self._histograms.get(name, []))
        if not vals:
            return {"count": 0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0}

        def pct(p: float) -> float:
            idx = min(len(vals) - 1, int(len(vals) * p))
            return round(vals[idx], 2)

        return {
            "count": len(vals),
            "p50_ms": pct(0.50),
            "p95_ms": pct(0.95),
            "p99_ms": pct(0.99),
        }

    def export_prometheus_text(self) -> str:
        """Renders metrics in standard Prometheus text exposition format 0.0.4."""
        lines: list[str] = []
        with self._lock:
            for (name, labels), val in sorted(self._counters.items()):
                lbl = ",".join(f'{k}="{v}"' for k, v in labels)
                metric = f"{name}{{{lbl}}}" if lbl else name
                lines.append(f"{metric} {val}")
            for (name, labels), val in sorted(self._gauges.items()):
                lbl = ",".join(f'{k}="{v}"' for k, v in labels)
                metric = f"{name}{{{lbl}}}" if lbl else name
                lines.append(f"{metric} {val}")
            buckets = (10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0)
            for name, samples in sorted(self._histograms.items()):
                for b in buckets:
                    cnt = sum(1 for s in samples if s <= b)
                    lines.append(f'{name}_bucket{{le="{b}"}} {cnt}')
                lines.append(f'{name}_bucket{{le="+Inf"}} {len(samples)}')
                lines.append(f"{name}_sum {round(sum(samples), 3)}")
                lines.append(f"{name}_count {len(samples)}")
        return "\n".join(lines) + "\n"
