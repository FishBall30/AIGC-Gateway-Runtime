"""Two-tier Exact (SHA-256) + Semantic (Character/Word N-Gram Cosine) LRU/TTL Prompt Cache.

Reduces redundant LLM inference cost and P99 latency for high-frequency AIGC
templates (e.g. popular CapCut caption styles, boilerplate storyboard skeletons).
"""

from __future__ import annotations

import hashlib
import math
import re
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Any

_SPACE_RE = re.compile(r"\s+")
_TOKEN_RE = re.compile(r"[a-zA-Z0-9]+|[\u4e00-\u9fff]")


def _normalize(text: str) -> str:
    return _SPACE_RE.sub(" ", text.strip().lower())


def _embed_text(text: str) -> dict[str, float]:
    """Lightweight deterministic L2-normalized multilingual char+bigram vector."""
    norm = _normalize(text)
    toks = _TOKEN_RE.findall(norm)
    features = list(toks)
    # Add adjacent bigrams to capture phrasing semantics across CJK & English
    for i in range(len(toks) - 1):
        features.append(toks[i] + "_" + toks[i + 1])
    if not features:
        return {}
    counts = Counter(features)
    l2 = math.sqrt(sum(v * v for v in counts.values())) or 1.0
    return {k: v / l2 for k, v in counts.items()}


def _cosine(a: dict[str, float], b: dict[str, float]) -> float:
    if not a or not b:
        return 0.0
    if len(a) > len(b):
        a, b = b, a
    return sum(v * b.get(k, 0.0) for k, v in a.items())


@dataclass
class CacheEntry:
    exact_key: str
    namespace: str
    prompt: str
    vector: dict[str, float]
    response: dict[str, Any]
    expires_at: float
    saved_tokens_per_hit: int


@dataclass
class CacheLookupResult:
    hit: bool
    tier: str  # miss | exact | semantic
    similarity: float
    response: dict[str, Any] | None = None


class TwoTierSemanticCache:
    """Thread-safe LRU+TTL cache supporting exact SHA-256 and semantic cosine lookup."""

    def __init__(
        self,
        *,
        max_entries: int = 512,
        ttl_seconds: float = 300.0,
        semantic_threshold: float = 0.84,
        clock=time.monotonic,
    ) -> None:
        self.max_entries = max(1, max_entries)
        self.ttl_seconds = max(1.0, ttl_seconds)
        self.semantic_threshold = semantic_threshold
        self._clock = clock
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, CacheEntry] = OrderedDict()

        # Telemetry
        self.lookups = 0
        self.exact_hits = 0
        self.semantic_hits = 0
        self.misses = 0
        self.tokens_saved = 0

    @staticmethod
    def _exact_key(namespace: str, prompt: str) -> str:
        raw = f"{namespace}::{_normalize(prompt)}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    def _evict_expired(self, now: float) -> None:
        expired = [k for k, entry in self._entries.items() if entry.expires_at <= now]
        for k in expired:
            del self._entries[k]

    def get(self, namespace: str, prompt: str, *, allow_semantic: bool = True) -> CacheLookupResult:
        with self._lock:
            now = self._clock()
            self._evict_expired(now)
            self.lookups += 1

            ekey = self._exact_key(namespace, prompt)
            if ekey in self._entries:
                entry = self._entries[ekey]
                self._entries.move_to_end(ekey)
                self.exact_hits += 1
                self.tokens_saved += entry.saved_tokens_per_hit
                return CacheLookupResult(hit=True, tier="exact", similarity=1.0, response=dict(entry.response))

            if allow_semantic:
                q_vec = _embed_text(prompt)
                best_sim = 0.0
                best_key: str | None = None
                for key, entry in self._entries.items():
                    if entry.namespace != namespace:
                        continue
                    sim = _cosine(q_vec, entry.vector)
                    if sim > best_sim:
                        best_sim = sim
                        best_key = key
                if best_key is not None and best_sim >= self.semantic_threshold:
                    entry = self._entries[best_key]
                    self._entries.move_to_end(best_key)
                    self.semantic_hits += 1
                    self.tokens_saved += entry.saved_tokens_per_hit
                    return CacheLookupResult(
                        hit=True,
                        tier="semantic",
                        similarity=round(best_sim, 4),
                        response=dict(entry.response),
                    )

            self.misses += 1
            return CacheLookupResult(hit=False, tier="miss", similarity=0.0, response=None)

    def put(
        self,
        namespace: str,
        prompt: str,
        response: dict[str, Any],
        *,
        tokens_per_hit: int = 250,
    ) -> None:
        with self._lock:
            now = self._clock()
            self._evict_expired(now)
            ekey = self._exact_key(namespace, prompt)
            self._entries[ekey] = CacheEntry(
                exact_key=ekey,
                namespace=namespace,
                prompt=prompt,
                vector=_embed_text(prompt),
                response=dict(response),
                expires_at=now + self.ttl_seconds,
                saved_tokens_per_hit=max(1, int(tokens_per_hit)),
            )
            self._entries.move_to_end(ekey)
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            hits = self.exact_hits + self.semantic_hits
            return {
                "size": len(self._entries),
                "lookups": self.lookups,
                "exact_hits": self.exact_hits,
                "semantic_hits": self.semantic_hits,
                "misses": self.misses,
                "hit_rate": round(hits / max(1, self.lookups), 4),
                "tokens_saved": self.tokens_saved,
            }
