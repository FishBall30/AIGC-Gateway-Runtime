from aigc_gateway.rate_limiter import DualDimensionRateLimiter, SlidingWindowCounter
from aigc_gateway.semantic_cache import TwoTierSemanticCache
import pytest


class FakeClock:
    def __init__(self, t: float = 100.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


def test_dual_dimension_rpm_and_tpm_rate_limiter():
    clk = FakeClock()
    rl = DualDimensionRateLimiter(rpm_limit=3, tpm_limit=500, clock=clk)

    # First two calls consume 400 tokens -> allowed
    assert rl.allow("tenant_a", estimated_tokens=200).allowed is True
    assert rl.allow("tenant_a", estimated_tokens=200).allowed is True

    # Third call asks for 200 tokens -> exceeds TPM even though RPM still has 1 left
    d_tpm = rl.allow("tenant_a", estimated_tokens=200)
    assert d_tpm.allowed is False
    assert d_tpm.reason == "tpm_exceeded"
    assert d_tpm.retry_after_s > 0

    # Refund unused tokens -> third call now succeeds
    rl.refund_tokens("tenant_a", 150)
    assert rl.allow("tenant_a", estimated_tokens=200).allowed is True

    # Fourth call exceeds RPM
    d_rpm = rl.allow("tenant_a", estimated_tokens=10)
    assert d_rpm.allowed is False
    assert "rpm" in d_rpm.reason

    # Advance clock by 60s -> buckets fully refilled
    clk.advance(60.0)
    assert rl.allow("tenant_a", estimated_tokens=100).allowed is True


def test_sliding_window_counter():
    clk = FakeClock()
    sw = SlidingWindowCounter(max_requests=2, window_seconds=10.0, clock=clk)
    assert sw.allow("k1").allowed is True
    clk.advance(2.0)
    assert sw.allow("k1").allowed is True
    d = sw.allow("k1")
    assert d.allowed is False
    assert d.retry_after_s == 8.0
    clk.advance(8.1)
    assert sw.allow("k1").allowed is True


def test_impossible_token_cost_has_no_retry_delay_and_does_not_consume_rpm():
    limiter = DualDimensionRateLimiter(rpm_limit=1, tpm_limit=100)
    result = limiter.allow("tenant", estimated_tokens=101)
    assert not result.allowed
    assert result.reason == "request_exceeds_capacity"
    assert result.retry_after_s is None
    assert limiter.allow("tenant", estimated_tokens=100).allowed


@pytest.mark.parametrize("cost", [0, -1, True, 1.5, "10"])
def test_invalid_token_cost_rejected(cost):
    limiter = DualDimensionRateLimiter()
    with pytest.raises(ValueError, match="positive integer"):
        limiter.allow("tenant", estimated_tokens=cost)


def test_two_tier_exact_and_semantic_cache_with_lru_and_ttl():
    clk = FakeClock()
    cache = TwoTierSemanticCache(max_entries=2, ttl_seconds=30.0, semantic_threshold=0.80, clock=clk)
    cache.put("fast", "帮我把海边日落旅行素材剪成12秒治愈Vlog", {"content": "ok1"}, tokens_per_hit=120)

    # Exact hit (whitespace normalized)
    h1 = cache.get("fast", "  帮我把海边日落旅行素材剪成12秒治愈Vlog  ")
    assert h1.hit is True and h1.tier == "exact"

    # Semantic paraphrase hit
    h2 = cache.get("fast", "帮我把海边日落旅行素材剪成12秒治愈Vlog吧")
    assert h2.hit is True and h2.tier == "semantic" and h2.similarity >= 0.80

    # TTL expiration
    clk.advance(31.0)
    h3 = cache.get("fast", "帮我把海边日落旅行素材剪成12秒治愈Vlog")
    assert h3.hit is False and h3.tier == "miss"
