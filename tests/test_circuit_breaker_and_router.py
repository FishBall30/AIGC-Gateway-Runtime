import asyncio

from aigc_gateway.circuit_breaker import CircuitBreaker, CircuitState
from aigc_gateway.router import AIInferenceGateway, ModelProvider, ProviderSpec


class FakeClock:
    def __init__(self, t: float = 0.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t

    def advance(self, dt: float) -> None:
        self.t += dt


def test_circuit_breaker_three_state_lifecycle():
    clk = FakeClock()
    cb = CircuitBreaker(
        "upstream_a",
        window_size=6,
        min_calls=4,
        failure_rate_threshold=0.5,
        recovery_timeout_s=5.0,
        half_open_max_probes=2,
        clock=clk,
    )
    assert cb.state == CircuitState.CLOSED
    cb.record_success(20.0)
    cb.record_failure()
    cb.record_failure()
    cb.record_success(25.0)  # 2/4 = 50% failure -> trips OPEN
    assert cb.state == CircuitState.OPEN
    assert cb.allow_request() is False

    # After recovery timeout, enters HALF_OPEN and admits 2 probes
    clk.advance(5.1)
    assert cb.state == CircuitState.HALF_OPEN
    assert cb.allow_request() is True
    assert cb.allow_request() is True
    assert cb.allow_request() is False  # probe cap reached

    cb.record_success(15.0)
    cb.record_success(18.0)
    assert cb.state == CircuitState.CLOSED


def test_gateway_failover_and_sse_streaming():
    async def _run():
        bad_primary = ModelProvider(
            ProviderSpec("p1_dead", "doubao-pro", "pro", base_latency_ms=5.0, failure_rate=1.0), seed=1
        )
        good_backup = ModelProvider(
            ProviderSpec("p2_ok", "deepseek-pro", "pro", base_latency_ms=8.0, failure_rate=0.0), seed=2
        )
        gw = AIInferenceGateway([bad_primary, good_backup], enable_circuit_breaker=True)

        resp = await gw.chat_completions(
            tenant_id="t1", prompt="请规划一个复杂的多智能体分镜脚本", model="pro", use_cache=False
        )
        assert resp.ok is True
        assert resp.data["provider"] == "p2_ok"
        assert gw.failovers >= 1

        # Verify SSE streaming also fails over cleanly before first token
        frames = [f async for f in gw.stream_sse(tenant_id="t1", prompt="规划分镜", model="pro")]
        assert any("chunk_1" in f for f in frames)
        assert frames[-1].strip() == "data: [DONE]"

    asyncio.run(_run())
