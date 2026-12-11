import json
import urllib.error
import urllib.request

import pytest

from aigc_gateway.rate_limiter import DualDimensionRateLimiter
from aigc_gateway.router import AIInferenceGateway, ModelProvider, ProviderSpec
from aigc_gateway.server import GatewayHTTPServer


def request(server, payload):
    req = urllib.request.Request(f"http://127.0.0.1:{server.port}/v1/chat/completions",
        data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"})
    try:
        response = urllib.request.urlopen(req, timeout=5)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return response.status, dict(response.headers), response.read().decode()


@pytest.mark.parametrize("stream", [False, True])
def test_http_impossible_token_budget_is_non_retryable_400(stream):
    p = ModelProvider(ProviderSpec("sim", "sim", "fast", base_latency_ms=1))
    gw = AIInferenceGateway([p], rate_limiter=DualDimensionRateLimiter(tpm_limit=200))
    server = GatewayHTTPServer(gateway=gw)
    server.start_background()
    try:
        status, headers, body = request(server, {"prompt": "x", "stream": stream, "max_tokens": 1000})
        assert status == 400
        assert "Retry-After" not in headers
        assert p.total_calls == 0
        assert "capacity" in body
    finally:
        server.shutdown()


@pytest.mark.parametrize("stream", [False, True])
def test_http_retryable_rate_limit_has_integer_retry_after(stream):
    gw = AIInferenceGateway([ModelProvider(ProviderSpec("sim", "sim", "fast", base_latency_ms=1))],
        rate_limiter=DualDimensionRateLimiter(rpm_limit=1, tpm_limit=50000))
    server = GatewayHTTPServer(gateway=gw)
    server.start_background()
    try:
        assert request(server, {"prompt": "x", "stream": stream})[0] == 200
        status, headers, body = request(server, {"prompt": "x", "stream": stream})
        assert status == 429
        assert int(headers["Retry-After"]) >= 1
        assert "rpm" in body
    finally:
        server.shutdown()


def test_model_extension_status_is_not_interpreted_as_http_error():
    class Provider(ModelProvider):
        async def stream_complete(self, prompt, **kwargs):
            yield {"choices": [{"delta": {"content": "正常文本"}}], "extension": {"status": 429}}
    server = GatewayHTTPServer(gateway=AIInferenceGateway([Provider(ProviderSpec("sim", "sim", "fast"))]))
    server.start_background()
    try:
        status, _, body = request(server, {"prompt": "x", "stream": True})
        assert status == 200
        assert "正常文本" in body and "[DONE]" in body
    finally:
        server.shutdown()


def test_post_frame_failure_has_error_metric_without_changing_http_status():
    class Provider(ModelProvider):
        async def stream_complete(self, prompt, **kwargs):
            yield {"choices": [{"delta": {"content": "partial"}}]}
            raise RuntimeError("private exception detail")
    server = GatewayHTTPServer(gateway=AIInferenceGateway([Provider(ProviderSpec("sim", "sim", "fast"))]))
    server.start_background()
    try:
        status, _, body = request(server, {"prompt": "x", "stream": True})
        assert status == 200
        assert "upstream_stream_interrupted" in body
        assert "private exception detail" not in body
        assert 'gateway_stream_errors_total{status="502"} 1' in server.metrics.export_prometheus_text()
    finally:
        server.shutdown()
