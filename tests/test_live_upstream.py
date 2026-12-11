import asyncio
import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from aigc_gateway.router import AIInferenceGateway, LiveOpenAIProxyProvider, ModelProvider, ProviderSpec
from aigc_gateway.server import GatewayHTTPServer


@pytest.fixture
def upstream():
    state = {"requests": [], "release": threading.Event(), "mode": "normal"}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            state["requests"].append(body)
            assert self.headers["Authorization"] == "Bearer local-fixture-key"
            if state["mode"] == "fail":
                self.send_error(503)
                return
            if body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                chunk = {"choices": [{"index": 0, "delta": {"content": "首块"}}]}
                self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
                self.wfile.flush()
                if state["mode"] == "partial":
                    return
                if not state["release"].wait(3):
                    return
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
                return
            out = {"model": body["model"], "choices": [{"message": {"role": "assistant", "content": "{\"shots\": []}"}}], "usage": {"total_tokens": 20}}
            raw = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state["base"] = f"http://127.0.0.1:{server.server_port}/v1"
    try:
        yield state
    finally:
        state["release"].set()
        server.shutdown()
        server.server_close()
        thread.join()


def provider(upstream):
    return LiveOpenAIProxyProvider(ProviderSpec("live", "fixture-model", "pro", base_latency_ms=1), base_url=upstream["base"], api_key="local-fixture-key")


def test_live_proxy_preserves_messages_and_structured_options(upstream):
    p = provider(upstream)
    options = {"messages": [{"role": "system", "content": "Return JSON"}, {"role": "user", "content": "Plan"}], "temperature": 0.1, "response_format": {"type": "json_object"}, "max_tokens": 500}
    result = asyncio.run(p.complete("Plan", request_options=options))
    assert result["choices"][0]["message"]["content"] == '{"shots": []}'
    assert result["usage"]["total_tokens"] == 20
    assert result["cost_usd"] is None
    assert all(upstream["requests"][0][key] == value for key, value in options.items())
    assert upstream["requests"][0]["model"] == "fixture-model"


def test_http_sse_first_frame_arrives_before_upstream_done(upstream):
    srv = GatewayHTTPServer(gateway=AIInferenceGateway([provider(upstream)]))
    srv.start_background()
    req = urllib.request.Request(f"http://127.0.0.1:{srv.port}/v1/chat/completions", data=json.dumps({"messages": [{"role": "user", "content": "Plan"}], "stream": True}).encode(), headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            first = response.readline().decode()
            assert "choices" in first
            assert not upstream["release"].is_set()
            upstream["release"].set()
            assert "[DONE]" in response.read().decode()
    finally:
        upstream["release"].set()
        srv.shutdown()


def test_stream_error_after_first_frame_never_fails_over(upstream):
    upstream["mode"] = "partial"
    live = provider(upstream)
    backup = ModelProvider(ProviderSpec("backup", "backup", "pro", base_latency_ms=100))
    gateway = AIInferenceGateway([live, backup])
    async def run():
        return [frame async for frame in gateway.stream_sse(tenant_id="x", prompt="Plan")]
    frames = asyncio.run(run())
    assert "choices" in frames[0]
    assert any("upstream_stream_interrupted" in frame for frame in frames)
    assert backup.total_calls == 0


def test_stream_fails_over_before_first_frame_and_sanitizes_error(upstream):
    upstream["mode"] = "fail"
    live = provider(upstream)
    backup = ModelProvider(ProviderSpec("backup", "backup", "pro", base_latency_ms=10))
    gateway = AIInferenceGateway([live, backup])
    async def run():
        return [frame async for frame in gateway.stream_sse(tenant_id="x", prompt="Plan")]
    frames = asyncio.run(run())
    assert backup.total_calls == 1
    assert all("local-fixture-key" not in frame for frame in frames)
    assert live.ewma_latency_ms > 1


def test_cache_isolates_tenant_and_message_history():
    p = ModelProvider(ProviderSpec("sim", "sim", "fast", base_latency_ms=1))
    gateway = AIInferenceGateway([p])
    async def run():
        for tenant, system in [("alice", "A"), ("bob", "A"), ("alice", "B"), ("alice", "B")]:
            await gateway.chat_completions(tenant_id=tenant, prompt="same", request_options={"messages": [{"role": "system", "content": system}, {"role": "user", "content": "same"}]})
    asyncio.run(run())
    assert p.total_calls == 3
    assert gateway.cache.stats()["exact_hits"] == 1


def test_ewma_penalizes_consecutive_failures():
    p = ModelProvider(ProviderSpec("bad", "bad", "fast", base_latency_ms=1, failure_rate=1))
    async def run():
        values = [p.ewma_latency_ms]
        for _ in range(3):
            with pytest.raises(RuntimeError):
                await p.complete("test")
            values.append(p.ewma_latency_ms)
        assert all(b > a for a, b in zip(values, values[1:]))
    asyncio.run(run())


def test_live_remote_http_and_credentials_in_url_rejected():
    for url in ("http://example.com/v1", "https://user:password@example.com/v1", "https://example.com/v1?key=secret"):
        with pytest.raises(ValueError):
            LiveOpenAIProxyProvider(ProviderSpec("x", "x", "pro"), base_url=url, api_key="local-fixture-key")
