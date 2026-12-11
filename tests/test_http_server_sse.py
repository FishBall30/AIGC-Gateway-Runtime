import json
import urllib.error
import urllib.request
import pytest

from aigc_gateway.server import GatewayHTTPServer


@pytest.mark.parametrize("path,payload", [
    ("/v1/aigc/dag", {"nodes": [{}]}),
    ("/v1/aigc/dag", {"nodes": "bad"}),
    ("/v1/aigc/dag", {"nodes": [{"node_id": "x", "lane": "llm", "depends_on": "bad"}]}),
    ("/v1/aigc/jobs", {"lane": [], "payload": {"x": 1}}),
    ("/v1/aigc/jobs", {"payload": [1]}),
    ("/v1/aigc/jobs", {"idempotency_key": {"bad": 1}}),
    ("/v1/chat/completions", {"prompt": "x", "stream": "false"}),
    ("/v1/chat/completions", {"messages": ["bad"]}),
])
def test_invalid_request_returns_400_without_disconnect(path, payload):
    srv = GatewayHTTPServer()
    srv.start_background()
    try:
        with pytest.raises(urllib.error.HTTPError) as caught:
            _post_json(f"http://127.0.0.1:{srv.port}{path}", payload)
        assert caught.value.code == 400
    finally:
        srv.shutdown()


def _post_json(url: str, payload: dict, headers: dict[str, str] | None = None):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, dict(resp.headers), resp.read().decode("utf-8")


def test_live_http_server_chat_sse_idempotency_dag_and_metrics():
    srv = GatewayHTTPServer(host="127.0.0.1", port=0)
    srv.start_background()
    base = f"http://{srv.host}:{srv.port}"
    try:
        # 1) Health check
        with urllib.request.urlopen(f"{base}/healthz", timeout=5) as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode())["status"] == "ok"

        # 2) Chat completions + semantic cache hit
        st1, hdr1, body1 = _post_json(
            f"{base}/v1/chat/completions",
            {"messages": [{"role": "user", "content": "帮我改写一条海边日落短视频文案"}]},
        )
        assert st1 == 200
        assert hdr1.get("X-Cache") == "MISS"

        st2, hdr2, _ = _post_json(
            f"{base}/v1/chat/completions",
            {"messages": [{"role": "user", "content": "帮我改写一条海边日落短视频文案"}]},
        )
        assert st2 == 200
        assert hdr2.get("X-Cache") == "EXACT"

        # 3) Real SSE streaming
        st_sse, hdr_sse, body_sse = _post_json(
            f"{base}/v1/chat/completions",
            {"prompt": "规划分镜", "stream": True},
        )
        assert st_sse == 200
        assert "text/event-stream" in hdr_sse.get("Content-Type", "")
        assert "data: [DONE]" in body_sse

        # 4) Async AIGC Job with Idempotency-Key + 409 Conflict
        st_j1, _, b_j1 = _post_json(
            f"{base}/v1/aigc/jobs",
            {"lane": "t2v", "payload": {"prompt": "sunset"}},
            headers={"Idempotency-Key": "http_idem_1"},
        )
        assert st_j1 == 202
        job_id = json.loads(b_j1)["job"]["job_id"]

        try:
            _post_json(
                f"{base}/v1/aigc/jobs",
                {"lane": "t2v", "payload": {"prompt": "DIFFERENT_BODY"}},
                headers={"Idempotency-Key": "http_idem_1"},
            )
            assert False, "Expected HTTP 409 Conflict"
        except urllib.error.HTTPError as err:
            assert err.code == 409

        # Poll job endpoint
        with urllib.request.urlopen(f"{base}/v1/aigc/jobs/{job_id}", timeout=5) as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode())["job_id"] == job_id

        # 5) DAG execution endpoint
        st_dag, _, b_dag = _post_json(
            f"{base}/v1/aigc/dag",
            {
                "nodes": [
                    {"node_id": "script", "lane": "llm"},
                    {"node_id": "v1", "lane": "t2v", "depends_on": ["script"]},
                    {"node_id": "vo", "lane": "tts", "depends_on": ["script"]},
                    {"node_id": "render", "lane": "render", "depends_on": ["v1", "vo"]},
                ]
            },
        )
        assert st_dag == 200
        dag_data = json.loads(b_dag)
        assert dag_data["wall_time_ms"] > 0

        # 6) Prometheus /metrics check
        with urllib.request.urlopen(f"{base}/metrics", timeout=5) as resp:
            metrics_text = resp.read().decode("utf-8")
            assert "gateway_requests_total" in metrics_text
            assert "aigc_dag_runs_total" in metrics_text
    finally:
        srv.shutdown()
