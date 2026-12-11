"""HTTP/1.1 Server with real SSE streaming, Idempotency-Key AIGC jobs, DAG API, and /metrics.

Uses Python stdlib `ThreadingHTTPServer` bridged to a dedicated background `asyncio`
event loop thread so the server is 100% dependency-free, cross-platform, and supports
concurrent SSE streaming + async AIGC task execution cleanly.
"""

from __future__ import annotations

import asyncio
import json
import concurrent.futures
import os
import threading
import time
import uuid
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .idempotency import IdempotencyConflictError, IdempotencyStore
from .observability import MetricsRegistry
from .router import AIInferenceGateway, LiveOpenAIProxyProvider, ModelProvider, ProviderSpec
from .task_runtime import AIGCJob, AIGCTaskRuntime, AsyncDAGScheduler, DAGCycleError, DAGNode


def _sse_error(frame: str | None) -> dict[str, Any]:
    """Only our top-level error envelope controls HTTP status, never model text."""
    if frame is None or not frame.startswith("data: "):
        return {}
    try:
        value = json.loads(frame[6:].strip())
    except ValueError:
        return {}
    if isinstance(value, dict) and "error" in value and "choices" not in value and type(value.get("status")) is int:
        return value
    return {}


def build_default_gateway_stack(*, live_upstream: bool = False) -> tuple[AIInferenceGateway, AIGCTaskRuntime, AsyncDAGScheduler, MetricsRegistry]:
    """Builds a ready-to-serve gateway + async AIGC runtime stack."""
    providers = [
        ModelProvider(ProviderSpec("doubao-fast-primary", "doubao-lite", "fast", base_latency_ms=14.0, cost_per_1k_tokens=0.0008), seed=1),
        ModelProvider(ProviderSpec("deepseek-fast-backup", "deepseek-chat", "fast", base_latency_ms=22.0, cost_per_1k_tokens=0.0010), seed=2),
        ModelProvider(ProviderSpec("doubao-pro-primary", "doubao-pro-32k", "pro", base_latency_ms=30.0, cost_per_1k_tokens=0.0040), seed=3),
        ModelProvider(ProviderSpec("openai-pro-backup", "gpt-4o-mini", "pro", base_latency_ms=36.0, cost_per_1k_tokens=0.0050), seed=4),
    ]
    if live_upstream:
        providers = [LiveOpenAIProxyProvider(
            ProviderSpec("configured-upstream", os.environ["OPENAI_MODEL"], "pro"),
            base_url=os.environ["OPENAI_BASE_URL"], api_key=os.environ["OPENAI_API_KEY"],
        )]
    gateway = AIInferenceGateway(providers)
    runtime = AIGCTaskRuntime(idempotency_store=IdempotencyStore(":memory:"))

    async def _sim_handler(delay_ms: float, kind: str, job: AIGCJob) -> dict[str, Any]:
        await asyncio.sleep(delay_ms / 1000.0)
        return {"job_id": job.job_id, "kind": kind, "artifact_uri": f"oss://aigc/{kind}/{job.job_id}.bin"}

    runtime.register_handler("llm", lambda j: _sim_handler(18.0, "llm", j))
    runtime.register_handler("tts", lambda j: _sim_handler(28.0, "tts", j))
    runtime.register_handler("i2v", lambda j: _sim_handler(65.0, "i2v", j))
    runtime.register_handler("t2v", lambda j: _sim_handler(80.0, "t2v", j))
    runtime.register_handler("render", lambda j: _sim_handler(35.0, "render", j))

    scheduler = AsyncDAGScheduler(runtime)
    metrics = MetricsRegistry()
    return gateway, runtime, scheduler, metrics


class GatewayHTTPServer:
    """Lifecycle-managed HTTP server wrapping AIInferenceGateway and AIGCTaskRuntime."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        gateway: AIInferenceGateway | None = None,
        runtime: AIGCTaskRuntime | None = None,
        scheduler: AsyncDAGScheduler | None = None,
        metrics: MetricsRegistry | None = None,
        live_upstream: bool = False,
    ) -> None:
        g, r, s, m = build_default_gateway_stack(live_upstream=live_upstream)
        self.gateway = gateway or g
        self.runtime = runtime or r
        self.scheduler = scheduler or (AsyncDAGScheduler(self.runtime) if runtime else s)
        self.metrics = metrics or m

        self._loop = asyncio.new_event_loop()
        self._loop_thread = threading.Thread(target=self._run_loop, daemon=True)
        self._loop_thread.start()

        class _HTTPServer(ThreadingHTTPServer):
            request_queue_size = 256
            daemon_threads = True
        self._httpd = _HTTPServer((host, port), self._make_handler())
        self.host, self.port = self._httpd.server_address
        self._server_thread: threading.Thread | None = None

    def _run_loop(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._loop.run_forever()

    def _run_coro(self, coro: Any) -> Any:
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        try:
            return fut.result(timeout=30.0)
        except concurrent.futures.TimeoutError:
            fut.cancel()
            raise

    def start_background(self) -> None:
        self._server_thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._server_thread.start()

    def serve_forever(self) -> None:  # pragma: no cover
        self._httpd.serve_forever()

    def shutdown(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        async def cleanup():
            current = asyncio.current_task()
            pending = [t for t in asyncio.all_tasks() if t is not current]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            await self._loop.shutdown_asyncgens()
        self._run_coro(cleanup())
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._loop_thread.join(timeout=2.0)
        self._loop.close()
        self.runtime.idempotency_store.close()

    def _make_handler(self):
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return  # keep test & benchmark output clean

            def _send_json(
                self,
                status: int,
                payload: dict[str, Any],
                extra_headers: dict[str, str] | None = None,
            ) -> None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                if extra_headers:
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 0 or length > 1024 * 1024:
                    raise ValueError("Request body must be at most 1 MiB")
                raw = self.rfile.read(length) if length > 0 else b"{}"
                result = json.loads(raw.decode("utf-8"))
                if not isinstance(result, dict):
                    raise ValueError("JSON body must be an object")
                return result

            def do_GET(self) -> None:
                trace_id = self.headers.get("X-Trace-Id") or uuid.uuid4().hex[:16]
                if self.path == "/healthz":
                    self._send_json(HTTPStatus.OK, {"status": "ok", "trace_id": trace_id})
                    return
                if self.path == "/metrics":
                    text = parent.metrics.export_prometheus_text().encode("utf-8")
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                    self.send_header("Content-Length", str(len(text)))
                    self.end_headers()
                    self.wfile.write(text)
                    return
                if self.path.startswith("/v1/aigc/jobs/"):
                    job_id = self.path.split("/v1/aigc/jobs/", 1)[1].strip("/")
                    job = parent.runtime.jobs.get(job_id)
                    if not job:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Job '{job_id}' not found"})
                        return
                    self._send_json(HTTPStatus.OK, job.to_dict(), {"X-Trace-Id": trace_id})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown path: {self.path}"})

            def do_POST(self) -> None:
                try:
                    self._do_post()
                except concurrent.futures.TimeoutError:
                    self._send_json(504, {"error": "Request deadline exceeded"})
                except (KeyError, ValueError, TypeError):
                    self._send_json(400, {"error": "Invalid request shape or values"})
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True
                except Exception:
                    self._send_json(500, {"error": "Internal request execution failed"})

            def _do_post(self) -> None:
                trace_id = self.headers.get("X-Trace-Id") or uuid.uuid4().hex[:16]
                t0 = time.perf_counter()
                try:
                    body = self._read_json()
                except (ValueError, UnicodeError) as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"})
                    return

                if self.path == "/v1/chat/completions":
                    tenant = self.headers.get("X-Tenant-Id", "default")
                    messages = body.get("messages") or []
                    if not isinstance(messages, list) or any(not isinstance(m, dict) or m.get("role") not in {"system", "user", "assistant", "developer"} or not isinstance(m.get("content"), str) for m in messages):
                        self._send_json(400, {"error": "Only text messages with valid roles are supported"})
                        return
                    prompt = body.get("prompt") or (messages[-1]["content"] if messages else "")
                    if not isinstance(prompt, str) or not prompt:
                        self._send_json(400, {"error": "A non-empty prompt or messages is required"})
                        return
                    model = body.get("model", "auto")
                    if not isinstance(model, str):
                        self._send_json(400, {"error": "model must be a string"})
                        return
                    options = {k: body[k] for k in ("messages", "temperature", "top_p", "response_format", "max_tokens", "max_completion_tokens", "stop", "seed") if k in body}
                    if any(type(options[k]) is not int or options[k] <= 0 for k in ("max_tokens", "max_completion_tokens") if k in options):
                        self._send_json(400, {"error": "Token limits must be positive integers"})
                        return
                    if "stream" in body and not isinstance(body["stream"], bool):
                        self._send_json(400, {"error": "stream must be boolean"})
                        return
                    if "use_cache" in body and not isinstance(body["use_cache"], bool):
                        self._send_json(400, {"error": "use_cache must be boolean"})
                        return
                    stream = body.get("stream", False)

                    if stream:
                        generator = parent.gateway.stream_sse(tenant_id=tenant, prompt=prompt, model=model, request_options=options or None)
                        async def next_frame():
                            return await anext(generator, None)
                        status = 200
                        headers_sent = False
                        try:
                            frame = parent._run_coro(next_frame())
                            error = _sse_error(frame)
                            if error:
                                status = error["status"]
                            self.send_response(status)
                            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                            self.send_header("Cache-Control", "no-cache")
                            self.send_header("X-Trace-Id", trace_id)
                            self.send_header("Connection", "close")
                            if status == 429:
                                self.send_header("Retry-After", str(error["retry_after_s"]))
                            self.end_headers()
                            headers_sent = True
                            self.close_connection = True
                            while frame is not None:
                                stream_error = _sse_error(frame)
                                if stream_error:
                                    parent.metrics.inc_counter("gateway_stream_errors_total", status=str(stream_error["status"]))
                                self.wfile.write(frame.encode("utf-8"))
                                self.wfile.flush()
                                frame = parent._run_coro(next_frame())
                        except concurrent.futures.TimeoutError:
                            parent.metrics.inc_counter("gateway_stream_errors_total", status="504")
                            if not headers_sent:
                                status = 504
                                self._send_json(504, {"error": "Request deadline exceeded"})
                        except (BrokenPipeError, ConnectionResetError):
                            status = 499
                        finally:
                            parent._run_coro(generator.aclose())
                        parent.metrics.inc_counter("gateway_requests_total", endpoint="chat_stream", status=str(status))
                        parent.metrics.observe_latency("gateway_request_ms", (time.perf_counter() - t0) * 1000.0)
                        return

                    resp = parent._run_coro(
                        parent.gateway.chat_completions(
                            tenant_id=tenant,
                            prompt=prompt,
                            model=model,
                            use_cache=bool(body.get("use_cache", True)),
                            request_options=options or None,
                        )
                    )
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    parent.metrics.inc_counter("gateway_requests_total", endpoint="chat", status=str(resp.status_code))
                    parent.metrics.observe_latency("gateway_request_ms", elapsed_ms)
                    headers = dict(resp.headers)
                    headers["X-Trace-Id"] = trace_id
                    if resp.ok:
                        resp.data.setdefault("id", "chatcmpl-" + trace_id)
                        resp.data.setdefault("object", "chat.completion")
                        resp.data.setdefault("choices", [{"index": 0, "message": {"role": "assistant", "content": resp.data.get("content", "")}, "finish_reason": "stop"}])
                        self._send_json(resp.status_code, resp.data, headers)
                    else:
                        self._send_json(resp.status_code, {"error": resp.error}, headers)
                    return

                if self.path == "/v1/aigc/jobs":
                    lane = body.get("lane", "t2v")
                    payload = body.get("payload") or {}
                    idem_key = self.headers.get("Idempotency-Key") or body.get("idempotency_key")
                    if not isinstance(lane, str) or not isinstance(payload, dict) or (idem_key is not None and (not isinstance(idem_key, str) or not idem_key or len(idem_key) > 256)):
                        self._send_json(400, {"error": "Invalid lane, payload or idempotency key"})
                        return
                    try:
                        job, disp = parent._run_coro(
                            parent.runtime.submit(lane, payload, idempotency_key=idem_key)
                        )
                    except IdempotencyConflictError as exc:
                        parent.metrics.inc_counter("aigc_jobs_total", lane=lane, status="409")
                        self._send_json(HTTPStatus.CONFLICT, {"error": str(exc)}, {"X-Trace-Id": trace_id})
                        return
                    except KeyError as exc:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)}, {"X-Trace-Id": trace_id})
                        return
                    status = HTTPStatus.OK if disp == "replayed" else HTTPStatus.ACCEPTED
                    parent.metrics.inc_counter("aigc_jobs_total", lane=lane, status=str(status))
                    self._send_json(
                        status,
                        {"disposition": disp, "job": job.to_dict()},
                        {"X-Trace-Id": trace_id, "X-Idempotency-Disposition": disp},
                    )
                    return

                if self.path == "/v1/aigc/dag":
                    raw_nodes = body.get("nodes") or []
                    if not isinstance(raw_nodes, list) or not raw_nodes or len(raw_nodes) > 128:
                        self._send_json(400, {"error": "nodes must contain 1 to 128 nodes"})
                        return
                    for node in raw_nodes:
                        if not isinstance(node, dict) or not isinstance(node.get("node_id"), str) or not node["node_id"] or not isinstance(node.get("lane"), str) or not isinstance(node.get("payload", {}), dict) or not isinstance(node.get("depends_on", []), list) or any(not isinstance(dep, str) for dep in node.get("depends_on", [])):
                            self._send_json(400, {"error": "Invalid DAG node shape"})
                            return
                    dag_nodes = [
                        DAGNode(
                            node_id=n["node_id"],
                            lane=n["lane"],
                            payload=n.get("payload") or {},
                            depends_on=n.get("depends_on") or [],
                        )
                        for n in raw_nodes
                    ]
                    try:
                        out = parent._run_coro(parent.scheduler.execute_parallel(dag_nodes))
                    except (DAGCycleError, KeyError) as exc:
                        self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)}, {"X-Trace-Id": trace_id})
                        return
                    parent.metrics.inc_counter("aigc_dag_runs_total", status="200")
                    parent.metrics.observe_latency("aigc_dag_wall_ms", out["wall_time_ms"])
                    self._send_json(HTTPStatus.OK, out, {"X-Trace-Id": trace_id})
                    return

                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown path: {self.path}"})

        return _Handler
