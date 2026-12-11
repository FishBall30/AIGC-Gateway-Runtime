"""Three-process local integration; an HTTP fixture is NOT an external LLM.

Run with the CutFlow repository next to this checkout, or --cutflow-root PATH.
The fixture, gateway and CutFlow workflow use different OS processes. No real
API credentials are read or transmitted. Raw reports contain only demo inputs.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
TZ = timezone(timedelta(hours=8))


def write_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def git_meta(root):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()
    status = git("status", "--porcelain")
    return {"sha": git("rev-parse", "HEAD"), "clean_before_run": not status,
            "status_before_run": status}


def fixture(ready, audit):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            with Path(audit).open("a", encoding="utf-8") as f:
                f.write(json.dumps({"path": self.path, "body": body}, ensure_ascii=False) + "\n")
            assert self.path == "/v1/chat/completions"
            if body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                for word in ["bridge-first", "bridge-last"]:
                    event = {"id": "fixture-stream", "object": "chat.completion.chunk",
                             "choices": [{"index": 0, "delta": {"content": word}, "finish_reason": None}]}
                    self.wfile.write(("data: " + json.dumps(event) + "\n\n").encode())
                    self.wfile.flush()
                    if word == "bridge-first":
                        time.sleep(0.35)
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
                self.close_connection = True
                return
            payload = json.loads(body["messages"][-1]["content"])
            brief = payload["brief"]
            duration = brief["target_duration_ms"]
            per_shot = duration // 3
            shots = [{"shot_id": f"fixture_{i + 1:02d}", "order": i + 1,
                      "visual_prompt": f"BRIDGE_FIXTURE_SCENE_{i + 1} sea sunset",
                      "narration": ["海风轻拂", "日落温柔", "旅途继续"][i],
                      "duration_ms": per_shot if i < 2 else duration - 2 * per_shot,
                      "mood": "warm", "transition": "cut"} for i in range(3)]
            response = {"id": "local-fixture-completion", "object": "chat.completion",
                        "model": "local-fixture", "choices": [{"index": 0,
                        "message": {"role": "assistant", "content": json.dumps({"shots": shots}, ensure_ascii=False)},
                        "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 100, "completion_tokens": 80, "total_tokens": 180}}
            data = json.dumps(response, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    write_json(ready, {"port": server.server_port, "pid": os.getpid()})
    server.serve_forever()


def gateway(ready, upstream):
    from aigc_gateway.router import AIInferenceGateway, LiveOpenAIProxyProvider, ProviderSpec
    from aigc_gateway.server import GatewayHTTPServer
    provider = LiveOpenAIProxyProvider(
        ProviderSpec("local-bridge", "local-fixture", "fast"),
        base_url=upstream, api_key="local-fixture-not-a-secret", timeout_s=10.0)
    server = GatewayHTTPServer(gateway=AIInferenceGateway([provider]))
    write_json(ready, {"port": server.port, "pid": os.getpid()})
    server.serve_forever()


def workflow(cutflow_root, endpoint, result_file, workspace):
    sys.path.insert(0, str(Path(cutflow_root) / "src"))
    from cutflow_agent.llm_client import LLMConfig, OpenAICompatibleLLMClient
    from cutflow_agent.workflow import CutFlowOrchestrator
    planner = OpenAICompatibleLLMClient(LLMConfig(api_key="local-fixture-not-a-secret",
        base_url=endpoint, model="local-fixture", timeout_s=10.0))
    orch = CutFlowOrchestrator(workspace, planner=planner, render_video=True)
    try:
        result = orch.run("把海边日落旅行素材剪成12秒治愈Vlog，不要感叹号", seed=7)
        write_json(result_file, {"pid": os.getpid(), "status": result.status,
                               "planner_calls": planner.calls,
                               "thread_id": result.thread_id, "state": result.state})
        if result.status != "completed":
            raise RuntimeError("CutFlow did not complete")
    finally:
        orch.long_term_memory.close()
        orch.checkpointer.close()


def wait_ready(proc, path):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        if Path(path).exists():
            return json.loads(Path(path).read_text(encoding="utf-8"))
        if proc.poll() is not None:
            raise RuntimeError(f"child exited with {proc.returncode}; inspect child log")
        time.sleep(0.05)
    raise TimeoutError("child did not become ready in 20 seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", choices=["fixture", "gateway", "workflow"])
    parser.add_argument("--ready")
    parser.add_argument("--audit")
    parser.add_argument("--endpoint")
    parser.add_argument("--result")
    parser.add_argument("--workspace")
    parser.add_argument("--cutflow-root", default=str(ROOT.parent / "CutFlow-Agent"))
    parser.add_argument("--out", help="New run directory (must not exist)")
    args = parser.parse_args()
    if args.role == "fixture":
        return fixture(args.ready, args.audit)
    if args.role == "gateway":
        return gateway(args.ready, args.endpoint)
    if args.role == "workflow":
        return workflow(args.cutflow_root, args.endpoint, args.result, args.workspace)
    cutflow = Path(args.cutflow_root).resolve()
    if not (cutflow / "src/cutflow_agent").is_dir():
        parser.error("CutFlow checkout missing; set --cutflow-root")
    timestamp = datetime.now(TZ).isoformat()
    metadata = {"started_at": timestamp, "python": sys.version, "platform": platform.platform(),
                "gateway": git_meta(ROOT), "cutflow": git_meta(cutflow),
                "external_llm_tested": False, "upstream_kind": "deterministic_local_http_fixture",
                "command": "python scripts/run_day2_e2e_bridge.py --cutflow-root <CutFlow checkout>",
                "status": "running"}
    out = Path(args.out) if args.out else ROOT / "reports/runs" / (datetime.now(TZ).strftime("%Y%m%dT%H%M%S%f%z") + "-bridge")
    out.mkdir(parents=True, exist_ok=False)
    write_json(out / "run.json", metadata)
    processes, handles = [], []

    def launch(role, *flags):
        log = (out / f"{role}.log").open("w", encoding="utf-8")
        handles.append(log)
        env = os.environ.copy()
        # Inherit no upstream credentials: this experiment never uses commercial APIs.
        for key in ["OPENAI_API_KEY", "ARK_API_KEY", "DEEPSEEK_API_KEY", "OPENAI_BASE_URL", "OPENAI_MODEL"]:
            env.pop(key, None)
        env["PYTHONUTF8"] = "1"
        proc = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "--role", role, *map(str, flags)],
                                stdout=log, stderr=subprocess.STDOUT, env=env,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        processes.append(proc)
        return proc

    try:
        with tempfile.TemporaryDirectory(prefix="cutflow-bridge-") as temp:
            temp = Path(temp)
            fixture_ready, gateway_ready = temp / "fixture.json", temp / "gateway.json"
            fixture_proc = launch("fixture", "--ready", fixture_ready, "--audit", out / "upstream_requests.jsonl")
            fixture_info = wait_ready(fixture_proc, fixture_ready)
            gateway_proc = launch("gateway", "--ready", gateway_ready, "--endpoint", f"http://127.0.0.1:{fixture_info['port']}/v1")
            gateway_info = wait_ready(gateway_proc, gateway_ready)
            base = f"http://127.0.0.1:{gateway_info['port']}"
            proc = launch("workflow", "--cutflow-root", cutflow, "--endpoint", base + "/v1",
                          "--result", out / "workflow_result.json", "--workspace", temp / "media")
            proc.wait(timeout=120)
            if proc.returncode:
                raise RuntimeError(f"workflow child exit {proc.returncode}")
            result = json.loads((out / "workflow_result.json").read_text(encoding="utf-8"))
            shots = result["state"]["shots"]
            assert result["planner_calls"] and all(c["source"] == "http" for c in result["planner_calls"])
            assert result["status"] == "completed"
            assert len(shots) == 3 and all(s["shot_id"].startswith("fixture_") for s in shots), "silent fallback or invalid upstream output"
            assert result["state"]["critic_feedback"]["passed"]
            artifacts = []
            for path in sorted((temp / "media").rglob("*")):
                if path.is_file() and path.suffix in {".png", ".wav", ".avi", ".srt", ".json"}:
                    artifacts.append({"path": str(path.relative_to(temp / "media")), "bytes": path.stat().st_size,
                                      "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
            assert any(a["path"].endswith("preview.avi") and a["bytes"] > 0 for a in artifacts)
            # Measure actual arrival order, rather than testing content-type alone.
            body = {"model": "local-fixture", "stream": True, "use_cache": False,
                    "messages": [{"role": "user", "content": "streaming probe"}]}
            started = time.perf_counter()
            frames = []
            with urlopen(Request(base + "/v1/chat/completions", data=json.dumps(body).encode(),
                         headers={"Content-Type": "application/json"}), timeout=15) as response:
                for raw in response:
                    line = raw.decode().strip()
                    if line.startswith("data:"):
                        frames.append({"arrival_ms": (time.perf_counter() - started) * 1000, "data": line})
            first = next(f for f in frames if "bridge-first" in f["data"])
            last = next(f for f in frames if "bridge-last" in f["data"])
            assert last["arrival_ms"] - first["arrival_ms"] >= 200, "HTTP response buffered the entire stream"
            assert any("[DONE]" in f["data"] for f in frames)
            with urlopen(base + "/metrics", timeout=5) as response:
                metrics = response.read().decode()
            (out / "metrics.prom").write_text(metrics, encoding="utf-8")
            requests = [json.loads(line) for line in (out / "upstream_requests.jsonl").read_text(encoding="utf-8").splitlines()]
            plan_request = next(r["body"] for r in requests if not r["body"].get("stream"))
            assert plan_request["messages"][0]["role"] == "system"
            assert plan_request["response_format"] == {"type": "json_object"}
            assert plan_request["temperature"] == 0.2
            pids = {"fixture": fixture_info["pid"], "gateway": gateway_info["pid"], "workflow": result["pid"]}
            assert len(set(pids.values())) == 3
            metadata.update(status="passed", pids=pids, upstream_request_count=len(requests),
                            storyboard_shots=len(shots), critic_passed=True, artifacts=artifacts,
                            sse_frames=frames, first_to_last_ms=last["arrival_ms"] - first["arrival_ms"],
                            artifact_policy="Temporary media validated and hashed, then removed; recreate with this script.")
            # Published state uses a placeholder for ephemeral machine-specific media paths.
            serialized = json.dumps(result, ensure_ascii=False)
            serialized = serialized.replace(str(temp / "media").replace("\\", "\\\\"), "<temporary-media>")
            serialized = serialized.replace((temp / "media").as_posix(), "<temporary-media>")
            (out / "workflow_result.json").write_text(serialized, encoding="utf-8")
    except Exception as exc:
        metadata.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        for handle in handles:
            handle.close()
        metadata["finished_at"] = datetime.now(TZ).isoformat()
        write_json(out / "run.json", metadata)
    print(json.dumps({"status": metadata["status"], "report": str(out),
                      "external_llm_tested": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
