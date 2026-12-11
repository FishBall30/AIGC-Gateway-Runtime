"""200 simultaneous local TCP clients; simulated backend, measured HTTP traffic.

Run on a committed tree. Each run has a timestamped immutable evidence directory.
Does not contact external services, change credentials, or overwrite Day 1 reports.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import platform
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from aigc_gateway.rate_limiter import DualDimensionRateLimiter
from aigc_gateway.server import GatewayHTTPServer


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}_ms": round(ordered[max(0, math.ceil(len(ordered) * p / 100) - 1)], 3) if ordered else None for p in (50, 95, 99)}


async def exchange(port, path, payload, tenant, gate=None, ready=None, *, io_timeout=20.0):
    writer = None
    result = None
    phase = "connect"
    started = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 10)
        if ready is not None:
            ready.append(True)
        if gate is not None:
            await asyncio.wait_for(gate.wait(), io_timeout)
        started = time.perf_counter()
        phase = "send"
        body = json.dumps(payload).encode()
        header = (f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nX-Tenant-Id: {tenant}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode()
        writer.write(header + body)
        await asyncio.wait_for(writer.drain(), io_timeout)
        phase = "headers"
        raw_header = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), io_timeout)
        lines = raw_header.decode().split("\r\n")
        status = int(lines[0].split()[1])
        headers = {key.lower(): value for key, value in (line.split(": ", 1) for line in lines[1:] if ": " in line)}
        length = int(headers["content-length"])
        if not 0 <= length <= 2 * 1024 * 1024:
            raise ValueError("Response length outside benchmark bounds")
        phase = "body"
        raw = await asyncio.wait_for(reader.readexactly(length), io_timeout)
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise ValueError("Response must be a JSON object")
        choices = value.get("choices")
        valid_chat = isinstance(choices, list) and bool(choices) and isinstance(choices[0], dict) and isinstance(choices[0].get("message"), dict) and isinstance(choices[0]["message"].get("content"), str)
        result = {"status": status, "elapsed_ms": round((time.perf_counter() - started) * 1000, 3), "cache": headers.get("x-cache"), "dag_nodes": len(value.get("results", {})), "retry_after": headers.get("retry-after"), "valid_chat": valid_chat}
    except Exception as exc:
        result = {"status": 0, "elapsed_ms": round((time.perf_counter() - started) * 1000, 3), "error_type": type(exc).__name__, "error_phase": phase}
    finally:
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), min(2.0, io_timeout))
            except Exception as exc:
                if result is not None:
                    result["close_error_type"] = type(exc).__name__
    return result


def assess_responses(responses, simultaneous_connections, warmup):
    """Reject wrong status groups and empty filtered samples, not just HTTP 500s."""
    expected = {"warm_cache": 80, "uncached": 40, "limited": 40, "dag": 40}
    by_group = {key: [r for r in responses if r["group"] == key] for key in expected}
    return {
        "warmup_succeeded": warmup.get("status") == 200 and warmup.get("valid_chat", False),
        "all_200_connected_before_release": simultaneous_connections == 200,
        "all_expected_samples_present": len(responses) == 200 and all(len(by_group[k]) == n for k, n in expected.items()),
        "no_transport_or_server_errors": all(r["status"] in {200, 429} and not r.get("close_error_type") for r in responses),
        "warm_cache_hits": len(by_group["warm_cache"]) == 80 and all(r["status"] == 200 and r["cache"] == "EXACT" and r["valid_chat"] for r in by_group["warm_cache"]),
        "uncached_requests_succeeded": len(by_group["uncached"]) == 40 and all(r["status"] == 200 and r["cache"] == "MISS" and r["valid_chat"] for r in by_group["uncached"]),
        "rate_limit_exercised": any(r["status"] == 429 and str(r.get("retry_after", "")).isdigit() and int(r["retry_after"]) >= 1 for r in by_group["limited"]),
        "some_limited_requests_succeeded": any(r["status"] == 200 and r["valid_chat"] for r in by_group["limited"]),
        "all_dags_completed": len(by_group["dag"]) == 40 and all(r["status"] == 200 and r["dag_nodes"] == 3 for r in by_group["dag"]),
    }


async def run(srv):
    # Independent tenant quotas: 80 warm hits, 40 misses, 40 quota-contending
    # requests, and 40 DAGs. Refill makes exact admission counts time-dependent.
    warm_prompt = "warm cached caption"
    warmup = await exchange(srv.port, "/v1/chat/completions", {"prompt": warm_prompt}, "warm")
    if warmup.get("status") != 200 or not warmup.get("valid_chat"):
        return {"checks": {"warmup_succeeded": False}, "warmup": warmup, "requests": [], "status_counts": {}, "groups": {}}
    for _ in range(90):
        srv.gateway.rate_limiter.allow("limited:fast", 1)
    gate, ready = asyncio.Event(), []
    specs = []
    for i in range(200):
        if i < 80:
            specs.append(("warm_cache", "/v1/chat/completions", {"prompt": warm_prompt}, f"warm"))
        elif i < 120:
            specs.append(("uncached", "/v1/chat/completions", {"prompt": f"unique caption {i}", "use_cache": False}, f"unique-{i}"))
        elif i < 160:
            specs.append(("limited", "/v1/chat/completions", {"prompt": "limited", "use_cache": False}, "limited"))
        else:
            specs.append(("dag", "/v1/aigc/dag", {"nodes": [{"node_id": "a", "lane": "llm"}, {"node_id": "b", "lane": "tts"}, {"node_id": "c", "lane": "render", "depends_on": ["a", "b"]}]}, f"dag-{i}"))
    tasks = [asyncio.create_task(exchange(srv.port, path, body, tenant, gate, ready)) for _, path, body, tenant in specs]
    deadline = time.monotonic() + 12
    while len(ready) < 200 and time.monotonic() < deadline:
        await asyncio.sleep(0.01)
    simultaneous_connections = len(ready)
    started = time.perf_counter()
    gate.set()
    responses = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - started
    for request_id, (result, spec) in enumerate(zip(responses, specs)):
        result["group"] = spec[0]
        result["request_id"] = request_id
    groups = {}
    for group, status in sorted({(r["group"], r["status"]) for r in responses}):
        entries = [r for r in responses if r["group"] == group and r["status"] == status]
        groups[f"{group}:{status}"] = {"n": len(entries), **percentiles([r["elapsed_ms"] for r in entries])}
    success = [r for r in responses if r["status"] == 200]
    checks = assess_responses(responses, simultaneous_connections, warmup)
    return {"connections_at_release": simultaneous_connections, "wall_seconds": round(elapsed, 4), "completed_rps": round(200 / elapsed, 2), "successful_rps": round(len(success) / elapsed, 2), "status_counts": dict(Counter(str(r["status"]) for r in responses)), "groups": groups, "checks": checks, "requests": responses, "warmup": warmup}


def source_snapshot():
    files = [ROOT / "pyproject.toml", ROOT / "requirements-repro.txt"]
    for directory in ("src", "tests", "scripts"):
        files.extend(p for p in (ROOT / directory).rglob("*") if p.is_file() and p.suffix in {".py", ".lua"})
    return {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--allow-dirty", action="store_true", help="For development only; evidence records dirty state and source hashes")
    parser.add_argument("--out", type=Path, help="New evidence directory; must not already exist (may be outside the repository)")
    args = parser.parse_args()
    status = subprocess.check_output(["git", "status", "--porcelain=v1"], cwd=ROOT, text=True).strip()
    if status and not args.allow_dirty:
        raise SystemExit("Commit changes before an evidence run (or explicitly use --allow-dirty for development)")
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    before = source_snapshot()
    now = datetime.now(timezone(timedelta(hours=8)))
    out = args.out.resolve() if args.out else ROOT / "reports" / "runs" / (now.strftime("%Y%m%dT%H%M%S%f%z") + "-load200")
    out.mkdir(parents=True)
    tests = subprocess.run([sys.executable, "-m", "pytest", "-q"], cwd=ROOT, capture_output=True, text=True)
    (out / "pytest_stdout.txt").write_text(tests.stdout + tests.stderr, encoding="utf-8")
    result = {"checks": {"pytest_passed": tests.returncode == 0}, "requests": [], "status_counts": {}, "groups": {}}
    srv, metrics = None, ""
    try:
        if tests.returncode == 0:
            srv = GatewayHTTPServer()
            srv.gateway.rate_limiter = DualDimensionRateLimiter(rpm_limit=100, tpm_limit=500000)
            srv.start_background()
            result.update(asyncio.run(run(srv)))
            result["checks"]["pytest_passed"] = True
            metrics = srv.metrics.export_prometheus_text()
    except Exception as exc:
        result["checks"]["run_completed"] = False
        result["error_type"] = type(exc).__name__
    finally:
        if srv is not None:
            try:
                srv.shutdown()
            except Exception as exc:
                result["checks"]["shutdown_completed"] = False
                result["shutdown_error_type"] = type(exc).__name__
    after = source_snapshot()
    after_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    result["checks"]["source_unchanged_during_run"] = before == after and sha == after_sha
    result.update(timestamp_cst=now.isoformat(), git_sha=sha, git_sha_after=after_sha, git_clean_at_start=not status, dirty_paths=status.splitlines(), python=platform.python_version(), platform=platform.platform(), pytest_exit_code=tests.returncode, external_llm_tested=False, backend="simulated sleep handlers; real local HTTP sockets", percentile_method="nearest-rank; latency starts after barrier release; one 200-client wave", source_sha256=before, source_sha256_after=after)
    result["status"] = "passed" if all(result["checks"].values()) else "failed"
    (out / "run.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "metrics.prom").write_text(metrics, encoding="utf-8")
    print(json.dumps({"evidence": str(out), "status_counts": result["status_counts"], "groups": result["groups"], "checks": result["checks"]}, ensure_ascii=False, indent=2))
    return 0 if all(result["checks"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
