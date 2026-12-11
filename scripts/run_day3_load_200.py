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


async def exchange(port, path, payload, tenant, gate=None, ready=None):
    writer = None
    started = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", port), 10)
        if ready is not None:
            ready.append(True)
        if gate is not None:
            await gate.wait()
        started = time.perf_counter()
        body = json.dumps(payload).encode()
        header = (f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nX-Tenant-Id: {tenant}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n").encode()
        writer.write(header + body)
        await writer.drain()
        raw_header = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 20)
        lines = raw_header.decode().split("\r\n")
        status = int(lines[0].split()[1])
        headers = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
        raw = await reader.readexactly(int(headers["Content-Length"]))
        value = json.loads(raw)
        return {"status": status, "elapsed_ms": round((time.perf_counter() - started) * 1000, 3), "cache": headers.get("X-Cache"), "dag_nodes": len(value.get("results", {})), "retry_after": headers.get("Retry-After")}
    except Exception as exc:
        return {"status": 0, "elapsed_ms": round((time.perf_counter() - started) * 1000, 3), "error_type": type(exc).__name__}
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()


async def run(srv):
    # Independent tenant quotas: 80 warm hits, 40 misses, 40 quota-contending
    # requests, and 40 DAGs. Refill makes exact admission counts time-dependent.
    warm_prompt = "warm cached caption"
    await exchange(srv.port, "/v1/chat/completions", {"prompt": warm_prompt}, "warm")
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
    for result, spec in zip(responses, specs):
        result["group"] = spec[0]
    groups = {}
    for group, status in sorted({(r["group"], r["status"]) for r in responses}):
        entries = [r for r in responses if r["group"] == group and r["status"] == status]
        groups[f"{group}:{status}"] = {"n": len(entries), **percentiles([r["elapsed_ms"] for r in entries])}
    success = [r for r in responses if r["status"] == 200]
    checks = {"all_200_connected_before_release": simultaneous_connections == 200,
              "no_transport_or_server_errors": all(r["status"] in {200, 429} for r in responses),
              "rate_limit_exercised": any(r["status"] == 429 and r["retry_after"] for r in responses),
              "warm_cache_hits": all(r["cache"] == "EXACT" for r in responses if r["group"] == "warm_cache" and r["status"] == 200),
              "all_dags_completed": all(r["status"] == 200 and r["dag_nodes"] == 3 for r in responses if r["group"] == "dag")}
    return {"connections_at_release": simultaneous_connections, "wall_seconds": round(elapsed, 4), "completed_rps": round(200 / elapsed, 2), "successful_rps": round(len(success) / elapsed, 2), "status_counts": dict(Counter(str(r["status"]) for r in responses)), "groups": groups, "checks": checks, "requests": responses}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--allow-dirty", action="store_true", help="For development only; evidence records dirty state and source hashes")
    args = parser.parse_args()
    status = subprocess.check_output(["git", "status", "--porcelain=v1"], cwd=ROOT, text=True).strip()
    if status and not args.allow_dirty:
        raise SystemExit("Commit changes before an evidence run (or explicitly use --allow-dirty for development)")
    now = datetime.now(timezone(timedelta(hours=8)))
    out = ROOT / "reports" / "runs" / (now.strftime("%Y%m%dT%H%M%S%f%z") + "-load200")
    out.mkdir(parents=True)
    tests = subprocess.run([sys.executable, "-m", "pytest", "-q"], cwd=ROOT, capture_output=True, text=True)
    (out / "pytest_stdout.txt").write_text(tests.stdout + tests.stderr, encoding="utf-8")
    if tests.returncode:
        raise SystemExit(tests.returncode)
    srv = GatewayHTTPServer()
    srv.gateway.rate_limiter = DualDimensionRateLimiter(rpm_limit=100, tpm_limit=500000)
    srv.start_background()
    try:
        result = asyncio.run(run(srv))
        metrics = srv.metrics.export_prometheus_text()
    finally:
        srv.shutdown()
    result.update(timestamp_cst=now.isoformat(), git_sha=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(), git_clean_at_start=not status, dirty_paths=status.splitlines(), python=platform.python_version(), platform=platform.platform(), external_llm_tested=False, backend="simulated sleep handlers; real local HTTP sockets", percentile_method="nearest-rank; latency starts after barrier release; one 200-client wave", source_sha256={str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT / "src").rglob("*.py"))})
    (out / "run.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    (out / "metrics.prom").write_text(metrics, encoding="utf-8")
    print(json.dumps({"evidence": str(out), "status_counts": result["status_counts"], "groups": result["groups"], "checks": result["checks"]}, ensure_ascii=False, indent=2))
    return 0 if all(result["checks"].values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
