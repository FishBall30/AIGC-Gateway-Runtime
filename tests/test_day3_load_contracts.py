import asyncio
import copy
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

spec = importlib.util.spec_from_file_location("load200", Path(__file__).parents[1] / "scripts/run_day3_load_200.py")
load = importlib.util.module_from_spec(spec)
spec.loader.exec_module(load)


def samples():
    result = []
    for group, count in [("warm_cache", 80), ("uncached", 40), ("limited", 40), ("dag", 40)]:
        for index in range(count):
            result.append({"group": group, "status": 429 if group == "limited" and index >= 10 else 200,
                "cache": "EXACT" if group == "warm_cache" else "MISS", "valid_chat": True,
                "retry_after": "60", "dag_nodes": 3})
    return result


def test_group_checks_reject_vacuous_cache_success_and_wrong_429():
    valid = samples()
    warmup = {"status": 200, "valid_chat": True}
    assert all(load.assess_responses(valid, 200, warmup).values())
    wrong = copy.deepcopy(valid)
    for row in wrong[:80]:
        row["status"] = 429
    assert not load.assess_responses(wrong, 200, warmup)["warm_cache_hits"]
    wrong = copy.deepcopy(valid)
    wrong[80]["status"] = 429
    assert not load.assess_responses(wrong, 200, warmup)["uncached_requests_succeeded"]
    assert not load.assess_responses(valid[:-1], 200, warmup)["all_expected_samples_present"]
    assert not load.assess_responses(valid, 199, warmup)["all_200_connected_before_release"]


def test_nearest_rank_includes_tail_and_handles_empty_slice():
    assert load.percentiles(range(1, 101)) == {"p50_ms": 50, "p95_ms": 95, "p99_ms": 99}
    assert load.percentiles([2, 9]) == {"p50_ms": 2, "p95_ms": 9, "p99_ms": 9}
    assert load.percentiles([]) == {"p50_ms": None, "p95_ms": None, "p99_ms": None}


@pytest.mark.parametrize("mode,expected", [("stall", "TimeoutError"), ("truncated", "IncompleteReadError"), ("invalid_json", "JSONDecodeError")])
def test_response_body_failures_are_bounded_and_recorded(mode, expected):
    async def run():
        release = asyncio.Event()
        finished = asyncio.Event()
        async def handle(reader, writer):
            try:
                await reader.readuntil(b"\r\n\r\n")
                body = b"bad" if mode == "invalid_json" else b"{}"
                length = len(body) if mode == "invalid_json" else 100
                writer.write(f"HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n".encode() + body)
                await writer.drain()
                if mode == "stall":
                    await release.wait()
            finally:
                writer.close()
                await writer.wait_closed()
                finished.set()
        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        try:
            result = await load.exchange(server.sockets[0].getsockname()[1], "/v1/chat/completions", {"prompt": "x"}, "test", io_timeout=0.1)
            assert result["status"] == 0
            assert result["error_type"] == expected
            assert result["error_phase"] == "body"
        finally:
            release.set()
            await asyncio.wait_for(finished.wait(), 2)
            server.close()
            await server.wait_closed()
    asyncio.run(run())


def test_failed_warmup_stops_the_wave(monkeypatch):
    async def exchange(*args, **kwargs):
        return {"status": 503, "valid_chat": False}
    monkeypatch.setattr(load, "exchange", exchange)
    result = asyncio.run(load.run(SimpleNamespace(port=1)))
    assert result["checks"] == {"warmup_succeeded": False}
    assert result["requests"] == []


def test_failed_pytest_still_writes_failed_run_metadata(tmp_path, monkeypatch):
    for filename in ("pyproject.toml", "requirements-repro.txt"):
        (tmp_path / filename).write_text("fixture", encoding="utf-8")
    monkeypatch.setattr(load, "ROOT", tmp_path)
    monkeypatch.setattr(load.sys, "argv", ["run_day3_load_200.py"])
    monkeypatch.setattr(load.subprocess, "check_output", lambda argv, **kw: "" if "status" in argv else "fixture-sha")
    monkeypatch.setattr(load.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout="actual failure output", stderr="", returncode=1))
    assert load.main() == 1
    run_path = next((tmp_path / "reports/runs").glob("*/run.json"))
    record = json.loads(run_path.read_text("utf-8"))
    assert record["status"] == "failed"
    assert record["pytest_exit_code"] == 1
    assert record["git_sha"] == "fixture-sha"
    assert (run_path.parent / "pytest_stdout.txt").read_text("utf-8") == "actual failure output"
