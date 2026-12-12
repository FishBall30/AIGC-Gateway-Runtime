"""Isolate the real circuit breaker using a fixed logical-time primary/backup trace.

This is a component experiment, not an HTTP or latency benchmark. The primary
fault is keyed by request time, never by invocation count: a skipped call cannot
shift the fault schedule. No EWMA, cache, randomness, external model or sleep is
used. Synthetic latency labels exercise slow-call classification only.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import platform
import sys
import time

from aigc_gateway.circuit_breaker import CircuitBreaker
from run_final_acceptance import provenance
from run_day2_acceptance import run_process_tree

ROOT = Path(__file__).resolve().parents[1]
TZ = timezone(timedelta(hours=8))
# Avoid floating-point ambiguity exactly on the cooldown boundary.
ARRIVALS = (0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.8, 1.0, 1.3,
            1.5, 1.6, 2.0, 2.4, 2.6, 2.7, 2.8)
RECOVERED_AT = 2.0


class LogicalClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def configuration(cb):
    return {name: getattr(cb, name) for name in (
        "window_size", "min_calls", "failure_rate_threshold",
        "slow_call_threshold_ms", "slow_call_rate_threshold",
        "recovery_timeout_s", "half_open_max_probes")}


def schedule(kind):
    if kind not in {"failure", "slow_success"}:
        raise ValueError(f"Unknown controlled fault: {kind}")
    return [{"request_id": index + 1, "logical_arrival_s": arrival,
             "primary_planned_outcome": kind if arrival < RECOVERED_AT else "fast_success",
             "primary_latency_label_ms": 1600.0 if kind == "slow_success" and arrival < RECOVERED_AT else 20.0,
             "backup_planned_outcome": "fast_success"}
            for index, arrival in enumerate(ARRIVALS)]


def run_variant(kind, enabled):
    clk = LogicalClock()
    # Only the injected clock differs from the production class defaults.
    cb = CircuitBreaker("controlled_primary", clock=clk)
    trace = []
    for request in schedule(kind):
        clk.now = request["logical_arrival_s"]
        # Public snapshot() may advance OPEN -> HALF_OPEN when cooldown expires.
        # Record this explicitly rather than pretending observation is passive.
        before = asdict(cb.snapshot()) if enabled else None
        allowed = cb.allow_request() if enabled else True
        after_admission = asdict(cb.snapshot()) if enabled else None
        failed = allowed and request["primary_planned_outcome"] == "failure"
        slow = allowed and request["primary_planned_outcome"] == "slow_success"
        if enabled and allowed:
            if failed:
                cb.record_failure()
            else:
                cb.record_success(request["primary_latency_label_ms"])
        # Fixed primary-first order: fallback only on a failure or denied admission.
        backup = not allowed or failed
        trace.append({**request, "breaker_enabled": enabled,
                      "snapshot_before_admission": before,
                      "snapshot_after_admission": after_admission,
                      "primary_called": allowed, "primary_failed": failed,
                      "primary_slow_success": slow, "backup_called": backup,
                      "served_by": "backup" if backup else "primary",
                      "request_success": True,
                      "snapshot_after_completion": asdict(cb.snapshot()) if enabled else None})
    counts = {
        "requests": len(trace), "successful_requests": sum(x["request_success"] for x in trace),
        "primary_calls": sum(x["primary_called"] for x in trace),
        "primary_failures": sum(x["primary_failed"] for x in trace),
        "primary_slow_successes": sum(x["primary_slow_success"] for x in trace),
        "backup_calls": sum(x["backup_called"] for x in trace),
        "primary_calls_blocked": sum(not x["primary_called"] for x in trace),
        "recovered_primary_calls_blocked": sum(not x["primary_called"] and x["logical_arrival_s"] >= RECOVERED_AT for x in trace),
        "open_trips": cb.open_trips if enabled else 0,
    }
    return {"kind": kind, "breaker_enabled": enabled, "configuration": configuration(cb),
            "counts": counts, "trace": trace}


def probe_capacity_trace():
    """Manually hold two outstanding admissions; this is NOT a thread race test."""
    clk = LogicalClock()
    cb = CircuitBreaker("probe_capacity", clock=clk)
    events = []
    for index in range(cb.min_calls):
        clk.now = index / 10
        admitted = cb.allow_request()
        if admitted:
            cb.record_failure()
        events.append({"event": "initial_failure", "admitted": admitted,
                       "logical_time_s": clk.now, "snapshot": asdict(cb.snapshot())})
    clk.now = 1.5
    for label in ("probe_1", "probe_2", "probe_3"):
        events.append({"event": label, "admitted": cb.allow_request(),
                       "logical_time_s": clk.now, "snapshot": asdict(cb.snapshot())})
    for label in ("probe_1_success", "probe_2_success"):
        cb.record_success(20.0)
        events.append({"event": label, "logical_time_s": clk.now,
                       "snapshot": asdict(cb.snapshot())})
    return {"scope": "Single-thread method calls, two simultaneously outstanding probes; no multithread scheduling claim.",
            "events": events}


def evaluate_checks(cases, probes):
    checks = {}
    for kind in ("failure", "slow_success"):
        off, on = cases[kind]["disabled"], cases[kind]["enabled"]
        expected = schedule(kind)
        keys = tuple(expected[0])
        checks[f"{kind}_identical_complete_schedule"] = (
            [{key: row[key] for key in keys} for row in off["trace"]] == expected
            and [{key: row[key] for key in keys} for row in on["trace"]] == expected)
        checks[f"{kind}_all_16_successful"] = all(
            v["counts"]["requests"] == 16 and v["counts"]["successful_requests"] == 16
            and len(v["trace"]) == 16 and all(x["request_success"] for x in v["trace"])
            for v in (off, on))
        checks[f"{kind}_controlled_call_counts"] = (
            off["counts"]["primary_calls"] == 16 and on["counts"]["primary_calls"] == 9
            and on["counts"]["primary_calls_blocked"] == 7
            and on["counts"]["recovered_primary_calls_blocked"] == 2)
        expected_counter = "primary_failures" if kind == "failure" else "primary_slow_successes"
        checks[f"{kind}_bad_calls_11_to_6"] = off["counts"][expected_counter] == 11 and on["counts"][expected_counter] == 6
        checks[f"{kind}_backup_tradeoff"] = (
            off["counts"]["backup_calls"] == (11 if kind == "failure" else 0)
            and on["counts"]["backup_calls"] == (13 if kind == "failure" else 7))
        # Explicit expected states prevent a final-success-only acceptance gate.
        if len(on["trace"]) == 16:
            t = on["trace"]
            checks[f"{kind}_open_probe_reopen_recover"] = (
                t[4]["snapshot_after_completion"]["state"] == "OPEN"
                and all(not t[i]["primary_called"] for i in (5, 6, 7, 8, 10, 11, 12))
                and t[9]["snapshot_before_admission"]["state"] == "HALF_OPEN"
                and t[9]["snapshot_after_completion"]["state"] == "OPEN"
                and t[13]["snapshot_after_completion"]["state"] == "HALF_OPEN"
                and t[14]["snapshot_after_completion"]["state"] == "CLOSED"
                and t[15]["snapshot_after_completion"]["state"] == "CLOSED"
                and on["counts"]["open_trips"] == 2)
        else:
            checks[f"{kind}_open_probe_reopen_recover"] = False
    events = probes["events"]
    checks["two_outstanding_probe_limit"] = (
        len(events) == 10 and [x["admitted"] for x in events[5:8]] == [True, True, False]
        and events[8]["snapshot"]["state"] == "HALF_OPEN"
        and events[9]["snapshot"]["state"] == "CLOSED")
    return checks


def dump(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="New directory outside this repository")
    parser.add_argument("--allow-dirty", action="store_true", help="Explicitly labelled development run")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without -O/PYTHONOPTIMIZE")
    out = args.out.resolve()
    if out.is_relative_to(ROOT):
        parser.error("Write outside this repository; archive evidence after the source check")
    before = provenance(ROOT)
    if not args.allow_dirty and not before["clean_before_run"]:
        parser.error("Commit implementation before collecting formal evidence; --allow-dirty is development only")
    out.mkdir(parents=True, exist_ok=False)
    started = datetime.now(TZ)
    wall_started = time.perf_counter()
    meta = {"started_at": started.isoformat(), "status": "running", "source_before": before,
            "command": [sys.executable, *sys.argv], "cwd": str(ROOT),
            "python": sys.version, "platform": platform.platform(),
            "development_run": args.allow_dirty, "external_llm_tested": False,
            "actual_network_tested": False, "measured_latency_benchmark": False,
            "scope": "Actual CircuitBreaker methods with injected logical clock and deterministic provider outcome labels. Fixed primary-first routing, no EWMA/cache/randomness or real upstream calls.",
            "logical_clock_note": "Logical seconds are prescribed inputs, independent of elapsed wall time. Latency labels are inputs to record_success, not measured delays. snapshot() itself may transition an expired OPEN state to HALF_OPEN.",
            "not_tested": ["real upstream or GPU", "HTTP routing integration", "latency or throughput improvement", "multithreaded breaker races", "generation/permit isolation of late callbacks from previous OPEN cycles (not implemented by this breaker)", "distributed breaker coordination"],
            "phases": []}
    dump(out / "run.json", meta)
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
    for key in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "OPENAI_MODEL", "ARK_API_KEY", "DEEPSEEK_API_KEY", "REDIS_URL", "REDIS_TEST_URL", "PYTHONOPTIMIZE"):
        env.pop(key, None)
    try:
        for name, command in (("environment", [sys.executable, "-m", "pip", "freeze"]),
                              ("pytest", [sys.executable, "-m", "pytest", "-q"])):
            phase_start = datetime.now(TZ).isoformat()
            result = run_process_tree(command, cwd=ROOT, env=env, timeout=180)
            (out / f"{name}.stdout.txt").write_text(result.stdout, encoding="utf-8")
            (out / f"{name}.stderr.txt").write_text(result.stderr, encoding="utf-8")
            meta["phases"].append({"name": name, "command": command, "started_at": phase_start,
                                   "finished_at": datetime.now(TZ).isoformat(), "exit_code": result.returncode})
            dump(out / "run.json", meta)
            if result.returncode:
                raise RuntimeError(f"{name} failed: inspect retained stdout/stderr")
        cases = {}
        for kind in ("failure", "slow_success"):
            cases[kind] = {"disabled": run_variant(kind, False), "enabled": run_variant(kind, True)}
            dump(out / f"{kind}.json", cases[kind])
        probes = probe_capacity_trace()
        dump(out / "probe_capacity.json", probes)
        checks = evaluate_checks(cases, probes)
        meta["checks"] = checks
        meta["counts"] = {kind: {mode: result["counts"] for mode, result in variants.items()}
                          for kind, variants in cases.items()}
        if not checks or not all(checks.values()):
            raise RuntimeError("Controlled experiment invariant failed; inspect preserved traces")
        meta["status"] = "passed"
    except Exception as exc:
        meta.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        after = provenance(ROOT)
        unchanged = before["sha"] == after["sha"] and before["source_sha256"] == after["source_sha256"]
        meta.update(source_after=after, source_unchanged_during_run=unchanged,
                    finished_at=datetime.now(TZ).isoformat(), wall_duration_s=time.perf_counter() - wall_started)
        if not unchanged:
            meta.update(status="failed", source_error="Source SHA or file hashes changed during evidence collection")
        dump(out / "run.json", meta)
    print(json.dumps({"status": meta["status"], "report": str(out), "counts": meta.get("counts")}, ensure_ascii=False))
    return 0 if meta["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
