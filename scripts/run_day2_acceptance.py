"""Day2 full tests, failure EWMA trace and three-process bridge fault matrix.

Use --out outside both repositories when recording a formally clean bridge run;
then copy the resulting evidence folder into reports/runs for a separate commit.
All upstream traffic is loopback fixture traffic. No commercial API is invoked.
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import json
import locale
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from aigc_gateway.router import ModelProvider, ProviderSpec

TZ = timezone(timedelta(hours=8))


def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def git_metadata(root):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()
    status = git("status", "--porcelain")
    return {"sha": git("rev-parse", "HEAD"), "clean_before_run": not status, "status_before_run": status}


def run_process_tree(command, *, cwd, env, timeout):
    """Keep the bridge parent alive until its descendants are killed on timeout."""
    proc = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, encoding="utf-8", start_new_session=os.name != "nt",
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
        return subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)
    except subprocess.TimeoutExpired:
        if os.name == "nt":
            cleanup = subprocess.run(["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                                     capture_output=True, timeout=15)
            # Native Windows diagnostics do not inherit Python's UTF-8 mode.
            # Decode after capture so a localized message cannot crash a reader thread.
            native_encoding = locale.getencoding()
            stdout_text = cleanup.stdout.decode(native_encoding, errors="backslashreplace")
            stderr_text = cleanup.stderr.decode(native_encoding, errors="backslashreplace")
            detail = f"taskkill exit={cleanup.returncode} {stdout_text} {stderr_text}"
        else:
            os.killpg(proc.pid, signal.SIGKILL)
            detail = "Killed isolated process group"
        stdout, stderr = proc.communicate(timeout=15)
        return subprocess.CompletedProcess(command, 124, stdout, stderr + f"\nDeadline exceeded; {detail}\n")


async def failure_trace():
    rows = []
    for initial in (1.0, 1000.0):
        provider = ModelProvider(ProviderSpec("injected-failure", "fixture", "fast", base_latency_ms=1.0, failure_rate=1.0), seed=7)
        provider.ewma_latency_ms = initial
        samples = []
        for _ in range(5):
            before = provider.ewma_latency_ms
            try:
                await provider.complete("synthetic failure probe")
                raise AssertionError("The fixture must fail every attempt")
            except RuntimeError:
                pass
            after = provider.ewma_latency_ms
            assert after >= before, "A failure improved the provider's routing rank"
            samples.append({"before": before, "after": after})
        assert provider.failed_calls == 5
        provider.spec.failure_rate = 0
        success = await provider.complete("synthetic recovery probe")
        if initial == 1000:
            assert provider.ewma_latency_ms < samples[-1]["after"], "Successful observations must allow recovery"
        rows.append({"initial_ewma_ms": initial, "failure_samples": samples,
                     "successful_sample_ms": success["latency_ms"], "recovered_ewma_ms": provider.ewma_latency_ms,
                     "total_calls": provider.total_calls, "failed_calls": provider.failed_calls})
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", help="New evidence folder; must not exist")
    parser.add_argument("--cutflow-root", default=str(ROOT.parent / "CutFlow-Agent"))
    parser.add_argument("--cutflow-python", help="Interpreter with CutFlow's pinned dependencies")
    parser.add_argument("--allow-dirty", action="store_true", help="Development evidence only")
    parser.add_argument("--skip-tests", action="store_true", help="Record a skipped suite when development or a parent run supplies same-SHA full tests")
    args = parser.parse_args()
    cutflow = Path(args.cutflow_root).resolve()
    cutflow_python = Path(args.cutflow_python) if args.cutflow_python else cutflow / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if not cutflow_python.is_file():
        parser.error("CutFlow Python missing; create its documented environment or use --cutflow-python")
    now = datetime.now(TZ)
    meta = {"started_at": now.isoformat(), "gateway": git_metadata(ROOT), "cutflow": git_metadata(cutflow),
            "python": sys.version, "platform": platform.platform(), "status": "running",
            "external_llm_tested": False, "pytest_skipped": args.skip_tests, "bridge_cases": []}
    if not args.allow_dirty and not (meta["gateway"]["clean_before_run"] and meta["cutflow"]["clean_before_run"]):
        parser.error("Commit implementation in both checkouts first, or label development with --allow-dirty")
    out = Path(args.out).resolve() if args.out else ROOT / "reports/runs" / (now.strftime("%Y%m%dT%H%M%S%f%z") + "-day2-acceptance")
    out.mkdir(parents=True, exist_ok=False)
    dump(out / "run.json", meta)
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    for key in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "OPENAI_MODEL", "ARK_API_KEY", "DEEPSEEK_API_KEY"):
        env.pop(key, None)
    try:
        freeze = subprocess.run([sys.executable, "-m", "pip", "freeze"], capture_output=True, text=True, check=True)
        (out / "environment.txt").write_text(freeze.stdout, encoding="utf-8")
        if not args.skip_tests:
            tests = subprocess.run([sys.executable, "-m", "pytest", "-v"], cwd=ROOT, env=env,
                                   capture_output=True, text=True, encoding="utf-8", timeout=300)
            (out / "pytest_stdout.txt").write_text(tests.stdout + tests.stderr, encoding="utf-8")
            meta["pytest_exit_code"] = tests.returncode
            if tests.returncode:
                raise AssertionError("Full test suite failed; see pytest_stdout.txt")
        dump(out / "ewma_trace.json", asyncio.run(failure_trace()))
        for mode in ("healthy", "http_error", "invalid_json", "invalid_schema"):
            command = [str(cutflow_python), str(ROOT / "scripts/run_day2_e2e_bridge.py"),
                       "--cutflow-root", str(cutflow), "--fixture-mode", mode, "--out", str(out / mode)]
            child = run_process_tree(command, cwd=ROOT, env=env, timeout=180)
            (out / f"{mode}.stdout.txt").write_text(child.stdout, encoding="utf-8")
            (out / f"{mode}.stderr.txt").write_text(child.stderr, encoding="utf-8")
            entry = {"fixture_mode": mode, "exit_code": child.returncode, "report": f"{mode}/run.json"}
            meta["bridge_cases"].append(entry)
            if child.returncode:
                raise AssertionError(f"Bridge case {mode} failed; retained child diagnostics")
            report = json.loads((out / mode / "run.json").read_text(encoding="utf-8"))
            assert report["status"] == "passed"
            entry["status"] = report["status"]
            entry["upstream_request_count"] = report["upstream_request_count"]
            if mode != "healthy":
                assert report["expected_workflow_failure"] and report["no_fallback"] and report["no_video_export"]
            else:
                assert report["critic_passed"] and report["storyboard_shots"] == 3
        meta["status"] = "passed"
    except Exception as exc:
        meta.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        meta["finished_at"] = datetime.now(TZ).isoformat()
        dump(out / "run.json", meta)
    print(json.dumps({"status": meta["status"], "report": str(out), "bridge_cases": len(meta["bridge_cases"])}, ensure_ascii=False))


if __name__ == "__main__":
    main()
