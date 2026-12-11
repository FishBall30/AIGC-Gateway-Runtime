"""Final local-only acceptance: load, all HTTP failure modes, Lua and chaos.

The load phase owns the full pytest run. The Day2 bridge phase explicitly skips
its duplicate suite while linking to that same-code test evidence. Output must
stay outside both repositories until all clean-SHA experiments have completed.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

from run_day2_acceptance import run_process_tree

ROOT = Path(__file__).resolve().parents[1]
TZ = timezone(timedelta(hours=8))


def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def provenance(root):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()
    status = git("status", "--porcelain")
    paths = [p for folder in ("src", "scripts", "tests") for p in (root / folder).rglob("*")
             if p.is_file() and p.suffix in {".py", ".lua"}]
    paths += [root / "requirements-repro.txt", root / "pyproject.toml"]
    return {"sha": git("rev-parse", "HEAD"), "clean_before_run": not status, "status_before_run": status,
            "source_sha256": {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--cutflow-root", type=Path, default=ROOT.parent / "CutFlow-Agent")
    parser.add_argument("--allow-dirty", action="store_true", help="Labelled development run only")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Run without -O/PYTHONOPTIMIZE so acceptance assertions remain active")
    cutflow = args.cutflow_root.resolve()
    now = datetime.now(TZ)
    out = (args.out or ROOT.parent.parent / "final_evidence_staging" / (now.strftime("%Y%m%dT%H%M%S%f%z") + "-gateway-final")).resolve()
    if out.is_relative_to(ROOT) or out.is_relative_to(cutflow):
        parser.error("Use an output folder outside both repos; archive it after all phases finish")
    meta = {"started_at": now.isoformat(), "status": "running", "gateway": provenance(ROOT),
            "cutflow": provenance(cutflow), "python": sys.version, "platform": platform.platform(),
            "external_llm_tested": False, "actual_redis_server_tested": False,
            "phases": [], "full_test_evidence": "load200/pytest_stdout.txt",
            "test_deduplication": "Full pytest runs in load200; bridge reuses the same unchanged code SHA and explicitly skips a duplicate suite."}
    if not args.allow_dirty and not (meta["gateway"]["clean_before_run"] and meta["cutflow"]["clean_before_run"]):
        parser.error("Commit both implementations before final evidence; --allow-dirty is development only")
    out.mkdir(parents=True, exist_ok=False)
    dump(out / "run.json", meta)
    env = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8"}
    for key in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "OPENAI_MODEL", "ARK_API_KEY", "DEEPSEEK_API_KEY", "REDIS_URL", "REDIS_TEST_URL", "PYTHONOPTIMIZE"):
        env.pop(key, None)

    def phase(name, args_list, timeout=300):
        started = datetime.now(TZ).isoformat()
        result = run_process_tree([sys.executable, *args_list], cwd=ROOT, env=env, timeout=timeout)
        (out / f"{name}.stdout.txt").write_text(result.stdout, encoding="utf-8")
        (out / f"{name}.stderr.txt").write_text(result.stderr, encoding="utf-8")
        meta["phases"].append({"name": name, "started_at": started, "finished_at": datetime.now(TZ).isoformat(),
                              "command": ["python", *map(str, args_list)], "exit_code": result.returncode})
        dump(out / "run.json", meta)
        if result.returncode:
            raise RuntimeError(f"{name} failed with exit {result.returncode}; inspect retained stdout/stderr")
        return result.stdout

    try:
        dirty_flag = ["--allow-dirty"] if args.allow_dirty else []
        phase("load200", ["scripts/run_day3_load_200.py", "--out", str(out / "load200"), *dirty_flag])
        load = json.loads((out / "load200/run.json").read_text(encoding="utf-8"))
        assert all(load["checks"].values()), "The 200-connection acceptance checks did not pass"
        phase("bridge_matrix", ["scripts/run_day2_acceptance.py", "--out", str(out / "bridge_matrix"),
                               "--cutflow-root", str(cutflow), "--skip-tests", *dirty_flag])
        bridge = json.loads((out / "bridge_matrix/run.json").read_text(encoding="utf-8"))
        assert bridge["status"] == "passed" and len(bridge["bridge_cases"]) == 4
        lua_output = phase("lua_contract", ["scripts/verify_redis_lua.py", "--backend", "fake"])
        meta["lua_contract"] = json.loads(lua_output)
        phase("chaos", ["-m", "aigc_gateway.cli", "bench", "--out", str(out / "chaos.json")])
        chaos = json.loads((out / "chaos.json").read_text(encoding="utf-8"))
        exp = {x["experiment"]: x for x in chaos["experiments"]}
        idem = exp["exp3_idempotency_storm"]
        checks = {
            "four_chaos_experiments": len(exp) == 4,
            "six_dag_nodes": len(exp["exp1_dag_parallel_speedup"]["parallel_node_timings_ms"]) == 6,
            "both_chaos_modes_successful": all(exp["exp2_chaos_circuit_breaker"][mode]["success_rate"] == 1
                  for mode in ("without_circuit_breaker", "with_circuit_breaker")),
            "fifty_requests_one_mock_execution": idem["concurrent_requests"] == 50 and idem["unique_job_ids"] == 1 and idem["actual_gpu_executions"] == 1,
            "replay_and_conflict": idem["post_complete_replay_disposition"] == "replayed" and idem["replay_job_id_matches"] and idem["payload_conflict_409_caught"],
        }
        meta["functional_checks"] = checks
        meta["benchmark_scope"] = "Real local scheduling and sockets; simulated sleep providers and mock handler execution counter, no real GPU billing. Timing ratios are observations, not an SLO."
        assert all(checks.values()), "A functional benchmark invariant failed"
        after = {"gateway": provenance(ROOT), "cutflow": provenance(cutflow)}
        for repo in ("gateway", "cutflow"):
            assert meta[repo]["sha"] == after[repo]["sha"]
            assert meta[repo]["source_sha256"] == after[repo]["source_sha256"], "Sources changed while collecting evidence"
        meta.update(status="passed", source_unchanged_during_run=True)
    except Exception as exc:
        meta.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        meta["finished_at"] = datetime.now(TZ).isoformat()
        dump(out / "run.json", meta)
    print(json.dumps({"status": meta["status"], "report": str(out), "phases": len(meta["phases"])}, ensure_ascii=False))


if __name__ == "__main__":
    main()
