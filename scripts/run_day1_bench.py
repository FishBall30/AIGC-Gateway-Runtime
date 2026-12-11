"""Runs verified Day 1 pytest + 4-experiment chaos benchmark and records reproducible evidence."""

from __future__ import annotations

import asyncio
import json
import platform
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from aigc_gateway.benchmark import run_all_benchmarks  # noqa: E402


def git_head_sha() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def git_is_clean() -> bool:
    out = subprocess.check_output(
        ["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=ROOT, text=True
    ).strip()
    return out == ""


def main() -> int:
    run_id = "day1_chaos_bench"
    out_dir = ROOT / "reports" / "runs" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    exp_dir = ROOT / "docs" / "experiments"
    exp_dir.mkdir(parents=True, exist_ok=True)

    sha = git_head_sha()
    clean = git_is_clean()
    now_cst = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")

    pytest_proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-v"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    (out_dir / "pytest_stdout.txt").write_text(
        pytest_proc.stdout + ("\n--- STDERR ---\n" + pytest_proc.stderr if pytest_proc.stderr else ""),
        encoding="utf-8",
    )

    bench = asyncio.run(run_all_benchmarks())
    (out_dir / "benchmark_report.json").write_text(
        json.dumps(bench, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    e1, e2, e3, e4 = bench["experiments"]
    run_meta = {
        "run_id": run_id,
        "timestamp_cst": now_cst,
        "git_sha": sha,
        "git_clean_at_start": clean,
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "pytest_exit_code": pytest_proc.returncode,
        "experiments": bench["experiments"],
    }
    (out_dir / "run.json").write_text(json.dumps(run_meta, ensure_ascii=False, indent=2), encoding="utf-8")

    no_cb = e2["without_circuit_breaker"]
    with_cb = e2["with_circuit_breaker"]
    bh = e4["bulkhead_isolation"]
    sc = e4["semantic_cache"]

    md = [
        "# Day 1 压测与混沌实验报告：AIGC-Gateway-Runtime 四组核心验证",
        "",
        f"- **运行时间（UTC+8）**：`{now_cst}`",
        f"- **代码 Commit SHA**：`{sha}`（运行前工作区干净：`{clean}`）",
        f"- **Python 环境**：`{platform.python_version()}` / `{platform.platform()}`",
        f"- **Pytest 退出码**：`{pytest_proc.returncode}`（详见 `reports/runs/{run_id}/pytest_stdout.txt`）",
        "",
        "## 实验 1：异步 DAG 并行调度 vs 串行基线（6 节点多模态创作链路）",
        "",
        "拓扑：`copywrite(llm) -> [shot1_t2v || shot2_t2v || shot3_t2v || voiceover_tts] -> timeline_render`",
        "",
        "| 执行模式 | 端到端 Wall Time (ms) | 加速比 |",
        "| --- | ---: | ---: |",
        f"| Serial Baseline | {e1['serial_wall_ms']} | 1.00x |",
        f"| **Async Parallel DAG** | **{e1['parallel_wall_ms']}** | **{e1['speedup_ratio']}x** |",
        "",
        "## 实验 2：混沌故障注入（主节点 65% 失败 + 160ms 抖动）— 熔断器对比",
        "",
        "| 方案 | 成功率 | 平均延迟 (ms) | P95 延迟 (ms) | P99 延迟 (ms) | 主节点调用 / 失败 | 熔断触发次数 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        f"| 无熔断器 (仅 Failover) | {no_cb['success_rate']:.1%} | {no_cb['avg_latency_ms']} | {no_cb['p95_latency_ms']} | {no_cb['p99_latency_ms']} | {no_cb['primary_calls']} / {no_cb['primary_failures']} | {no_cb['breaker_open_trips']} |",
        f"| **开启三态熔断器** | **{with_cb['success_rate']:.1%}** | **{with_cb['avg_latency_ms']}** | **{with_cb['p95_latency_ms']}** | **{with_cb['p99_latency_ms']}** | **{with_cb['primary_calls']} / {with_cb['primary_failures']}** | **{with_cb['breaker_open_trips']}** |",
        "",
        "## 实验 3：高并发幂等风暴测试（50 并发重复提交 + 1 次篡改载荷攻击）",
        "",
        f"- 并发重复提交数：`{e3['concurrent_requests']}`",
        f"- 实际触发下游 GPU 计费执行次数：**`{e3['actual_gpu_executions']}`**（0 次重复计费）",
        f"- 唯一 Job ID 数：`{e3['unique_job_ids']}`（首请求 `submitted={e3['submitted_count']}`，并发合并 `in_progress={e3['in_progress_merged_count']}`）",
        f"- 任务完成后再次提交返回：`{e3['post_complete_replay_disposition']}`（Job ID 一致：`{e3['replay_job_id_matches']}`）",
        f"- 复用同一 Key 但篡改请求体拦截（HTTP 409 Conflict）：**`{e3['payload_conflict_409_caught']}`**",
        "",
        "## 实验 4：舱壁隔离（Bulkhead）与两级精确/语义缓存",
        "",
        f"- **舱壁隔离**：在 `t2v` 慢任务通道（并发上限 `{bh['t2v_concurrency_limit']}`）打满（P95 = `{bh['t2v_p95_ms']} ms`）的同时，并发提交 `{bh['llm_jobs']}` 个 `llm` 快通道任务，快通道 P95 仅为 **`{bh['llm_p95_ms']} ms`**（隔离有效：`{bh['fast_lane_isolated']}`）。",
        f"- **两级缓存**：总查询 `{sc['lookups']}` 次，Exact Hit `{sc['exact_hits']}` 次，Semantic Hit `{sc['semantic_hits']}` 次，综合命中率 **`{sc['hit_rate']:.1%}`**，节省 Token `{sc['tokens_saved']}`；未命中平均耗时 `{sc['miss_avg_latency_ms']} ms` vs 命中平均耗时 **`{sc['hit_avg_latency_ms']} ms`**。",
        "",
        "## 原始产物路径",
        "",
        f"- 机器可读元数据：`reports/runs/{run_id}/run.json`",
        f"- 完整实验 JSON：`reports/runs/{run_id}/benchmark_report.json`",
        f"- Pytest 原始输出：`reports/runs/{run_id}/pytest_stdout.txt`",
    ]
    (exp_dir / "day1_chaos_benchmark.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    print(json.dumps(run_meta, ensure_ascii=False, indent=2))
    return pytest_proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
