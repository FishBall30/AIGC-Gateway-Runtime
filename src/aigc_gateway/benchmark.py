"""4-Experiment Reproducible Chaos & Performance Benchmark Suite for AIGC-Gateway-Runtime.

Experiment 1: Serial vs Async Parallel DAG Execution Speedup
Experiment 2: Chaos Failover (65% Primary Failure + 200ms Spike) - No Breaker vs Circuit Breaker
Experiment 3: Idempotency Storm (50 Concurrent Retries + 1 Payload Conflict Attack)
Experiment 4: Bulkhead Isolation (Slow T2V Saturation vs Fast LLM Lane) & Two-Tier Semantic Cache
"""

from __future__ import annotations

import asyncio
import statistics
import time
from typing import Any

from .idempotency import IdempotencyConflictError, IdempotencyStore
from .router import AIInferenceGateway, ModelProvider, ProviderSpec
from .semantic_cache import TwoTierSemanticCache
from .task_runtime import AIGCJob, AIGCTaskRuntime, AsyncDAGScheduler, DAGNode, JobStatus


def _pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(len(s) * p))
    return round(s[idx], 2)


async def exp1_dag_speedup() -> dict[str, Any]:
    """Compares serial vs async fan-out DAG execution on a 6-node creative AIGC pipeline."""
    runtime = AIGCTaskRuntime(lane_limits={"llm": 4, "t2v": 4, "tts": 4, "render": 2})

    async def _timed(ms: float, job: AIGCJob) -> dict[str, Any]:
        await asyncio.sleep(ms / 1000.0)
        return {"ok": True, "lane": job.lane, "simulated_ms": ms}

    runtime.register_handler("llm", lambda j: _timed(35.0, j))
    runtime.register_handler("t2v", lambda j: _timed(90.0, j))
    runtime.register_handler("tts", lambda j: _timed(55.0, j))
    runtime.register_handler("render", lambda j: _timed(40.0, j))

    nodes = [
        DAGNode("copywrite", "llm", {"task": "script"}),
        DAGNode("shot1_t2v", "t2v", {"shot": 1}, depends_on=["copywrite"]),
        DAGNode("shot2_t2v", "t2v", {"shot": 2}, depends_on=["copywrite"]),
        DAGNode("shot3_t2v", "t2v", {"shot": 3}, depends_on=["copywrite"]),
        DAGNode("voiceover_tts", "tts", {"voice": "warm"}, depends_on=["copywrite"]),
        DAGNode("timeline_render", "render", {}, depends_on=["shot1_t2v", "shot2_t2v", "shot3_t2v", "voiceover_tts"]),
    ]

    scheduler = AsyncDAGScheduler(runtime)
    serial_res = await scheduler.execute_serial(nodes)
    parallel_res = await scheduler.execute_parallel(nodes)
    speedup = round(serial_res["wall_time_ms"] / max(1.0, parallel_res["wall_time_ms"]), 2)
    runtime.idempotency_store.close()
    return {
        "experiment": "exp1_dag_parallel_speedup",
        "nodes": len(nodes),
        "serial_wall_ms": serial_res["wall_time_ms"],
        "parallel_wall_ms": parallel_res["wall_time_ms"],
        "speedup_ratio": speedup,
        "parallel_node_timings_ms": parallel_res["node_timings_ms"],
    }


async def exp2_chaos_circuit_breaker() -> dict[str, Any]:
    """Compares gateway latency & resilience under 65% primary failure + 160ms latency spike."""
    results: dict[str, Any] = {}
    for mode, enable_cb in (("without_circuit_breaker", False), ("with_circuit_breaker", True)):
        primary = ModelProvider(
            ProviderSpec(
                "primary-degraded",
                "doubao-pro",
                "pro",
                base_latency_ms=20.0,
                failure_rate=0.65,
                extra_spike_latency_ms=160.0,
            ),
            seed=7,
        )
        backup = ModelProvider(
            ProviderSpec(
                "backup-healthy",
                "deepseek-pro",
                "pro",
                base_latency_ms=18.0,
                failure_rate=0.0,
            ),
            seed=8,
        )
        gw = AIInferenceGateway(
            [primary, backup],
            enable_circuit_breaker=enable_cb,
            breaker_failure_threshold=0.4,
            breaker_slow_ms=100.0,
            breaker_recovery_s=5.0,
        )
        latencies: list[float] = []
        ok_count = 0
        for i in range(40):
            t0 = time.perf_counter()
            resp = await gw.chat_completions(
                tenant_id="bench_tenant",
                prompt=f"请规划第 {i} 个 15 秒短视频分镜脚本",
                model="pro",
                use_cache=False,
            )
            latencies.append((time.perf_counter() - t0) * 1000.0)
            if resp.ok:
                ok_count += 1
        results[mode] = {
            "requests": 40,
            "success_rate": round(ok_count / 40, 4),
            "avg_latency_ms": round(statistics.mean(latencies), 2),
            "p50_latency_ms": _pct(latencies, 0.50),
            "p95_latency_ms": _pct(latencies, 0.95),
            "p99_latency_ms": _pct(latencies, 0.99),
            "primary_calls": primary.total_calls,
            "primary_failures": primary.failed_calls,
            "backup_calls": backup.total_calls,
            "breaker_open_trips": gw.breakers["primary-degraded"].open_trips,
        }
    return {"experiment": "exp2_chaos_circuit_breaker", **results}


async def exp3_idempotency_storm() -> dict[str, Any]:
    """Fires 50 concurrent retries with identical Idempotency-Key + 1 mutated payload attack."""
    runtime = AIGCTaskRuntime(idempotency_store=IdempotencyStore(":memory:"))
    gpu_billings = 0

    async def _t2v_handler(job: AIGCJob) -> dict[str, Any]:
        nonlocal gpu_billings
        gpu_billings += 1
        await asyncio.sleep(0.04)
        return {"video_uri": f"oss://t2v/{job.job_id}.mp4", "billed_units": 1}

    runtime.register_handler("t2v", _t2v_handler)
    payload = {"prompt": "海边日落4K航拍", "duration_s": 5}
    idem_key = "idem_t2v_storm_001"

    submissions = await asyncio.gather(
        *[runtime.submit("t2v", payload, idempotency_key=idem_key) for _ in range(50)]
    )
    dispositions = [disp for _, disp in submissions]
    unique_job_ids = {job.job_id for job, _ in submissions}
    main_job = await runtime.wait_job(next(iter(unique_job_ids)))

    # Post-completion replay check
    replay_job, replay_disp = await runtime.submit("t2v", payload, idempotency_key=idem_key)

    # Mutated payload with same Idempotency-Key MUST raise 409 conflict
    conflict_caught = False
    try:
        await runtime.submit("t2v", {"prompt": "篡改后的不同视频提示词", "duration_s": 10}, idempotency_key=idem_key)
    except IdempotencyConflictError:
        conflict_caught = True

    runtime.idempotency_store.close()
    return {
        "experiment": "exp3_idempotency_storm",
        "concurrent_requests": 50,
        "unique_job_ids": len(unique_job_ids),
        "actual_gpu_executions": gpu_billings,
        "submitted_count": dispositions.count("submitted"),
        "in_progress_merged_count": dispositions.count("in_progress"),
        "post_complete_replay_disposition": replay_disp,
        "replay_job_id_matches": replay_job.job_id == main_job.job_id,
        "payload_conflict_409_caught": conflict_caught,
        "final_status": main_job.status.value,
    }


async def exp4_bulkhead_and_semantic_cache() -> dict[str, Any]:
    """Tests Bulkhead isolation under T2V saturation + Two-Tier Exact/Semantic Cache savings."""
    # Part A: Bulkhead Isolation
    runtime = AIGCTaskRuntime(lane_limits={"t2v": 2, "llm": 6})

    async def _slow_t2v(job: AIGCJob) -> dict[str, Any]:
        await asyncio.sleep(0.12)
        return {"ok": True}

    async def _fast_llm(job: AIGCJob) -> dict[str, Any]:
        await asyncio.sleep(0.012)
        return {"ok": True}

    runtime.register_handler("t2v", _slow_t2v)
    runtime.register_handler("llm", _fast_llm)

    async def _run_t2v(idx: int) -> float:
        t0 = time.perf_counter()
        job, _ = await runtime.submit("t2v", {"idx": idx})
        await runtime.wait_job(job.job_id)
        return (time.perf_counter() - t0) * 1000.0

    async def _run_llm(idx: int) -> float:
        t0 = time.perf_counter()
        job, _ = await runtime.submit("llm", {"idx": idx})
        await runtime.wait_job(job.job_id)
        return (time.perf_counter() - t0) * 1000.0

    t2v_coros = [_run_t2v(i) for i in range(8)]
    llm_coros = [_run_llm(i) for i in range(12)]
    all_lat = await asyncio.gather(*t2v_coros, *llm_coros)
    t2v_lat = all_lat[:8]
    llm_lat = all_lat[8:]
    runtime.idempotency_store.close()

    # Part B: Two-Tier Semantic Cache benchmark
    providers = [
        ModelProvider(ProviderSpec("fast-1", "doubao-lite", "fast", base_latency_ms=24.0, cost_per_1k_tokens=0.001), seed=9)
    ]
    cache = TwoTierSemanticCache(max_entries=128, ttl_seconds=120.0, semantic_threshold=0.80)
    gw = AIInferenceGateway(providers, cache=cache)

    workload = [
        # 5 seed prompts
        "帮我把海边日落旅行素材剪成12秒治愈Vlog配温暖旁白",
        "把咖啡探店拉花素材剪成10秒胶片风短视频加字幕",
        "为无线降噪耳机写一段15秒电商种草口播文案",
        "把都市霓虹夜景剪成高燃卡点短视频快节奏",
        "把萌宠橘猫晒太阳视频配一段温柔治愈旁白",
    ] * 2 + [
        # 5 exact repeats + 5 close semantic paraphrases
        "帮我把海边日落旅行素材剪成12秒治愈Vlog配温暖旁白 ",
        "帮我把海边日落旅行素材剪成12秒治愈Vlog配温暖旁白吧",
        "把咖啡探店拉花素材剪成10秒胶片风短视频加字幕呀",
        "为无线降噪耳机写一段15秒电商种草口播文案吧",
        "把都市霓虹夜景剪成高燃卡点短视频快节奏版",
        "把萌宠橘猫晒太阳视频配一段温柔治愈旁白呀",
        # 4 totally distinct prompts
        "写一段校园毕业季梧桐林荫道怀旧字幕",
        "生成16:9雪山公路无人机航拍史诗感开场词",
        "给火锅沸腾探店视频写一段烟火气吃播解说",
        "帮我优化护肤精华液滴管特写微距种草文案",
    ]

    miss_lats: list[float] = []
    hit_lats: list[float] = []
    for prompt in workload:
        t0 = time.perf_counter()
        resp = await gw.chat_completions(tenant_id="cache_bench", prompt=prompt, model="fast", use_cache=True)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if resp.data.get("cache_hit") == "miss":
            miss_lats.append(elapsed_ms)
        else:
            hit_lats.append(elapsed_ms)

    return {
        "experiment": "exp4_bulkhead_and_semantic_cache",
        "bulkhead_isolation": {
            "t2v_concurrency_limit": 2,
            "t2v_jobs": len(t2v_lat),
            "t2v_p95_ms": _pct(t2v_lat, 0.95),
            "llm_concurrency_limit": 6,
            "llm_jobs": len(llm_lat),
            "llm_p95_ms": _pct(llm_lat, 0.95),
            "fast_lane_isolated": _pct(llm_lat, 0.95) < _pct(t2v_lat, 0.50),
        },
        "semantic_cache": {
            **cache.stats(),
            "miss_avg_latency_ms": round(statistics.mean(miss_lats), 2) if miss_lats else 0.0,
            "hit_avg_latency_ms": round(statistics.mean(hit_lats), 3) if hit_lats else 0.0,
        },
    }


async def run_all_benchmarks() -> dict[str, Any]:
    e1 = await exp1_dag_speedup()
    e2 = await exp2_chaos_circuit_breaker()
    e3 = await exp3_idempotency_storm()
    e4 = await exp4_bulkhead_and_semantic_cache()
    return {
        "benchmark": "aigc_gateway_runtime_chaos_v1",
        "experiments": [e1, e2, e3, e4],
    }
