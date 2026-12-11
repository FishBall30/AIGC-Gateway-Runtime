import asyncio
from pathlib import Path

import pytest

from aigc_gateway.idempotency import IdempotencyConflictError, IdempotencyStore
from aigc_gateway.task_runtime import AIGCJob, AIGCTaskRuntime, AsyncDAGScheduler, DAGCycleError, DAGNode, JobStatus


def test_idempotency_store_replay_and_conflict(tmp_path: Path):
    store = IdempotencyStore(tmp_path / "idem.db")
    r1 = store.reserve_or_get("key_1", {"prompt": "sunset"}, "job_1")
    assert r1.outcome == "acquired" and r1.job_id == "job_1"

    r2 = store.reserve_or_get("key_1", {"prompt": "sunset"}, "job_2")
    assert r2.outcome == "in_progress" and r2.job_id == "job_1"

    store.mark_completed("key_1", {"uri": "oss://v1.mp4"})
    r3 = store.reserve_or_get("key_1", {"prompt": "sunset"}, "job_3")
    assert r3.outcome == "replayed" and r3.response == {"uri": "oss://v1.mp4"}

    with pytest.raises(IdempotencyConflictError):
        store.reserve_or_get("key_1", {"prompt": "DIFFERENT"}, "job_4")
    store.close()


def test_dag_cycle_detection_and_parallel_speedup():
    async def _run():
        rt = AIGCTaskRuntime(lane_limits={"t2v": 4, "llm": 4, "render": 2})

        async def _work(ms: float, job: AIGCJob):
            await asyncio.sleep(ms / 1000.0)
            return {"ok": True}

        rt.register_handler("llm", lambda j: _work(20.0, j))
        rt.register_handler("t2v", lambda j: _work(60.0, j))
        rt.register_handler("render", lambda j: _work(20.0, j))
        sched = AsyncDAGScheduler(rt)

        # Cycle detection
        cyclic = [DAGNode("a", "llm", depends_on=["b"]), DAGNode("b", "llm", depends_on=["a"])]
        with pytest.raises(DAGCycleError):
            sched.topological_order(cyclic)

        # Parallel fan-out speedup
        dag = [
            DAGNode("plan", "llm"),
            DAGNode("s1", "t2v", depends_on=["plan"]),
            DAGNode("s2", "t2v", depends_on=["plan"]),
            DAGNode("s3", "t2v", depends_on=["plan"]),
            DAGNode("merge", "render", depends_on=["s1", "s2", "s3"]),
        ]
        ser = await sched.execute_serial(dag)
        par = await sched.execute_parallel(dag)
        assert par["wall_time_ms"] < ser["wall_time_ms"] * 0.75
        rt.idempotency_store.close()

    asyncio.run(_run())


def test_dlq_after_retries_exhausted():
    async def _run():
        rt = AIGCTaskRuntime(base_backoff_s=0.005)

        async def _always_fail(job: AIGCJob):
            raise RuntimeError("GPU OOM")

        rt.register_handler("t2v", _always_fail)
        job, disp = await rt.submit("t2v", {"p": "oom"}, idempotency_key="k_fail", max_retries=2)
        assert disp == "submitted"
        done = await rt.wait_job(job.job_id)
        assert done.status == JobStatus.DEAD_LETTER
        assert done.attempts == 3
        assert len(rt.dead_letter_queue) == 1
        rt.idempotency_store.close()

    asyncio.run(_run())
