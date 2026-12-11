"""Async AIGC Task Runtime: Bulkhead Isolation, Priority Queue, Backoff+Jitter, DLQ, and DAG Scheduler.

Models the exact backend challenges of Jianying / Jimeng / CapCut AIGC services:
- Bulkhead isolation prevents heavy T2V/I2V GPU tasks from starving fast LLM/TTS lanes
- Idempotent submission prevents duplicate GPU execution on network retry storms
- Exponential backoff with full jitter + Dead-Letter Queue handles flaky model workers
- Async DAG scheduler runs independent multi-modal branches concurrently (fan-out / fan-in)
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Awaitable, Callable

from .idempotency import IdempotencyStore


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    RETRYING = "RETRYING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    DEAD_LETTER = "DEAD_LETTER"


@dataclass
class AIGCJob:
    job_id: str
    lane: str  # t2v | i2v | tts | llm | render
    payload: dict[str, Any]
    priority: int = 5  # smaller = higher priority
    idempotency_key: str | None = None
    status: JobStatus = JobStatus.PENDING
    attempts: int = 0
    max_retries: int = 2
    created_at: float = field(default_factory=time.perf_counter)
    started_at: float | None = None
    finished_at: float | None = None
    result: dict[str, Any] | None = None
    error: str | None = None

    @property
    def elapsed_ms(self) -> float | None:
        if self.finished_at is None:
            return None
        return round((self.finished_at - self.created_at) * 1000.0, 2)

    def to_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "lane": self.lane,
            "priority": self.priority,
            "idempotency_key": self.idempotency_key,
            "status": self.status.value,
            "attempts": self.attempts,
            "elapsed_ms": self.elapsed_ms,
            "result": self.result,
            "error": self.error,
        }


JobHandler = Callable[[AIGCJob], Awaitable[dict[str, Any]]]


class AIGCTaskRuntime:
    """Async AIGC job execution engine with per-lane bulkhead concurrency isolation & DLQ."""

    def __init__(
        self,
        *,
        lane_limits: dict[str, int] | None = None,
        idempotency_store: IdempotencyStore | None = None,
        base_backoff_s: float = 0.015,
        seed: int = 42,
    ) -> None:
        self.lane_limits = lane_limits or {
            "t2v": 2,
            "i2v": 2,
            "tts": 6,
            "llm": 8,
            "render": 3,
        }
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self.idempotency_store = idempotency_store or IdempotencyStore(":memory:")
        self.base_backoff_s = base_backoff_s
        self._rng = random.Random(seed)
        self._handlers: dict[str, JobHandler] = {}
        self.jobs: dict[str, AIGCJob] = {}
        self._tasks: dict[str, asyncio.Task[dict[str, Any]]] = {}
        self.dead_letter_queue: list[AIGCJob] = []
        self.executions_started: int = 0
        self.replays_served: int = 0

    def register_handler(self, lane: str, handler: JobHandler) -> None:
        self._handlers[lane] = handler

    def _get_semaphore(self, lane: str) -> asyncio.Semaphore:
        sem = self._semaphores.get(lane)
        if sem is None:
            limit = self.lane_limits.get(lane, 4)
            sem = asyncio.Semaphore(limit)
            self._semaphores[lane] = sem
        return sem

    async def submit(
        self,
        lane: str,
        payload: dict[str, Any],
        *,
        priority: int = 5,
        idempotency_key: str | None = None,
        max_retries: int = 2,
    ) -> tuple[AIGCJob, str]:
        """Submits an async AIGC job; returns `(job, disposition)` where disposition is submitted|replayed|in_progress."""
        if lane not in self._handlers:
            raise KeyError(f"No handler registered for lane '{lane}'")

        proposed_id = f"job_{lane}_{uuid.uuid4().hex[:10]}"
        if idempotency_key:
            res = self.idempotency_store.reserve_or_get(
                idempotency_key, {"lane": lane, "payload": payload}, proposed_id
            )
            if res.outcome == "replayed":
                self.replays_served += 1
                existing = self.jobs.get(res.job_id)
                if existing is not None:
                    return existing, "replayed"
                replayed = AIGCJob(
                    job_id=res.job_id,
                    lane=lane,
                    payload=payload,
                    idempotency_key=idempotency_key,
                    status=JobStatus.SUCCEEDED,
                    result=res.response,
                )
                return replayed, "replayed"
            if res.outcome == "in_progress":
                self.replays_served += 1
                return self.jobs[res.job_id], "in_progress"
            job_id = res.job_id
        else:
            job_id = proposed_id

        job = AIGCJob(
            job_id=job_id,
            lane=lane,
            payload=payload,
            priority=priority,
            idempotency_key=idempotency_key,
            max_retries=max_retries,
        )
        self.jobs[job_id] = job
        self._tasks[job_id] = asyncio.create_task(self._execute_job(job))
        return job, "submitted"

    async def wait_job(self, job_id: str) -> AIGCJob:
        task = self._tasks.get(job_id)
        if task is not None:
            try:
                await task
            except Exception:
                pass
        return self.jobs[job_id]

    async def _execute_job(self, job: AIGCJob) -> dict[str, Any]:
        sem = self._get_semaphore(job.lane)
        handler = self._handlers[job.lane]
        self.executions_started += 1

        async with sem:
            job.started_at = time.perf_counter()
            for attempt in range(job.max_retries + 1):
                job.attempts = attempt + 1
                job.status = JobStatus.RUNNING if attempt == 0 else JobStatus.RETRYING
                try:
                    output = await handler(job)
                    job.result = output
                    job.status = JobStatus.SUCCEEDED
                    job.finished_at = time.perf_counter()
                    if job.idempotency_key:
                        self.idempotency_store.mark_completed(job.idempotency_key, output)
                    return output
                except Exception as exc:
                    job.error = str(exc)
                    if attempt < job.max_retries:
                        # Full jitter exponential backoff
                        cap = self.base_backoff_s * (2 ** attempt)
                        await asyncio.sleep(self._rng.uniform(0.002, cap))
                    else:
                        job.status = JobStatus.DEAD_LETTER
                        job.finished_at = time.perf_counter()
                        self.dead_letter_queue.append(job)
                        if job.idempotency_key:
                            self.idempotency_store.mark_failed(job.idempotency_key)
                        raise
        raise RuntimeError("Unreachable execution state")


@dataclass
class DAGNode:
    node_id: str
    lane: str
    payload: dict[str, Any] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)


class DAGCycleError(ValueError):
    """Raised when an AIGC workflow DAG contains a dependency cycle."""


class AsyncDAGScheduler:
    """Topological validator and parallel fan-out/fan-in executor for AIGC pipelines."""

    def __init__(self, runtime: AIGCTaskRuntime) -> None:
        self.runtime = runtime

    @staticmethod
    def topological_order(nodes: list[DAGNode]) -> list[str]:
        """Validates acyclicity using Kahn's algorithm and returns topological order."""
        by_id = {n.node_id: n for n in nodes}
        indegree: dict[str, int] = {n.node_id: 0 for n in nodes}
        adj: dict[str, list[str]] = {n.node_id: [] for n in nodes}

        for node in nodes:
            for dep in node.depends_on:
                if dep not in by_id:
                    raise KeyError(f"DAG node '{node.node_id}' depends on unknown node '{dep}'")
                adj[dep].append(node.node_id)
                indegree[node.node_id] += 1

        q = deque([nid for nid, deg in indegree.items() if deg == 0])
        order: list[str] = []
        while q:
            curr = q.popleft()
            order.append(curr)
            for nxt in adj[curr]:
                indegree[nxt] -= 1
                if indegree[nxt] == 0:
                    q.append(nxt)

        if len(order) != len(nodes):
            raise DAGCycleError("Cycle detected in AIGC DAG specification.")
        return order

    async def execute_parallel(self, nodes: list[DAGNode]) -> dict[str, Any]:
        """Executes all ready DAG nodes concurrently as soon as dependencies satisfy."""
        self.topological_order(nodes)
        t0 = time.perf_counter()
        events: dict[str, asyncio.Event] = {n.node_id: asyncio.Event() for n in nodes}
        results: dict[str, dict[str, Any]] = {}
        node_timings: dict[str, float] = {}

        async def _run_node(node: DAGNode) -> None:
            for dep in node.depends_on:
                await events[dep].wait()
            dep_outputs = {dep: results[dep] for dep in node.depends_on}
            merged_payload = dict(node.payload)
            merged_payload["upstream"] = dep_outputs
            n_t0 = time.perf_counter()
            job, _ = await self.runtime.submit(node.lane, merged_payload)
            done_job = await self.runtime.wait_job(job.job_id)
            if done_job.status != JobStatus.SUCCEEDED:
                raise RuntimeError(f"DAG node '{node.node_id}' failed: {done_job.error}")
            results[node.node_id] = done_job.result or {}
            node_timings[node.node_id] = round((time.perf_counter() - n_t0) * 1000.0, 2)
            events[node.node_id].set()

        await asyncio.gather(*(_run_node(n) for n in nodes))
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            "mode": "parallel_dag",
            "wall_time_ms": wall_ms,
            "sum_node_time_ms": round(sum(node_timings.values()), 2),
            "node_timings_ms": node_timings,
            "results": results,
        }

    async def execute_serial(self, nodes: list[DAGNode]) -> dict[str, Any]:
        """Baseline topological serial execution for speedup benchmarking."""
        order = self.topological_order(nodes)
        by_id = {n.node_id: n for n in nodes}
        t0 = time.perf_counter()
        results: dict[str, dict[str, Any]] = {}
        node_timings: dict[str, float] = {}

        for nid in order:
            node = by_id[nid]
            dep_outputs = {dep: results[dep] for dep in node.depends_on}
            merged_payload = dict(node.payload)
            merged_payload["upstream"] = dep_outputs
            n_t0 = time.perf_counter()
            job, _ = await self.runtime.submit(node.lane, merged_payload)
            done_job = await self.runtime.wait_job(job.job_id)
            if done_job.status != JobStatus.SUCCEEDED:
                raise RuntimeError(f"DAG node '{node.node_id}' failed: {done_job.error}")
            results[nid] = done_job.result or {}
            node_timings[nid] = round((time.perf_counter() - n_t0) * 1000.0, 2)

        wall_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            "mode": "serial_baseline",
            "wall_time_ms": wall_ms,
            "sum_node_time_ms": round(sum(node_timings.values()), 2),
            "node_timings_ms": node_timings,
            "results": results,
        }
