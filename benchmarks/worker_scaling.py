import asyncio
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.models.job import Job, JobStatus

BENCH_COMPOSE_FILE = str(Path(__file__).resolve().parent / "docker-compose.bench.yml")
BENCH_PROJECT = "taskflow_bench"
BENCH_API_URL = os.getenv("BENCH_API_URL", "http://127.0.0.1:18000")
BENCH_DB_URL = os.getenv(
    "BENCH_DB_URL",
    "postgresql+asyncpg://taskflow:taskflow_password@127.0.0.1:15432/taskflow_bench",
)
RESULTS_DIR = Path(__file__).resolve().parent / "results"


def _compose(args: list[str], env_extra: dict[str, str] | None = None) -> None:
    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    cmd = ["docker", "compose", "-p", BENCH_PROJECT, "-f", BENCH_COMPOSE_FILE, *args]
    subprocess.run(cmd, env=env, check=True)


def _percentile(sorted_vals: list[float], q: float) -> float | None:
    if not sorted_vals:
        return None
    idx = min(len(sorted_vals) - 1, max(0, int(round(q * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 4)


async def _run_batch(
    *,
    label: str,
    workers: int,
    concurrency: int,
    batch_size: int = 60,
    duration_s: float = 0.5,
) -> dict[str, Any]:
    # Stop workers first so all jobs are admitted cleanly before worker start,
    # keeping starting conditions comparable across configurations.
    _compose(["stop", "worker"])
    _compose(["up", "-d", "--no-build", "--scale", "api=1", "api", "nginx", "scheduler"])
    await asyncio.sleep(3.0)

    engine = create_async_engine(BENCH_DB_URL, pool_size=5, max_overflow=5)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    job_ids: list[str] = []
    admit_start = time.perf_counter()
    async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=15.0) as client:
        async def _submit(i: int) -> str:
            resp = await client.post(
                "/api/v1/jobs",
                json={
                    "task_type": "generate_report",
                    "payload": {"report_id": i, "duration": duration_s},
                    "priority": 5,
                },
            )
            resp.raise_for_status()
            return str(resp.json()["id"])

        # Submit in bounded chunks of 15 to avoid client-side socket bursts
        for start_idx in range(0, batch_size, 15):
            chunk = await asyncio.gather(
                *(_submit(i) for i in range(start_idx, min(batch_size, start_idx + 15)))
            )
            job_ids.extend(chunk)
    admit_elapsed = time.perf_counter() - admit_start

    # Start workers with the exact target scale & concurrency
    _compose(
        ["up", "-d", "--no-build", "--scale", f"worker={workers}", "worker"],
        env_extra={"BENCH_WORKER_CONCURRENCY": str(concurrency)},
    )
    drain_start = time.perf_counter()

    deadline = time.monotonic() + 180.0
    terminal_rows: list[Job] = []
    while time.monotonic() < deadline:
        async with session_factory() as db:
            rows = (
                await db.execute(select(Job).where(Job.id.in_(job_ids)))
            ).scalars().all()
            done = [r for r in rows if r.status in (JobStatus.COMPLETED, JobStatus.FAILED)]
            if len(done) == len(job_ids):
                terminal_rows = done
                break
        await asyncio.sleep(0.25)

    drain_elapsed = time.perf_counter() - drain_start
    total_elapsed = time.perf_counter() - admit_start
    await engine.dispose()

    completed = [r for r in terminal_rows if r.status == JobStatus.COMPLETED]
    failed = [r for r in terminal_rows if r.status == JobStatus.FAILED]

    e2e_latencies = sorted(
        (r.completed_at - r.created_at).total_seconds()
        for r in completed
        if r.completed_at and r.created_at
    )
    queue_waits = sorted(
        max(0.0, (r.started_at - r.created_at).total_seconds())
        for r in completed
        if r.started_at and r.created_at
    )
    exec_durations = sorted(
        max(0.0, (r.completed_at - r.started_at).total_seconds())
        for r in completed
        if r.completed_at and r.started_at
    )

    return {
        "scenario": label,
        "workers": workers,
        "concurrency_per_worker": concurrency,
        "total_slots": workers * concurrency,
        "batch_size": batch_size,
        "task_duration_s": duration_s,
        "admission_seconds": round(admit_elapsed, 3),
        "drain_makespan_seconds": round(drain_elapsed, 3),
        "total_makespan_seconds": round(total_elapsed, 3),
        "completed_jobs": len(completed),
        "failed_jobs": len(failed),
        "job_throughput_drain_per_sec": round(len(completed) / drain_elapsed, 3) if drain_elapsed > 0 else 0.0,
        "job_throughput_total_per_sec": round(len(completed) / total_elapsed, 3) if total_elapsed > 0 else 0.0,
        "e2e_p50_seconds": _percentile(e2e_latencies, 0.50),
        "e2e_p95_seconds": _percentile(e2e_latencies, 0.95),
        "queue_wait_mean_seconds": round(statistics.mean(queue_waits), 3) if queue_waits else None,
        "exec_duration_mean_seconds": round(statistics.mean(exec_durations), 3) if exec_durations else None,
    }


async def run_all_worker_benchmarks(batch_size: int = 60, duration_s: float = 0.5) -> list[dict[str, Any]]:
    configs = [
        ("A: 1 worker x concurrency=1", 1, 1),
        ("B: 1 worker x concurrency=3", 1, 3),
        ("C: 2 workers x concurrency=3", 2, 3),
        ("D: 3 workers x concurrency=3", 3, 3),
    ]
    results: list[dict[str, Any]] = []
    for label, w, c in configs:
        res = await _run_batch(label=label, workers=w, concurrency=c, batch_size=batch_size, duration_s=duration_s)
        results.append(res)
        print(json.dumps(res))

    # Compute speedups honestly using drain makespan:
    # - AsyncIO concurrency speedup: B (1x3) vs A (1x1)
    # - Horizontal worker scaling speedup: C (2x3) and D (3x3) vs B (1x3)
    base_1x1 = results[0]["drain_makespan_seconds"]
    base_1x3 = results[1]["drain_makespan_seconds"]
    results[0]["speedup_vs_baseline"] = 1.0
    results[1]["speedup_vs_1x1"] = round(base_1x1 / base_1x3, 2) if base_1x3 > 0 else None
    results[1]["speedup_vs_1x3"] = 1.0
    results[2]["speedup_vs_1x3"] = round(base_1x3 / results[2]["drain_makespan_seconds"], 2)
    results[3]["speedup_vs_1x3"] = round(base_1x3 / results[3]["drain_makespan_seconds"], 2)

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RESULTS_DIR / "worker_scaling.json"
    out_path.write_text(
        json.dumps(
            {
                "recorded_at": datetime.now(timezone.utc).isoformat(),
                "timing_definition": (
                    "drain_makespan_seconds excludes HTTP admission and measures from worker container start "
                    "until all 60 authoritative PostgreSQL job rows reach terminal state."
                ),
                "results": results,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return results


if __name__ == "__main__":
    asyncio.run(run_all_worker_benchmarks())

