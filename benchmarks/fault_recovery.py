import asyncio
import json
import os
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import func, select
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


def _compose(args: list[str]) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose", "-p", BENCH_PROJECT, "-f", BENCH_COMPOSE_FILE, *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True)


async def run_worker_crash_recovery_experiment() -> dict[str, Any]:
    """Kill one active benchmark worker mid-workload and verify recovery by healthy peer."""
    _compose(["up", "-d", "--no-build", "--scale", "api=2", "--scale", "worker=2"])
    await asyncio.sleep(5.0)

    engine = create_async_engine(BENCH_DB_URL, pool_size=5, max_overflow=5)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    run_tag = uuid.uuid4().hex[:8]
    job_ids: list[str] = []
    async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=10.0) as client:
        for i in range(12):
            r = await client.post(
                "/api/v1/jobs",
                json={"task_type": "generate_report", "payload": {"report_id": i, "duration": 4.0, "run": run_tag}},
            )
            r.raise_for_status()
            job_ids.append(str(r.json()["id"]))
        for i in range(6):
            r = await client.post(
                "/api/v1/jobs",
                json={"task_type": "flaky_task", "payload": {"fail_until_attempt": 1, "run": run_tag}},
            )
            r.raise_for_status()
            job_ids.append(str(r.json()["id"]))

    # Wait until >=2 distinct lease_owners are running jobs
    interrupted_jobs: list[str] = []
    victim_container = f"{BENCH_PROJECT}-worker-2"
    victim_owner: str | None = None
    wait_deadline = time.monotonic() + 20.0
    while time.monotonic() < wait_deadline:
        async with session_factory() as db:
            rows = (
                await db.execute(
                    select(Job).where(Job.id.in_(job_ids), Job.status == JobStatus.RUNNING)
                )
            ).scalars().all()
            owners = {r.lease_owner for r in rows if r.lease_owner}
            if len(owners) >= 2:
                # Pick one owner to kill; match container hostname prefix if possible
                victim_owner = sorted(owners)[-1]
                interrupted_jobs = [str(r.id) for r in rows if r.lease_owner == victim_owner]
                break
        await asyncio.sleep(0.25)

    # Identify exact docker container for victim_owner
    ps_out = subprocess.run(
        ["docker", "ps", "--filter", f"name={BENCH_PROJECT}-worker", "--format", "{{.Names}} {{.ID}}"],
        capture_output=True, text=True, check=True,
    ).stdout.strip().splitlines()
    for line in ps_out:
        cname, cid = line.split()
        if victim_owner and cid[:8] in victim_owner:
            victim_container = cname
            break

    kill_ts = time.monotonic()
    subprocess.run(["docker", "kill", victim_container], check=True, capture_output=True)

    # Wait for all 18 jobs to reach terminal states
    deadline = time.monotonic() + 120.0
    final_rows: list[Job] = []
    while time.monotonic() < deadline:
        async with session_factory() as db:
            rows = (await db.execute(select(Job).where(Job.id.in_(job_ids)))).scalars().all()
            done = [r for r in rows if r.status in (JobStatus.COMPLETED, JobStatus.FAILED)]
            if len(done) == len(job_ids):
                final_rows = done
                break
        await asyncio.sleep(0.5)

    recovery_to_terminal_s = round(time.monotonic() - kill_ts, 2)
    await engine.dispose()

    completed_count = sum(1 for r in final_rows if r.status == JobStatus.COMPLETED)
    failed_count = sum(1 for r in final_rows if r.status == JobStatus.FAILED)
    total_attempts = sum(r.attempt_count for r in final_rows)
    interrupted_recovered = sum(
        1 for r in final_rows if str(r.id) in interrupted_jobs and r.status == JobStatus.COMPLETED
    )

    # Restore 2 workers in bench
    _compose(["up", "-d", "--no-build", "--scale", "worker=2", "worker"])

    return {
        "admitted_jobs": len(job_ids),
        "victim_container": victim_container,
        "victim_lease_owner": victim_owner,
        "actively_interrupted_jobs": len(interrupted_jobs),
        "interrupted_jobs_recovered_to_completed": interrupted_recovered,
        "time_from_kill_to_all_terminal_seconds": recovery_to_terminal_s,
        "final_completed": completed_count,
        "final_failed_dlq": failed_count,
        "total_execution_attempts": total_attempts,
        "additional_attempts": total_attempts - len(job_ids),
        "stranded_jobs": len(job_ids) - len(final_rows),
    }


async def run_redis_dependency_failure_experiment() -> dict[str, Any]:
    """Interrupt bench Redis, verify 503 fail-closed and zero leaked jobs, then restore."""
    engine = create_async_engine(BENCH_DB_URL, pool_size=2, max_overflow=2)
    async with engine.begin() as conn:
        count_before = (await conn.execute(select(func.count()).select_from(Job))).scalar_one()

    _compose(["stop", "redis"])
    await asyncio.sleep(1.5)

    async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=5.0) as client:
        r_post = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"redis_down": True}})
        r_get = await client.get("/api/v1/jobs?limit=5")

    async with engine.begin() as conn:
        count_during = (await conn.execute(select(func.count()).select_from(Job))).scalar_one()

    _compose(["start", "redis"])
    await asyncio.sleep(4.0)

    async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=10.0) as client:
        r_recovered = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"redis_restored": True}})
        recovered_id = r_recovered.json()["id"] if r_recovered.status_code == 201 else None

    final_status = None
    if recovered_id:
        for _ in range(20):
            async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=5.0) as client:
                st = (await client.get(f"/api/v1/jobs/{recovered_id}")).json()["status"]
                if st in ("completed", "failed"):
                    final_status = st
                    break
            await asyncio.sleep(0.5)

    await engine.dispose()

    return {
        "post_during_outage_status": r_post.status_code,
        "get_during_outage_status": r_get.status_code,
        "jobs_created_during_outage": int(count_during - count_before),
        "post_after_restore_status": r_recovered.status_code,
        "post_restore_job_terminal_status": final_status,
    }


async def main() -> None:
    crash_res = await run_worker_crash_recovery_experiment()
    redis_res = await run_redis_dependency_failure_experiment()
    payload = {
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "worker_crash_recovery": crash_res,
        "redis_dependency_failure": redis_res,
    }
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "fault_recovery.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(json.dumps(payload, indent=2))


if __name__ == "__main__":
    asyncio.run(main())

