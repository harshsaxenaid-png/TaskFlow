import asyncio
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from scheduler.scheduler import Scheduler
from task_queue.dead_letter import DeadLetterQueue
from task_queue.redis_client import ensure_consumer_group
from workers import tasks as worker_tasks
from workers.recovery import recover_expired_lease
from workers.worker import Worker

settings = get_settings()


async def poll_until(predicate, timeout: float = 5.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = await predicate()
        if value:
            return value
        await asyncio.sleep(interval)
    raise TimeoutError(f"Condition not met within {timeout}s")


@pytest.mark.asyncio
async def test_xautoclaim_recovers_abandoned_pending_message(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"reclaimed": True}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    # Worker 1 reads message but crashes before processing
    entries = await redis_client.xreadgroup(
        settings.redis_consumer_group,
        "dead-worker",
        {settings.redis_stream_name: ">"},
        count=1,
    )
    assert len(entries[0][1]) == 1

    await asyncio.sleep(0.06)

    worker2 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="surviving-worker",
        block_ms=50,
        concurrency=1,
        recovery_min_idle_ms=20,
    )
    claimed = await worker2.reclaim_once(available_slots=1)
    assert claimed == 1
    await asyncio.gather(*worker2._active_tasks)

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "completed"
    assert detail["result"] == {"reclaimed": True}
    assert detail["attempt_count"] == 1


@pytest.mark.asyncio
async def test_xautoclaim_cursor_continuation_deleted_entries_and_slot_limits(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    job_ids = []
    for i in range(3):
        r = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"idx": i}},
        )
        job_ids.append(r.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    entries = await redis_client.xreadgroup(
        settings.redis_consumer_group,
        "crashed-worker",
        {settings.redis_stream_name: ">"},
        count=3,
    )
    msg_ids = [mid for mid, _ in entries[0][1]]
    # Delete the first stream entry while leaving it in PEL
    await redis_client.xdel(settings.redis_stream_name, msg_ids[0])
    await asyncio.sleep(0.06)

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="slot-worker",
        block_ms=50,
        concurrency=2,
        recovery_min_idle_ms=20,
        recovery_batch_size=1,
    )

    # Zero slots -> claims nothing
    assert await worker.reclaim_once(available_slots=0) == 0

    # Respects slot limit of 1 across deleted entry
    claimed_1 = await worker.reclaim_once(available_slots=1)
    assert claimed_1 == 1
    await asyncio.gather(*worker._active_tasks)
    worker._reap_completed_tasks()

    claimed_2 = await worker.reclaim_once(available_slots=1)
    assert claimed_2 == 1
    await asyncio.gather(*worker._active_tasks)
    worker._reap_completed_tasks()

    d1 = (await client.get(f"/api/v1/jobs/{job_ids[1]}")).json()
    d2 = (await client.get(f"/api/v1/jobs/{job_ids[2]}")).json()
    assert d1["status"] == "completed"
    assert d2["status"] == "completed"


@pytest.mark.asyncio
async def test_valid_renewed_lease_prevents_false_recovery(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    exec_count = 0
    started = asyncio.Event()
    release = asyncio.Event()

    async def healthy_slow(payload):
        nonlocal exec_count
        exec_count += 1
        started.set()
        await asyncio.wait_for(release.wait(), timeout=3.0)
        return {"healthy": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "healthy_slow", healthy_slow)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "healthy_slow", "payload": {}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    w1 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="healthy-owner",
        block_ms=50,
        concurrency=1,
        lease_seconds=1.0,
        heartbeat_seconds=0.15,
    )
    w2 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="recovery-scanner",
        block_ms=50,
        concurrency=1,
        recovery_min_idle_ms=50,
    )

    t1 = asyncio.create_task(w1.run_once())
    await asyncio.wait_for(started.wait(), timeout=2.0)
    await asyncio.sleep(0.25)

    # w2 reclaims the idle stream message, sees valid lease, must NOT execute or ack
    claimed = await w2.reclaim_once(available_slots=1)
    assert claimed == 1
    await asyncio.gather(*w2._active_tasks)

    assert exec_count == 1
    async with session_factory() as session:
        j = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert j.status == JobStatus.RUNNING
        assert j.lease_owner == "healthy-owner"
        assert j.attempt_count == 1

    release.set()
    await t1

    async with session_factory() as session:
        j_done = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert j_done.status == JobStatus.COMPLETED
        assert j_done.result == {"healthy": True}


@pytest.mark.asyncio
async def test_concurrent_expired_lease_recovery_triggers_once_and_preserves_attempts(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        job = Job(
            task_type="echo",
            payload={"recovered": True},
            status=JobStatus.RUNNING,
            attempt_count=1,
            max_attempts=3,
            fencing_token=1,
            delivery_generation=0,
            lease_owner="dead-worker",
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    from scheduler.scheduling_queue import SchedulingQueue

    queue = SchedulingQueue(redis_client=redis_client)
    dlq = DeadLetterQueue(redis_client=redis_client)

    outcomes = await asyncio.gather(
        *[
            recover_expired_lease(
                session_factory=session_factory,
                redis_client=redis_client,
                scheduling_queue=queue,
                dlq=dlq,
                job_id=job_id,
                observed_generation=0,
                observed_lease_owner="dead-worker",
                observed_fencing_token=1,
                retry_base_delay=0.05,
                retry_max_delay=0.05,
                rng=lambda a, b: 0.05,
            )
            for _ in range(4)
        ]
    )

    assert outcomes.count("recovered_to_retry") == 1
    assert outcomes.count("not_expired_or_raced") == 3

    async with session_factory() as session:
        j = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert j.status == JobStatus.PENDING
        # Recovery must NOT increment attempt_count
        assert j.attempt_count == 1
        assert j.delivery_generation == 1
        assert j.lease_owner is None


@pytest.mark.asyncio
async def test_exhausted_crash_recovery_reaches_terminal_failed_and_dlq(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        job = Job(
            task_type="echo",
            payload={},
            status=JobStatus.RUNNING,
            attempt_count=3,
            max_attempts=3,
            fencing_token=3,
            delivery_generation=2,
            lease_owner="crashed-worker",
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    from scheduler.scheduling_queue import SchedulingQueue

    outcome = await recover_expired_lease(
        session_factory=session_factory,
        redis_client=redis_client,
        scheduling_queue=SchedulingQueue(redis_client=redis_client),
        dlq=DeadLetterQueue(redis_client=redis_client),
        job_id=job_id,
        observed_generation=2,
        observed_lease_owner="crashed-worker",
        observed_fencing_token=3,
        retry_base_delay=1.0,
        retry_max_delay=10.0,
    )
    assert outcome == "recovered_to_dlq"

    async with session_factory() as session:
        j = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert j.status == JobStatus.FAILED
        assert j.dead_lettered_at is not None
        assert "LeaseExpiredError" in j.error

    dlq_entries = await redis_client.xrange(settings.redis_dlq_stream_name)
    assert len(dlq_entries) == 1
    assert dlq_entries[0][1]["job_id"] == str(job_id)
    assert dlq_entries[0][1]["failure_category"] == "lease_expired"

