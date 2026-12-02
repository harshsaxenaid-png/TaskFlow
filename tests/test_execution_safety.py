import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from scheduler.scheduler import Scheduler
from scheduler.scheduling_queue import SchedulingQueue, make_delivery_key
from task_queue.redis_client import ensure_consumer_group
from workers import tasks as worker_tasks
from workers.worker import Worker

settings = get_settings()


@pytest.mark.asyncio
async def test_generation_aware_enqueue_dispatch_marker_and_cleanup(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"gen": 0}, "priority": 5},
    )
    assert resp.status_code == 201
    job_id = uuid.UUID(resp.json()["id"])

    queue = SchedulingQueue(redis_client=redis_client)
    # Same generation duplicate in ready queue is rejected
    dup = await queue.enqueue(job_id, priority=10, delivery_generation=0)
    assert dup.outcome == "duplicate"

    # Different generation has independent scheduling identity
    gen1 = await queue.enqueue(job_id, priority=5, delivery_generation=1)
    assert gen1.outcome == "ready"

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client, max_stream_backlog=10).run_cycle()

    marker_raw = await redis_client.hget(
        settings.redis_scheduler_dispatched_key,
        make_delivery_key(job_id, 0),
    )
    assert marker_raw is not None
    marker = json.loads(marker_raw)
    assert marker["job_id"] == str(job_id)
    assert marker["delivery_generation"] == 0
    assert "stream_id" in marker

    # Repeated enqueue for already-dispatched generation is blocked
    already = await queue.enqueue(job_id, priority=5, delivery_generation=0)
    assert already.outcome == "already_dispatched"

    # Worker processes generation 0 and cleans up marker for generation 0
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-gen-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    assert (
        await redis_client.hget(
            settings.redis_scheduler_dispatched_key,
            make_delivery_key(job_id, 0),
        )
        is None
    )


@pytest.mark.asyncio
async def test_legacy_generation_zero_compatibility(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # Create a job in DB with default delivery_generation=0
    async with session_factory() as session:
        job = Job(task_type="echo", payload={"legacy": True}, priority=5)
        session.add(job)
        await session.commit()
        job_id = job.id

    await ensure_consumer_group(redis_client)
    # Push a legacy stream message without delivery_generation field
    await redis_client.xadd(settings.redis_stream_name, {"job_id": str(job_id)})

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-legacy-worker",
        block_ms=100,
        concurrency=1,
    )
    processed = await worker.run_once()
    assert processed == 1

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.COMPLETED
        assert db_job.result == {"legacy": True}
        assert db_job.attempt_count == 1
        assert db_job.fencing_token == 1


@pytest.mark.asyncio
async def test_lease_creation_and_heartbeat_renewal(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    first_check = asyncio.Event()
    renewed_check = asyncio.Event()

    async def slow_heartbeat_task(payload):
        first_check.set()
        await asyncio.wait_for(renewed_check.wait(), timeout=3.0)
        return {"renewed": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "slow_heartbeat_task", slow_heartbeat_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "slow_heartbeat_task", "payload": {}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-hb-worker",
        block_ms=100,
        concurrency=1,
        lease_seconds=2.0,
        heartbeat_seconds=0.2,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        await asyncio.wait_for(first_check.wait(), timeout=2.0)
        async with session_factory() as session:
            j1 = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
            assert j1.status == JobStatus.RUNNING
            assert j1.attempt_count == 1
            assert j1.fencing_token == 1
            assert j1.lease_owner == "test-hb-worker"
            initial_expiry = j1.lease_expires_at
            assert initial_expiry is not None

        # Wait long enough for at least one heartbeat renewal
        await asyncio.sleep(0.45)
        async with session_factory() as session:
            j2 = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
            assert j2.lease_expires_at > initial_expiry

        renewed_check.set()
        await asyncio.sleep(0.2)

        async with session_factory() as session:
            j3 = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
            assert j3.status == JobStatus.COMPLETED
            assert j3.lease_owner is None
            assert j3.lease_expires_at is None
    finally:
        renewed_check.set()
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_expired_lease_cannot_be_renewed(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        job = Job(
            task_type="echo",
            payload={},
            status=JobStatus.RUNNING,
            attempt_count=1,
            fencing_token=1,
            delivery_generation=0,
            lease_owner="worker-expired",
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="worker-expired",
        lease_seconds=15.0,
        heartbeat_seconds=5.0,
    )
    renewed = await worker.renew_lease(job_id, delivery_generation=0, fencing_token=1)
    assert renewed is False


@pytest.mark.asyncio
async def test_obsolete_generation_rejected_and_acknowledged(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        job = Job(
            task_type="echo",
            payload={"gen": 1},
            status=JobStatus.PENDING,
            delivery_generation=1,
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    await ensure_consumer_group(redis_client)
    # Track replacement generation 1 so gen 0 is safely obsolete
    await SchedulingQueue(redis_client=redis_client).enqueue(job_id, delivery_generation=1)
    # Deliver obsolete generation 0 message
    await redis_client.xadd(
        settings.redis_stream_name,
        {"job_id": str(job_id), "delivery_generation": "0"},
    )

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-obsolete-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.PENDING
        assert db_job.attempt_count == 0

    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 0


@pytest.mark.asyncio
async def test_stale_fencing_token_and_lost_ownership_prevent_persistence_and_ack(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    started = asyncio.Event()
    proceed = asyncio.Event()

    async def fenced_task(payload):
        started.set()
        await asyncio.wait_for(proceed.wait(), timeout=3.0)
        return {"stale": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "fenced_task", fenced_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "fenced_task", "payload": {}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="stale-worker",
        block_ms=100,
        concurrency=1,
        lease_seconds=10.0,
        heartbeat_seconds=5.0,
    )
    run_task = asyncio.create_task(worker.run_once())
    await asyncio.wait_for(started.wait(), timeout=2.0)

    # Simulate another worker stealing ownership and bumping fencing_token
    async with session_factory() as session:
        await session.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(lease_owner="new-owner", fencing_token=2)
        )
        await session.commit()

    proceed.set()
    await run_task

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.RUNNING
        assert db_job.lease_owner == "new-owner"
        assert db_job.fencing_token == 2
        assert db_job.result is None

    # Message must remain unacknowledged
    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 1


@pytest.mark.asyncio
async def test_heartbeat_detects_lost_ownership_and_cancels_execution(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def cancel_watch_task(payload):
        started.set()
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return {"unreachable": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "cancel_watch_task", cancel_watch_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "cancel_watch_task", "payload": {}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="hb-loss-worker",
        block_ms=100,
        concurrency=1,
        lease_seconds=2.0,
        heartbeat_seconds=0.15,
    )
    run_task = asyncio.create_task(worker.run_once())
    await asyncio.wait_for(started.wait(), timeout=2.0)

    # Expire lease in DB so next heartbeat renewal fails
    async with session_factory() as session:
        await session.execute(
            update(Job)
            .where(Job.id == job_id)
            .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        await session.commit()

    await asyncio.wait_for(cancelled.wait(), timeout=2.0)
    await run_task

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.RUNNING
        assert db_job.error is None

    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 1

