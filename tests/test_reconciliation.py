import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from scheduler.reconciliation import Reconciler
from scheduler.scheduler import Scheduler
from scheduler.scheduling_queue import SchedulingQueue, make_delivery_key
from task_queue.dead_letter import DeadLetterQueue
from task_queue.redis_client import ensure_consumer_group
from workers.worker import Worker

settings = get_settings()


@pytest.mark.asyncio
async def test_reconcile_missing_initial_and_retry_publications(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        # 1. Historical / missing initial job (gen 0)
        j_init = Job(task_type="echo", payload={"init": 1}, status=JobStatus.PENDING)
        # 2. Incomplete retry handoff (gen 1, attempt_count 1)
        j_retry = Job(
            task_type="echo",
            payload={"retry": 1},
            status=JobStatus.PENDING,
            attempt_count=1,
            delivery_generation=1,
            next_attempt_at=datetime.now(timezone.utc) - timedelta(seconds=1),
        )
        session.add_all([j_init, j_retry])
        await session.commit()
        id_init, id_retry = j_init.id, j_retry.id

    reconciler = Reconciler(redis_client=redis_client, session_factory=session_factory)
    stats1 = await reconciler.reconcile_once()
    assert stats1.pending_repaired == 2
    assert stats1.errors == 0

    # Repeated reconciliation must NOT duplicate valid entries
    stats2 = await reconciler.reconcile_once()
    assert stats2.pending_repaired == 0
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 2

    # Verify generation and attempt_count were not modified
    async with session_factory() as session:
        r_retry = (await session.execute(select(Job).where(Job.id == id_retry))).scalar_one()
        assert r_retry.delivery_generation == 1
        assert r_retry.attempt_count == 1
        r_init = (await session.execute(select(Job).where(Job.id == id_init))).scalar_one()
        assert r_init.delivery_generation == 0


@pytest.mark.asyncio
async def test_stale_membership_and_acked_stream_entry_repaired(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        j_stale_mem = Job(task_type="echo", payload={"m": 1}, status=JobStatus.PENDING)
        j_acked_stream = Job(task_type="echo", payload={"s": 1}, status=JobStatus.PENDING)
        session.add_all([j_stale_mem, j_acked_stream])
        await session.commit()
        id_mem, id_str = j_stale_mem.id, j_acked_stream.id

    await ensure_consumer_group(redis_client)

    # 1. Stale membership without sorted set entry
    await redis_client.hset(
        settings.redis_scheduler_membership_key,
        make_delivery_key(id_mem, 0),
        json.dumps(
            {
                "location": "ready",
                "priority": 5,
                "member": f"0000000000000099:{id_mem}:0",
                "job_id": str(id_mem),
                "delivery_generation": 0,
            }
        ),
    )

    # 2. Dispatch marker pointing to an already-acknowledged historical stream entry
    old_msg_id = await redis_client.xadd(
        settings.redis_stream_name,
        {"job_id": str(id_str), "delivery_generation": "0"},
    )
    await redis_client.xreadgroup(
        settings.redis_consumer_group,
        "old-worker",
        {settings.redis_stream_name: ">"},
        count=1,
    )
    await redis_client.xack(settings.redis_stream_name, settings.redis_consumer_group, old_msg_id)
    await redis_client.hset(
        settings.redis_scheduler_dispatched_key,
        make_delivery_key(id_str, 0),
        json.dumps(
            {
                "stream_id": old_msg_id,
                "job_id": str(id_str),
                "delivery_generation": 0,
            }
        ),
    )

    reconciler = Reconciler(redis_client=redis_client, session_factory=session_factory)
    stats = await reconciler.reconcile_once()
    assert stats.pending_repaired == 2
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 2
    assert (
        await redis_client.hget(
            settings.redis_scheduler_dispatched_key,
            make_delivery_key(id_str, 0),
        )
        is None
    )


@pytest.mark.asyncio
async def test_valid_live_dispatched_job_not_duplicated(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"live": True}},
    )
    assert resp.status_code == 201

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    # Job is now in stream (unread by consumer group) with valid dispatch marker
    reconciler = Reconciler(redis_client=redis_client, session_factory=session_factory)
    stats = await reconciler.reconcile_once()
    assert stats.pending_repaired == 0
    assert await redis_client.xlen(settings.redis_stream_name) == 1


@pytest.mark.asyncio
async def test_keyset_pagination_fair_progress_beyond_first_batch(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # 5 healthy pending jobs first
    for i in range(5):
        r = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"ok": i}},
        )
        assert r.status_code == 201

    # 1 inconsistent pending job created after the 5 healthy ones
    async with session_factory() as session:
        missing = Job(task_type="echo", payload={"late": True}, status=JobStatus.PENDING)
        session.add(missing)
        await session.commit()
        missing_id = missing.id

    reconciler = Reconciler(
        redis_client=redis_client,
        session_factory=session_factory,
        batch_size=2,
    )

    total_repaired = 0
    for _ in range(3):
        stats = await reconciler.reconcile_once()
        total_repaired += stats.pending_repaired

    assert total_repaired == 1
    assert await redis_client.hexists(
        settings.redis_scheduler_membership_key,
        make_delivery_key(missing_id, 0),
    )


@pytest.mark.asyncio
async def test_reconcile_expired_running_job_and_legacy_running_job(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        j_exp = Job(
            task_type="echo",
            payload={"exp": True},
            status=JobStatus.RUNNING,
            attempt_count=1,
            max_attempts=3,
            fencing_token=1,
            delivery_generation=0,
            lease_owner="lost-worker",
            lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
        )
        j_legacy = Job(
            task_type="echo",
            payload={"legacy_run": True},
            status=JobStatus.RUNNING,
            attempt_count=0,
            max_attempts=3,
            fencing_token=0,
            delivery_generation=0,
            lease_owner=None,
            lease_expires_at=None,
        )
        session.add_all([j_exp, j_legacy])
        await session.commit()
        id_exp, id_legacy = j_exp.id, j_legacy.id

    reconciler = Reconciler(
        redis_client=redis_client,
        session_factory=session_factory,
        retry_base_delay=0.05,
        retry_max_delay=0.05,
        rng=lambda a, b: 0.05,
        recover_legacy_leaseless=True,
    )
    stats = await reconciler.reconcile_once()
    assert stats.expired_recovered == 2

    async with session_factory() as session:
        r_exp = (await session.execute(select(Job).where(Job.id == id_exp))).scalar_one()
        r_leg = (await session.execute(select(Job).where(Job.id == id_legacy))).scalar_one()
        assert r_exp.status == JobStatus.PENDING
        assert r_exp.delivery_generation == 1
        assert r_leg.status == JobStatus.PENDING
        assert r_leg.delivery_generation == 1


@pytest.mark.asyncio
async def test_reconcile_incomplete_and_lost_dlq_without_duplicates(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with session_factory() as session:
        # 1. Phase 5B failure missing DLQ publication
        j_missing_dlq = Job(
            task_type="fail_task",
            payload={},
            status=JobStatus.FAILED,
            attempt_count=1,
            max_attempts=3,
            error="PermanentTaskError: no_dlq",
            last_error="PermanentTaskError: no_dlq",
            completed_at=datetime.now(timezone.utc),
            dead_lettered_at=None,
        )
        # 2. Historical pre-5B failed job (must NOT be published to DLQ)
        j_historical = Job(
            task_type="fail_task",
            payload={},
            status=JobStatus.FAILED,
            attempt_count=0,
            last_error=None,
            error="Historical failure",
            completed_at=datetime.now(timezone.utc),
            dead_lettered_at=None,
        )
        # 3. Job whose Redis DLQ stream entry was lost after dead_lettered_at was set
        j_lost_redis = Job(
            task_type="fail_task",
            payload={},
            status=JobStatus.FAILED,
            attempt_count=2,
            max_attempts=2,
            error="TransientTaskError: lost_redis",
            last_error="TransientTaskError: lost_redis",
            completed_at=datetime.now(timezone.utc),
            dead_lettered_at=datetime.now(timezone.utc),
        )
        session.add_all([j_missing_dlq, j_historical, j_lost_redis])
        await session.commit()
        id_missing, id_lost = j_missing_dlq.id, j_lost_redis.id

    reconciler = Reconciler(redis_client=redis_client, session_factory=session_factory)
    stats1 = await reconciler.reconcile_once()
    assert stats1.dlq_repaired == 2
    assert await redis_client.xlen(settings.redis_dlq_stream_name) == 2

    # Repeated reconciliation converges without creating duplicate DLQ entries
    stats2 = await reconciler.reconcile_once()
    assert stats2.dlq_repaired == 0
    assert await redis_client.xlen(settings.redis_dlq_stream_name) == 2

    async with session_factory() as session:
        r_missing = (await session.execute(select(Job).where(Job.id == id_missing))).scalar_one()
        assert r_missing.dead_lettered_at is not None
        r_lost = (await session.execute(select(Job).where(Job.id == id_lost))).scalar_one()
        assert r_lost.dead_lettered_at is not None


@pytest.mark.asyncio
async def test_reconciler_isolates_per_record_errors(
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    async with session_factory() as session:
        j1 = Job(task_type="echo", payload={"n": 1}, status=JobStatus.PENDING)
        j2 = Job(task_type="echo", payload={"n": 2}, status=JobStatus.PENDING)
        session.add_all([j1, j2])
        await session.commit()
        id1, id2 = j1.id, j2.id

    queue = SchedulingQueue(redis_client=redis_client)
    orig_enqueue = queue.enqueue

    async def flaky_enqueue(job_id, **kwargs):
        if job_id == id1:
            raise RuntimeError("Transient error on first job")
        return await orig_enqueue(job_id=job_id, **kwargs)

    monkeypatch.setattr(queue, "enqueue", flaky_enqueue)
    reconciler = Reconciler(
        redis_client=redis_client,
        session_factory=session_factory,
        scheduling_queue=queue,
    )
    stats = await reconciler.reconcile_once()
    assert stats.errors == 1
    assert stats.pending_repaired == 1
    assert await redis_client.hexists(
        settings.redis_scheduler_membership_key,
        make_delivery_key(id2, 0),
    )

