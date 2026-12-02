import asyncio
import time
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
from task_queue.dead_letter import DeadLetterQueue, DlqPublishError
from task_queue.redis_client import ensure_consumer_group
from workers.worker import Worker

settings = get_settings()


async def poll_until(predicate, timeout: float = 5.0, interval: float = 0.05):
    """Poll an async predicate until truthy or timeout expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = await predicate()
        if value:
            return value
        await asyncio.sleep(interval)
    raise TimeoutError(f"Condition not met within {timeout}s")


@pytest.mark.asyncio
async def test_transient_failure_followed_by_successful_retry(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "flaky_task",
            "payload": {"fail_until_attempt": 1, "message": "recovered_ok"},
            "max_attempts": 3,
            "execution_timeout_seconds": 10.0,
        },
    )
    assert resp.status_code == 201
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client, poll_interval_ms=30)
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-retry-worker",
        block_ms=50,
        concurrency=1,
        retry_base_delay=0.1,
        retry_max_delay=0.2,
        rng=lambda a, b: 0.1,
    )
    stop_event = asyncio.Event()
    sched_task = asyncio.create_task(scheduler.run_forever(stop_event=stop_event))
    work_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def is_completed():
            r = await client.get(f"/api/v1/jobs/{job_id}")
            d = r.json()
            return d if d["status"] == "completed" else None

        data = await poll_until(is_completed, timeout=5.0)
        assert data["attempt_count"] == 2
        assert data["result"]["status"] == "recovered"
        assert "Transient failure on attempt 1" in data["last_error"]
        assert data["dead_lettered_at"] is None

        async with session_factory() as session:
            db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
            assert db_job.delivery_generation == 1

        assert await redis_client.xlen(settings.redis_dlq_stream_name) == 0
    finally:
        stop_event.set()
        await asyncio.gather(sched_task, work_task)


@pytest.mark.asyncio
async def test_retry_exhaustion_sends_to_dlq(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "flaky_task",
            "payload": {"fail_until_attempt": 5},
            "max_attempts": 2,
        },
    )
    assert resp.status_code == 201
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client, poll_interval_ms=30)
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-exhaust-worker",
        block_ms=50,
        concurrency=1,
        retry_base_delay=0.05,
        retry_max_delay=0.1,
        rng=lambda a, b: 0.05,
    )
    stop_event = asyncio.Event()
    sched_task = asyncio.create_task(scheduler.run_forever(stop_event=stop_event))
    work_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def is_dead_lettered():
            r = await client.get(f"/api/v1/jobs/{job_id}")
            d = r.json()
            return d if d["status"] == "failed" and d["dead_lettered_at"] is not None else None

        data = await poll_until(is_dead_lettered, timeout=5.0)
        assert data["attempt_count"] == 2
        assert data["max_attempts"] == 2
        assert "Transient failure on attempt 2" in data["error"]

        dlq_entries = await redis_client.xrange(settings.redis_dlq_stream_name)
        assert len(dlq_entries) == 1
        _eid, fields = dlq_entries[0]
        assert fields["job_id"] == str(job_id)
        assert fields["delivery_generation"] == "1"
        assert fields["attempt_count"] == "2"
        assert fields["failure_category"] == "transient"
    finally:
        stop_event.set()
        await asyncio.gather(sched_task, work_task)


@pytest.mark.asyncio
async def test_permanent_failure_no_retry_and_idempotent_dlq(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "fail_task",
            "payload": {"message": "fatal_perm"},
            "max_attempts": 3,
        },
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-perm-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "failed"
    assert detail["attempt_count"] == 1
    assert detail["dead_lettered_at"] is not None
    assert "PermanentTaskError: fatal_perm" in detail["error"]

    # Repeated DLQ publish for same terminal identity is idempotent
    dlq = DeadLetterQueue(redis_client=redis_client)
    dup = await dlq.publish(
        job_id=job_id,
        delivery_generation=0,
        task_type="fail_task",
        final_error="PermanentTaskError: fatal_perm",
        attempt_count=1,
        failed_at=datetime.now(timezone.utc).isoformat(),
        failure_category="permanent",
    )
    assert dup.outcome == "duplicate"
    assert await redis_client.xlen(settings.redis_dlq_stream_name) == 1


@pytest.mark.asyncio
async def test_cooperative_execution_timeout_triggers_retry(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "slow_task",
            "payload": {"duration": 1.0},
            "max_attempts": 2,
            "execution_timeout_seconds": 0.15,
        },
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-timeout-worker",
        block_ms=100,
        concurrency=1,
        retry_base_delay=0.1,
        retry_max_delay=0.1,
        rng=lambda a, b: 0.1,
    )
    await worker.run_once()

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "pending"
    assert detail["attempt_count"] == 1
    assert "ExecutionTimeoutError" in detail["last_error"]
    assert detail["next_attempt_at"] is not None

    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 0


@pytest.mark.asyncio
async def test_retry_preserves_original_scheduled_at(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # Job with past scheduled_at runs now, fails transiently, and next_attempt_at > scheduled_at
    # If scheduled_at is updated/later, effective schedule respects max(scheduled_at, next_attempt_at)
    future_sched = datetime.now(timezone.utc) + timedelta(seconds=10)
    async with session_factory() as session:
        job = Job(
            task_type="flaky_task",
            payload={"fail_until_attempt": 1},
            status=JobStatus.PENDING,
            scheduled_at=future_sched,
            max_attempts=3,
        )
        session.add(job)
        await session.commit()
        job_id = job.id

    # Force immediate acquisition by adjusting scheduled_at to past, or test directly:
    # Let's test preservation: scheduled_at remains unchanged after retry transition.
    past_sched = datetime.now(timezone.utc) - timedelta(seconds=1)
    async with session_factory() as session:
        await session.execute(
            update(Job).where(Job.id == job_id).values(scheduled_at=past_sched)
        )
        await session.commit()

    await ensure_consumer_group(redis_client)
    await redis_client.xadd(
        settings.redis_stream_name,
        {"job_id": str(job_id), "delivery_generation": "0"},
    )

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-sched-preserve-worker",
        block_ms=100,
        concurrency=1,
        retry_base_delay=5.0,
        retry_max_delay=5.0,
        rng=lambda a, b: 5.0,
    )
    await worker.run_once()

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.PENDING
        assert db_job.scheduled_at == past_sched
        assert db_job.next_attempt_at > past_sched


@pytest.mark.asyncio
async def test_failure_between_retry_commit_and_replacement_enqueue(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "flaky_task", "payload": {"fail_until_attempt": 1}, "max_attempts": 3},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-enqueue-fail-worker",
        block_ms=100,
        concurrency=1,
    )

    async def failing_enqueue(*args, **kwargs):
        raise RuntimeError("Simulated Redis failure on replacement enqueue")

    monkeypatch.setattr(worker.scheduling_queue, "enqueue", failing_enqueue)
    await worker.run_once()

    async with session_factory() as session:
        db_job = (await session.execute(select(Job).where(Job.id == job_id))).scalar_one()
        assert db_job.status == JobStatus.PENDING
        assert db_job.delivery_generation == 1
        assert db_job.attempt_count == 1

    # Old message remains unacknowledged for 5C reconciliation
    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 1


@pytest.mark.asyncio
async def test_failure_between_terminal_commit_and_dlq_publish(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "fail_task", "payload": {"message": "dlq_fail"}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-dlq-fail-worker",
        block_ms=100,
        concurrency=1,
    )

    async def failing_dlq(*args, **kwargs):
        raise DlqPublishError("Simulated DLQ failure")

    monkeypatch.setattr(worker.dlq, "publish", failing_dlq)
    await worker.run_once()

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "failed"
    assert detail["dead_lettered_at"] is None

    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 1

    # DLQ API shows pending_publication
    dlq_api = (await client.get("/api/v1/jobs/dlq")).json()
    assert dlq_api["total"] == 1
    assert dlq_api["items"][0]["id"] == str(job_id)
    assert dlq_api["items"][0]["dlq_status"] == "pending_publication"


@pytest.mark.asyncio
async def test_dlq_publish_succeeds_then_db_marker_update_fails_then_recovers(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "fail_task", "payload": {"message": "partial_dlq"}},
    )
    job_id = uuid.UUID(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-partial-dlq-worker",
        block_ms=100,
        concurrency=1,
    )

    # First run: force dead_lettered_at update to fail after DLQ publish
    orig_publish_and_mark = worker._publish_dlq_and_mark

    async def partial_fail(**kwargs):
        await worker.dlq.publish(
            job_id=kwargs["job_id"],
            delivery_generation=kwargs["delivery_generation"],
            task_type=kwargs["task_type"],
            final_error=kwargs["final_error"],
            attempt_count=kwargs["attempt_count"],
            failed_at=kwargs["failed_at"].isoformat(),
            failure_category=kwargs["failure_category"],
        )
        return False

    worker._publish_dlq_and_mark = partial_fail
    await worker.run_once()

    assert await redis_client.xlen(settings.redis_dlq_stream_name) == 1
    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["dead_lettered_at"] is None
    pending = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending["pending"] == 1

    # Second attempt (e.g. re-delivered message): restores real _publish_dlq_and_mark,
    # DLQ publish is idempotent (still length 1), dead_lettered_at is set, and message is acked.
    worker._publish_dlq_and_mark = orig_publish_and_mark
    await redis_client.xadd(
        settings.redis_stream_name,
        {"job_id": str(job_id), "delivery_generation": "0"},
    )
    await worker.run_once()

    assert await redis_client.xlen(settings.redis_dlq_stream_name) == 1
    detail_after = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail_after["dead_lettered_at"] is not None


@pytest.mark.asyncio
async def test_api_validation_and_dlq_pagination(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    bad_attempts = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {}, "max_attempts": 0},
    )
    assert bad_attempts.status_code == 422

    bad_timeout = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {}, "execution_timeout_seconds": -1},
    )
    assert bad_timeout.status_code == 422

    for i in range(3):
        r = await client.post(
            "/api/v1/jobs",
            json={"task_type": "fail_task", "payload": {"message": f"f{i}"}},
        )
        assert r.status_code == 201

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-dlq-page-worker",
        block_ms=100,
        concurrency=1,
    )
    for _ in range(3):
        await worker.run_once()

    page1 = (await client.get("/api/v1/jobs/dlq?limit=2&offset=0")).json()
    assert page1["total"] == 3
    assert len(page1["items"]) == 2
    assert all(item["dlq_status"] == "published" for item in page1["items"])

    page2 = (await client.get("/api/v1/jobs/dlq?limit=2&offset=2")).json()
    assert page2["total"] == 3
    assert len(page2["items"]) == 1

