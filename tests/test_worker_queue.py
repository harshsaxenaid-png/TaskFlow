import asyncio
import time
import uuid

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from scheduler.scheduler import Scheduler
from scheduler.scheduling_queue import SchedulingQueue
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
async def test_job_published_to_redis_stream(client: AsyncClient, redis_client: Redis) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"hello": "world"}, "priority": 5},
    )
    assert resp.status_code == 201
    job_id = resp.json()["id"]

    ready_members = await redis_client.zrange(settings.redis_scheduler_ready_key, 0, -1)
    assert len(ready_members) == 1
    assert ready_members[0].endswith(f":{job_id}:0")

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client)
    await scheduler.run_cycle()

    messages = await redis_client.xrange(settings.redis_stream_name)
    assert len(messages) == 1
    _msg_id, fields = messages[0]
    assert fields["job_id"] == job_id


@pytest.mark.asyncio
async def test_background_execution_and_result_storage(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "generate_report",
            "payload": {"report_id": 101},
            "priority": 5,
        },
    )
    assert resp.status_code == 201
    job_id = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-worker-1",
        block_ms=200,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def is_completed():
            r = await client.get(f"/api/v1/jobs/{job_id}")
            data = r.json()
            return data if data["status"] == "completed" else None

        job_data = await poll_until(is_completed, timeout=5.0)
        assert job_data["result"] == {
            "report_id": 101,
            "status": "generated",
            "summary": "Report 101 generated successfully",
        }
        assert job_data["error"] is None
        assert job_data["started_at"] is not None
        assert job_data["completed_at"] is not None

        pending_info = await redis_client.xpending(
            settings.redis_stream_name,
            settings.redis_consumer_group,
        )
        assert pending_info["pending"] == 0
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_status_transitions_pending_running_completed(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    started_event = asyncio.Event()
    proceed_event = asyncio.Event()

    async def slow_task(payload):
        started_event.set()
        await proceed_event.wait()
        return {"done": True}

    monkeypatch.setitem(
        __import__("workers.tasks", fromlist=["TASK_REGISTRY"]).TASK_REGISTRY,
        "slow_test_task",
        slow_task,
    )

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "slow_test_task", "payload": {}},
    )
    assert resp.status_code == 201
    job_id = resp.json()["id"]
    assert resp.json()["status"] == "pending"

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-worker-transitions",
        block_ms=200,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        await asyncio.wait_for(started_event.wait(), timeout=3.0)
        running_resp = await client.get(f"/api/v1/jobs/{job_id}/status")
        assert running_resp.status_code == 200
        assert running_resp.json()["status"] == "running"
        assert running_resp.json()["started_at"] is not None
        assert running_resp.json()["completed_at"] is None

        proceed_event.set()

        async def is_completed():
            r = await client.get(f"/api/v1/jobs/{job_id}/status")
            data = r.json()
            return data if data["status"] == "completed" else None

        completed_data = await poll_until(is_completed, timeout=3.0)
        assert completed_data["completed_at"] is not None
    finally:
        proceed_event.set()
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_failed_task_handling_without_crashing_worker(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fail_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "fail_task", "payload": {"message": "boom"}},
    )
    echo_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"ok": True}},
    )
    fail_id = fail_resp.json()["id"]
    echo_id = echo_resp.json()["id"]

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-worker-fail",
        block_ms=200,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def both_terminal():
            r1 = (await client.get(f"/api/v1/jobs/{fail_id}")).json()
            r2 = (await client.get(f"/api/v1/jobs/{echo_id}")).json()
            if r1["status"] == "failed" and r2["status"] == "completed":
                return r1, r2
            return None

        fail_data, echo_data = await poll_until(both_terminal, timeout=5.0)
        assert "PermanentTaskError: boom" in fail_data["error"]
        assert fail_data["result"] is None
        assert fail_data["completed_at"] is not None
        assert echo_data["result"] == {"ok": True}

        pending_info = await redis_client.xpending(
            settings.redis_stream_name,
            settings.redis_consumer_group,
        )
        assert pending_info["pending"] == 0
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_no_ack_when_final_db_persistence_fails(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"test": "no_ack"}},
    )
    assert resp.status_code == 201

    call_count = 0

    class FailingFinalSessionFactory:
        def __call__(self):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return session_factory()
            return _BrokenSessionContext()

    class _BrokenSessionContext:
        async def __aenter__(self):
            raise RuntimeError("Simulated DB failure on final update")

        async def __aexit__(self, exc_type, exc, tb):
            return False

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=FailingFinalSessionFactory(),
        consumer_name="test-worker-broken-db",
        block_ms=200,
    )
    processed = await worker.run_once()
    assert processed == 1

    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 1


@pytest.mark.asyncio
async def test_jobs_submitted_before_worker_startup_are_processed(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"pre_worker": True}},
    )
    assert resp.status_code == 201
    job_id = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()

    # Consumer group does not exist yet; worker must create it from 0-0 and process the job.
    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-worker-late",
        block_ms=200,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def is_completed():
            r = await client.get(f"/api/v1/jobs/{job_id}")
            data = r.json()
            return data if data["status"] == "completed" else None

        job_data = await poll_until(is_completed, timeout=5.0)
        assert job_data["result"] == {"pre_worker": True}
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_redis_publish_failure_returns_503_and_retains_db_record(
    client: AsyncClient,
    redis_client: Redis,
    db_session: AsyncSession,
    monkeypatch,
) -> None:
    from task_queue.producer import JobQueueError

    async def failing_publish(client, job_id, **kwargs):
        raise JobQueueError(job_id=job_id, message=f"Job {job_id} was saved but failed to schedule in Redis")

    monkeypatch.setattr("app.services.job_service.publish_job", failing_publish)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"resilience": 1}},
    )
    assert resp.status_code == 503
    body = resp.json()
    job_id = uuid.UUID(body["job_id"])
    assert "failed to schedule" in body["detail"].lower()

    result = await db_session.execute(select(Job).where(Job.id == job_id))
    stored_job = result.scalar_one_or_none()
    assert stored_job is not None
    assert stored_job.status == JobStatus.PENDING

