import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from scheduler.scheduler import Scheduler
from scheduler.scheduling_queue import make_delivery_key
from task_queue.redis_client import ensure_consumer_group
from workers.worker import Worker

settings = get_settings()


@pytest.mark.asyncio
async def test_idempotency_new_replay_and_conflict(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    headers = {"Idempotency-Key": "order-123-Key"}
    body = {"task_type": "echo", "payload": {"n": 1}, "priority": 5}

    r1 = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r1.status_code == 201
    assert "idempotency-replayed" not in {k.lower() for k in r1.headers}
    job_id = r1.json()["id"]

    # Equivalent replay -> 200 + Idempotency-Replayed: true
    r2 = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r2.status_code == 200
    assert r2.headers.get("Idempotency-Replayed") == "true"
    assert r2.json()["id"] == job_id

    # Case-sensitive key check: different case creates a new job
    r_case = await client.post("/api/v1/jobs", json=body, headers={"Idempotency-Key": "order-123-key"})
    assert r_case.status_code == 201
    assert r_case.json()["id"] != job_id

    # Conflicting request with same key -> 409
    r_conflict = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"n": 2}, "priority": 5},
        headers=headers,
    )
    assert r_conflict.status_code == 409

    total = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total == 2


@pytest.mark.asyncio
async def test_concurrent_identical_and_conflicting_submissions(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
) -> None:
    # 1. Concurrent identical requests
    headers_same = {"Idempotency-Key": "concurrent-same-1"}
    body = {"task_type": "echo", "payload": {"x": 1}}
    responses = await asyncio.gather(
        *[client.post("/api/v1/jobs", json=body, headers=headers_same) for _ in range(8)]
    )
    codes = [r.status_code for r in responses]
    assert codes.count(201) == 1
    assert codes.count(200) == 7
    ids = {r.json()["id"] for r in responses}
    assert len(ids) == 1
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 1

    # 2. Concurrent conflicting requests
    headers_diff = {"Idempotency-Key": "concurrent-diff-1"}
    r_a, r_b = await asyncio.gather(
        client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"v": "A"}}, headers=headers_diff),
        client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"v": "B"}}, headers=headers_diff),
    )
    pair_codes = sorted([r_a.status_code, r_b.status_code])
    assert pair_codes == [201, 409]

    total = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total == 2


@pytest.mark.asyncio
async def test_canonical_fingerprinting_equivalences_and_conflicts(
    client: AsyncClient,
    monkeypatch,
) -> None:
    headers = {"Idempotency-Key": "canon-1"}
    r1 = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"a": 1, "b": {"x": 10, "y": 20}, "arr": [1, 2]},
            "priority": 5,
            "scheduled_at": "2030-01-01T10:00:00Z",
        },
        headers=headers,
    )
    assert r1.status_code == 201
    job_id = r1.json()["id"]

    # Reordered object keys + equivalent timezone offset + explicit defaults
    r2 = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"b": {"y": 20, "x": 10}, "arr": [1, 2], "a": 1},
            "priority": 5,
            "scheduled_at": "2030-01-01T15:30:00+05:30",
            "max_attempts": settings.default_max_attempts,
            "execution_timeout_seconds": settings.default_execution_timeout_seconds,
        },
        headers=headers,
    )
    assert r2.status_code == 200
    assert r2.json()["id"] == job_id

    # Array order change -> 409
    r_arr = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"a": 1, "b": {"x": 10, "y": 20}, "arr": [2, 1]},
            "priority": 5,
            "scheduled_at": "2030-01-01T10:00:00Z",
        },
        headers=headers,
    )
    assert r_arr.status_code == 409

    # Priority, scheduled_at, max_attempts, timeout differences -> 409
    for diff in [
        {"priority": 6},
        {"scheduled_at": "2030-01-01T10:00:01Z"},
        {"max_attempts": 4},
        {"execution_timeout_seconds": 15.0},
    ]:
        payload = {
            "task_type": "echo",
            "payload": {"a": 1, "b": {"x": 10, "y": 20}, "arr": [1, 2]},
            "priority": 5,
            "scheduled_at": "2030-01-01T10:00:00Z",
            **diff,
        }
        res = await client.post("/api/v1/jobs", json=payload, headers=headers)
        assert res.status_code == 409

    # Replay after server defaults change: omitted fields still match, explicit conflict -> 409
    monkeypatch.setattr(settings, "default_max_attempts", 7)
    r_after_default_change = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"a": 1, "b": {"x": 10, "y": 20}, "arr": [1, 2]},
            "priority": 5,
            "scheduled_at": "2030-01-01T10:00:00Z",
        },
        headers=headers,
    )
    assert r_after_default_change.status_code == 200
    assert r_after_default_change.json()["id"] == job_id


@pytest.mark.asyncio
async def test_invalid_and_duplicate_idempotency_headers_and_no_header(
    client: AsyncClient,
) -> None:
    body = {"task_type": "echo", "payload": {"k": 1}}

    for bad_key in ["", "   ", "has space", "x" * 256, "bad\nkey"]:
        r = await client.post("/api/v1/jobs", json=body, headers={"Idempotency-Key": bad_key})
        assert r.status_code == 422

    # Duplicate Idempotency-Key headers
    r_dup_hdr = await client.post(
        "/api/v1/jobs",
        json=body,
        headers=[("Idempotency-Key", "k1"), ("Idempotency-Key", "k2")],
    )
    assert r_dup_hdr.status_code == 422

    # Requests without Idempotency-Key create distinct jobs
    r_no1 = await client.post("/api/v1/jobs", json=body)
    r_no2 = await client.post("/api/v1/jobs", json=body)
    assert r_no1.status_code == 201
    assert r_no2.status_code == 201
    assert r_no1.json()["id"] != r_no2.json()["id"]


@pytest.mark.asyncio
async def test_replay_running_completed_failed_without_reenqueue(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # Completed job replay
    headers_ok = {"Idempotency-Key": "replay-completed"}
    body_ok = {"task_type": "echo", "payload": {"done": True}}
    r1 = await client.post("/api/v1/jobs", json=body_ok, headers=headers_ok)
    job_id = r1.json()["id"]

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-idem-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    r_replay = await client.post("/api/v1/jobs", json=body_ok, headers=headers_ok)
    assert r_replay.status_code == 200
    assert r_replay.json()["id"] == job_id
    assert r_replay.json()["status"] == "completed"
    # Must NOT have re-enqueued into ready queue or stream
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 0
    assert await redis_client.xlen(settings.redis_stream_name) == 1

    # Failed job replay
    headers_fail = {"Idempotency-Key": "replay-failed"}
    body_fail = {"task_type": "fail_task", "payload": {"message": "perm"}}
    rf1 = await client.post("/api/v1/jobs", json=body_fail, headers=headers_fail)
    await Scheduler(redis_client=redis_client).run_cycle()
    await worker.run_once()

    rf_replay = await client.post("/api/v1/jobs", json=body_fail, headers=headers_fail)
    assert rf_replay.status_code == 200
    assert rf_replay.json()["id"] == rf1.json()["id"]
    assert rf_replay.json()["status"] == "failed"


@pytest.mark.asyncio
async def test_replay_after_redis_failure_repairs_and_preserves_retry_generation(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    headers = {"Idempotency-Key": "redis-fail-then-replay"}
    body = {"task_type": "echo", "payload": {"repair": True}}

    from task_queue.producer import JobQueueError, publish_job as real_publish_job

    async def failing_publish(client, job_id, **kwargs):
        raise JobQueueError(job_id=job_id, message=f"Job {job_id} was saved but failed to schedule in Redis")

    monkeypatch.setattr("app.services.job_service.publish_job", failing_publish)

    r_fail = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r_fail.status_code == 503
    job_id = r_fail.json()["job_id"]

    # Restore Redis and replay -> repairs delivery path and returns 200 with original job_id
    monkeypatch.setattr("app.services.job_service.publish_job", real_publish_job)

    r_ok = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r_ok.status_code == 200
    assert r_ok.json()["id"] == job_id
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 1

    # Simulate pending retry generation 1 with missing Redis entry -> replay repairs gen 1, not gen 0
    await redis_client.flushdb()
    async with session_factory() as session:
        job = (await session.execute(select(Job).where(Job.id == uuid.UUID(job_id)))).scalar_one()
        job.delivery_generation = 1
        job.attempt_count = 1
        job.next_attempt_at = datetime.now(timezone.utc) + timedelta(seconds=10)
        await session.commit()

    r_retry_replay = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r_retry_replay.status_code == 200
    assert await redis_client.hexists(
        settings.redis_scheduler_membership_key,
        make_delivery_key(job_id, 1),
    )
    assert not await redis_client.hexists(
        settings.redis_scheduler_membership_key,
        make_delivery_key(job_id, 0),
    )

