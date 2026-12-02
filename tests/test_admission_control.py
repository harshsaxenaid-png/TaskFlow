import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.models.job import AdmissionControl, Job, JobStatus
from app.services.admission_control import get_queue_capacity_snapshot
from rate_limiter.limiter import RateLimiter, RateLimiterError
from rate_limiter.policies import RateLimitPolicy
from scheduler.reconciliation import Reconciler
from scheduler.scheduler import Scheduler
from task_queue.producer import JobQueueError
from task_queue.redis_client import ensure_consumer_group
from workers.worker import Worker

settings = get_settings()


@pytest.mark.asyncio
async def test_admission_below_and_at_capacity_and_headers(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "max_outstanding_jobs", 2)
    monkeypatch.setattr(settings, "queue_full_retry_after_seconds", 3)
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 20)

    r1 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"n": 1}})
    r2 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"n": 2}})
    assert r1.status_code == 201
    assert r2.status_code == 201
    assert "X-Instance-ID" in r1.headers

    # At capacity -> 503 queue_full, rate-limit headers preserved, no DB/Redis entry
    r3 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"n": 3}})
    assert r3.status_code == 503
    body = r3.json()
    assert body["code"] == "queue_full"
    assert r3.headers["Retry-After"] == "3"
    assert r3.headers["Cache-Control"] == "no-store"
    assert "X-RateLimit-Remaining" in r3.headers

    total = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total == 2
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 2

    # GET endpoints remain accessible at full capacity
    assert (await client.get("/api/v1/jobs")).status_code == 200
    assert (await client.get("/api/v1/jobs/dlq")).status_code == 200

    snap = await get_queue_capacity_snapshot(db_session)
    assert snap.max_outstanding_jobs == 2
    assert snap.outstanding_jobs == 2
    assert snap.available_capacity == 0
    assert snap.pending_jobs == 2
    assert snap.running_jobs == 0


@pytest.mark.asyncio
async def test_concurrent_submissions_cannot_exceed_capacity(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "max_outstanding_jobs", 3)
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 50)

    responses = await asyncio.gather(
        *[
            client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"i": i}})
            for i in range(8)
        ]
    )
    codes = [r.status_code for r in responses]
    assert codes.count(201) == 3
    assert codes.count(503) == 5

    total = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total == 3


@pytest.mark.asyncio
async def test_idempotency_at_full_capacity_and_concurrent_same_key(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "max_outstanding_jobs", 2)
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 50)

    # Concurrent identical requests with same key consume only 1 slot
    hdrs = {"Idempotency-Key": "cap-idem-1"}
    body = {"task_type": "echo", "payload": {"a": 1}}
    resps = await asyncio.gather(
        *[client.post("/api/v1/jobs", json=body, headers=hdrs) for _ in range(4)]
    )
    assert [r.status_code for r in resps].count(201) == 1
    assert [r.status_code for r in resps].count(200) == 3

    # Fill 2nd slot
    r2 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"b": 2}})
    assert r2.status_code == 201

    # Capacity is now full (2/2): equivalent replay still returns 200
    r_replay = await client.post("/api/v1/jobs", json=body, headers=hdrs)
    assert r_replay.status_code == 200
    assert r_replay.headers.get("Idempotency-Replayed") == "true"

    # Conflicting key reuse still returns 409 even at full capacity
    r_conflict = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"a": 999}},
        headers=hdrs,
    )
    assert r_conflict.status_code == 409


@pytest.mark.asyncio
async def test_completed_and_failed_jobs_release_capacity_and_reconcile_at_full_capacity(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "max_outstanding_jobs", 2)
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 50)

    # 1. Delayed job + immediate job fill capacity (2/2)
    future = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
    r_del = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"d": 1}, "scheduled_at": future},
    )
    r_imm = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"i": 1}})
    assert r_del.status_code == 201
    assert r_imm.status_code == 201

    # Capacity full
    assert (
        await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {}})
    ).status_code == 503

    # Execute immediate job -> completes and releases 1 slot
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="cap-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    # Now 1 slot is free; submit a job whose Redis publish fails (still consumes capacity!)
    async def failing_publish(c, job_id, **kwargs):
        raise JobQueueError(job_id=job_id, message="Redis down")

    monkeypatch.setattr("app.services.job_service.publish_job", failing_publish)
    r_pub_fail = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"f": 1}})
    assert r_pub_fail.status_code == 503
    failed_pub_id = uuid.UUID(r_pub_fail.json()["job_id"])

    # Capacity is full again (1 delayed + 1 unqueued pending = 2/2)
    assert (
        await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {}})
    ).status_code == 503

    # Reconciliation repairs the unqueued job even while capacity is full
    stats = await Reconciler(redis_client=redis_client, session_factory=session_factory).reconcile_once()
    assert stats.pending_repaired == 1
    assert failed_pub_id is not None

    # Lowering capacity below existing outstanding jobs does not delete existing jobs
    monkeypatch.setattr(settings, "max_outstanding_jobs", 1)
    assert (
        await db_session.execute(
            select(func.count()).select_from(Job).where(Job.status == JobStatus.PENDING)
        )
    ).scalar_one() == 2


@pytest.mark.asyncio
async def test_admission_lock_timeout_fails_safely(
    client: AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "admission_lock_timeout_ms", 100)
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 20)

    # Hold the singleton row lock in a separate session
    async with session_factory() as holder:
        await holder.execute(
            select(AdmissionControl.id).where(AdmissionControl.id == 1).with_for_update()
        )
        r = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {"lock": 1}})
        assert r.status_code == 503
        assert r.json()["code"] == "admission_unavailable"
        await holder.rollback()


@pytest.mark.asyncio
async def test_rate_limited_request_does_not_reach_admission(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 1)
    monkeypatch.setattr(settings, "max_outstanding_jobs", 10)

    r1 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {}})
    assert r1.status_code == 201

    r2 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {}})
    assert r2.status_code == 429

    total = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total == 1


@pytest.mark.asyncio
async def test_sliding_window_sequence_expiration_and_no_uncertain_retry(
    redis_client: Redis,
    monkeypatch,
) -> None:
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(algorithm="sliding_window", window_limit=2, window_seconds=2)
    identity = "sw-seq-ttl"

    d1 = await limiter.check(redis_client, identity, policy)
    assert d1.allowed is True

    ttl_zset = await redis_client.ttl(limiter.window_key(identity))
    ttl_seq = await redis_client.ttl(limiter.window_seq_key(identity))
    assert ttl_zset >= 2
    assert ttl_seq >= ttl_zset

    # Verify uncertain Redis failure is NOT automatically retried
    calls = 0

    async def timeout_evalsha(*args, **kwargs):
        nonlocal calls
        calls += 1
        raise TimeoutError("Simulated Redis timeout")

    monkeypatch.setattr(redis_client, "evalsha", timeout_evalsha)
    with pytest.raises(RateLimiterError):
        await limiter.check(redis_client, identity, policy)
    assert calls == 1

