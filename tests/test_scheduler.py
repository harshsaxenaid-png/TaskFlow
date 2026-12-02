import asyncio
import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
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
async def test_immediate_and_delayed_enqueue_and_schema_validation(
    client: AsyncClient,
    redis_client: Redis,
) -> None:
    # Naive timestamp rejected with 422
    bad_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {},
            "scheduled_at": "2030-01-01T10:00:00",
        },
    )
    assert bad_resp.status_code == 422

    # Past timestamp -> ready queue, normalized to UTC
    past_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"kind": "past"},
            "scheduled_at": "2020-01-01T12:00:00+02:00",
        },
    )
    assert past_resp.status_code == 201
    past_id = past_resp.json()["id"]
    assert past_resp.json()["scheduled_at"] == "2020-01-01T10:00:00Z"

    # Future timestamp -> delayed queue
    future_dt = datetime.now(timezone.utc) + timedelta(seconds=30)
    future_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"kind": "future"},
            "priority": 9,
            "scheduled_at": future_dt.isoformat(),
        },
    )
    assert future_resp.status_code == 201
    future_id = future_resp.json()["id"]

    ready_members = await redis_client.zrange(settings.redis_scheduler_ready_key, 0, -1)
    delayed_members = await redis_client.zrange(settings.redis_scheduler_delayed_key, 0, -1)
    assert len(ready_members) == 1
    assert ready_members[0].endswith(f":{past_id}:0")
    assert delayed_members == [f"{future_id}:0"]


@pytest.mark.asyncio
async def test_priority_dispatch_order(client: AsyncClient, redis_client: Redis) -> None:
    priorities = [1, 5, 10, 3, 8]
    id_by_priority = {}
    for p in priorities:
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"priority": p}, "priority": p},
        )
        assert resp.status_code == 201
        id_by_priority[p] = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client, max_stream_backlog=10)
    promoted, dispatched = await scheduler.run_cycle()
    assert promoted == 0
    assert dispatched == 5

    stream_entries = await redis_client.xrange(settings.redis_stream_name)
    dispatched_ids = [fields["job_id"] for _mid, fields in stream_entries]
    assert dispatched_ids == [
        id_by_priority[10],
        id_by_priority[8],
        id_by_priority[5],
        id_by_priority[3],
        id_by_priority[1],
    ]
    assert await redis_client.hlen(settings.redis_scheduler_membership_key) == 0


@pytest.mark.asyncio
async def test_equal_priority_fifo_order(client: AsyncClient, redis_client: Redis) -> None:
    submitted_ids = []
    for i in range(5):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"seq": i}, "priority": 5},
        )
        assert resp.status_code == 201
        submitted_ids.append(resp.json()["id"])

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client, max_stream_backlog=10).run_cycle()

    stream_entries = await redis_client.xrange(settings.redis_stream_name)
    dispatched_ids = [fields["job_id"] for _mid, fields in stream_entries]
    assert dispatched_ids == submitted_ids


@pytest.mark.asyncio
async def test_delayed_job_promotion_and_priority_selection(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # Future high-priority job (30s) must NOT block immediate low-priority job
    far_future = datetime.now(timezone.utc) + timedelta(seconds=30)
    far_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"far": True},
            "priority": 10,
            "scheduled_at": far_future.isoformat(),
        },
    )
    far_id = far_resp.json()["id"]

    # Immediate job
    imm_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"imm": True}, "priority": 2},
    )
    imm_id = imm_resp.json()["id"]

    # Short-delay job (0.35s relative to authoritative Redis server TIME)
    r_sec, r_usec = await redis_client.time()
    redis_now = datetime.fromtimestamp(r_sec + r_usec / 1_000_000.0, tz=timezone.utc)
    short_future = redis_now + timedelta(milliseconds=350)
    short_resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"short": True},
            "priority": 8,
            "scheduled_at": short_future.isoformat(),
        },
    )
    short_id = short_resp.json()["id"]

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client, max_stream_backlog=10)
    await scheduler.run_cycle()

    # Only immediate job is dispatched now
    entries_now = await redis_client.xrange(settings.redis_stream_name)
    assert [f["job_id"] for _, f in entries_now] == [imm_id]

    # Wait deterministically until authoritative Redis server TIME reaches short_future
    deadline = asyncio.get_running_loop().time() + 3.0
    while True:
        cur_sec, cur_usec = await redis_client.time()
        cur_redis_ts = cur_sec + cur_usec / 1_000_000.0
        if cur_redis_ts >= short_future.timestamp():
            break
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("Timed out waiting for Redis server time to reach short_future")
        await asyncio.sleep(0.05)

    promoted, dispatched = await scheduler.run_cycle()
    assert promoted == 1
    assert dispatched == 1

    entries_after = await redis_client.xrange(settings.redis_stream_name)
    assert [f["job_id"] for _, f in entries_after] == [imm_id, short_id]
    # Far future job still in delayed queue
    assert await redis_client.zrange(settings.redis_scheduler_delayed_key, 0, -1) == [f"{far_id}:0"]


@pytest.mark.asyncio
async def test_worker_defensive_scheduled_at_check_blocks_premature_execution(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    future_dt = datetime.now(timezone.utc) + timedelta(seconds=30)
    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"premature": True},
            "scheduled_at": future_dt.isoformat(),
        },
    )
    job_id = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    # Manually push directly to stream to simulate clock skew / premature dispatch
    await redis_client.xadd(settings.redis_stream_name, {"job_id": job_id})

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-defensive-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "pending"
    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 1


@pytest.mark.asyncio
async def test_concurrent_duplicate_enqueue_preserves_single_entry_and_fifo(
    redis_client: Redis,
) -> None:
    queue = SchedulingQueue(redis_client=redis_client)
    job_a = uuid.uuid4()
    job_b = uuid.uuid4()

    res_a = await queue.enqueue(job_a, priority=5)
    assert res_a.outcome == "ready"
    res_b = await queue.enqueue(job_b, priority=5)
    assert res_b.outcome == "ready"

    # Concurrent duplicate enqueue attempts for job_a with higher priority
    results = await asyncio.gather(*[queue.enqueue(job_a, priority=10) for _ in range(5)])
    assert all(r.outcome == "duplicate" for r in results)

    ready_members = await redis_client.zrange(settings.redis_scheduler_ready_key, 0, -1, withscores=True)
    assert len(ready_members) == 2
    # job_a retains original priority 5 (score -5.0) and stays ahead of job_b in FIFO
    assert ready_members[0][0].endswith(f":{job_a}:0")
    assert ready_members[0][1] == -5.0
    assert ready_members[1][0].endswith(f":{job_b}:0")

    meta_a = json.loads(
        await redis_client.hget(settings.redis_scheduler_membership_key, f"{job_a}:0")
    )
    assert meta_a["priority"] == 5
    assert meta_a["location"] == "ready"


@pytest.mark.asyncio
async def test_stream_backlog_enforcement(client: AsyncClient, redis_client: Redis) -> None:
    for i in range(5):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"i": i}, "priority": i + 1},
        )
        assert resp.status_code == 201

    await ensure_consumer_group(redis_client)
    scheduler = Scheduler(redis_client=redis_client, max_stream_backlog=2, batch_size=10)

    # Cycle 1: lag=0, max_backlog=2 -> dispatches 2
    _, d1 = await scheduler.run_cycle()
    assert d1 == 2
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 3

    # Cycle 2: lag=2, capacity=0 -> dispatches 0
    _, d2 = await scheduler.run_cycle()
    assert d2 == 0
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 3

    # Consumer reads 1 message (lag drops to 1) -> next cycle dispatches 1
    await redis_client.xreadgroup(
        settings.redis_consumer_group,
        "test-consumer",
        {settings.redis_stream_name: ">"},
        count=1,
    )
    _, d3 = await scheduler.run_cycle()
    assert d3 == 1
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 2


@pytest.mark.asyncio
async def test_unavailable_lag_suspends_dispatch_and_resumes(
    client: AsyncClient,
    redis_client: Redis,
    caplog,
) -> None:
    # Submit 1 immediate job and 1 due delayed job (using a tiny delay)
    imm_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"a": 1}, "priority": 5},
    )
    imm_id = imm_resp.json()["id"]

    # Do NOT create consumer group yet -> lag is unavailable!
    scheduler = Scheduler(
        redis_client=redis_client,
        max_stream_backlog=5,
        lag_warn_interval_seconds=0.0,
    )

    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        _, dispatched = await scheduler.run_cycle()

    assert dispatched == 0
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 1
    assert "suspending stream dispatch" in caplog.text

    # Now initialize the consumer group so lag becomes valid (0) -> dispatch resumes
    await ensure_consumer_group(redis_client)
    _, dispatched_after = await scheduler.run_cycle()
    assert dispatched_after == 1
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 0
    entries = await redis_client.xrange(settings.redis_stream_name)
    assert [f["job_id"] for _, f in entries] == [imm_id]


@pytest.mark.asyncio
async def test_scheduler_restart_preserves_queued_jobs(
    client: AsyncClient,
    redis_client: Redis,
) -> None:
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"restart": True}, "priority": 7},
    )
    job_id = resp.json()["id"]

    # First scheduler instance stops before dispatching (e.g. backlog full / stopped)
    await ensure_consumer_group(redis_client)
    s1 = Scheduler(redis_client=redis_client)
    stop1 = asyncio.Event()
    stop1.set()
    await s1.run_forever(stop_event=stop1)

    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 1

    # Second scheduler instance starts and dispatches the preserved job
    s2 = Scheduler(redis_client=redis_client)
    _, dispatched = await s2.run_cycle()
    assert dispatched == 1
    entries = await redis_client.xrange(settings.redis_stream_name)
    assert [f["job_id"] for _, f in entries] == [job_id]


@pytest.mark.asyncio
async def test_worker_strict_redis_time_blocks_0_5s_early_job(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    sec, usec = await redis_client.time()
    redis_now = datetime.fromtimestamp(sec + usec / 1_000_000, tz=timezone.utc)
    early_dt = redis_now + timedelta(milliseconds=500)

    resp = await client.post(
        "/api/v1/jobs",
        json={
            "task_type": "echo",
            "payload": {"strict": True},
            "scheduled_at": early_dt.isoformat(),
        },
    )
    job_id = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    await redis_client.xadd(settings.redis_stream_name, {"job_id": job_id})

    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-strict-worker",
        block_ms=100,
        concurrency=1,
    )
    await worker.run_once()

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "pending"
    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 1


@pytest.mark.asyncio
async def test_existing_consumer_group_with_null_lag_suspends_and_resumes(
    client: AsyncClient,
    redis_client: Redis,
    caplog,
    monkeypatch,
) -> None:
    await ensure_consumer_group(redis_client)
    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"null_lag": True}, "priority": 5},
    )
    job_id = resp.json()["id"]

    queue = SchedulingQueue(redis_client=redis_client)
    scheduler = Scheduler(
        redis_client=redis_client,
        queue=queue,
        max_stream_backlog=5,
        lag_warn_interval_seconds=0.0,
    )

    original_dispatch_script = queue._dispatch_script

    async def null_lag_script(*args, **kwargs):
        return ["ERR_LAG", "consumer group lag unavailable"]

    monkeypatch.setattr(queue, "_dispatch_script", null_lag_script)
    with caplog.at_level(logging.WARNING, logger="taskflow.scheduler"):
        _, d1 = await scheduler.run_cycle()

    assert d1 == 0
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 1
    assert "suspending stream dispatch" in caplog.text

    # Restore real Lua script -> automatic resumption
    monkeypatch.setattr(queue, "_dispatch_script", original_dispatch_script)
    _, d2 = await scheduler.run_cycle()
    assert d2 == 1
    assert await redis_client.zcard(settings.redis_scheduler_ready_key) == 0
    entries = await redis_client.xrange(settings.redis_stream_name)
    assert [f["job_id"] for _, f in entries] == [job_id]

