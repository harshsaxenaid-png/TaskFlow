import asyncio
import time
import uuid

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from scheduler.scheduler import Scheduler
from task_queue.redis_client import ensure_consumer_group
from workers import tasks as worker_tasks
from workers.worker import Worker, default_consumer_name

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
async def test_concurrent_execution_within_single_worker(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    entered = 0
    both_entered = asyncio.Event()

    async def barrier_task(payload):
        nonlocal entered
        entered += 1
        if entered == 2:
            both_entered.set()
        await asyncio.wait_for(both_entered.wait(), timeout=2.0)
        return {"index": payload["index"]}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "barrier_task", barrier_task)

    job_ids = []
    for i in range(2):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "barrier_task", "payload": {"index": i}},
        )
        assert resp.status_code == 201
        job_ids.append(resp.json()["id"])

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-concurrent-worker",
        block_ms=100,
        concurrency=2,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def all_completed():
            statuses = []
            for jid in job_ids:
                r = await client.get(f"/api/v1/jobs/{jid}/status")
                statuses.append(r.json()["status"])
            return all(s == "completed" for s in statuses)

        await poll_until(all_completed, timeout=5.0)
        assert both_entered.is_set()
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_concurrency_limit_never_exceeded(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    active = 0
    max_active = 0

    async def tracked_task(payload):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.15)
        active -= 1
        return {"ok": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "tracked_task", tracked_task)

    job_ids = []
    for i in range(6):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "tracked_task", "payload": {"i": i}},
        )
        job_ids.append(resp.json()["id"])

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-bounded-worker",
        block_ms=100,
        concurrency=2,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def all_completed():
            for jid in job_ids:
                r = await client.get(f"/api/v1/jobs/{jid}/status")
                if r.json()["status"] != "completed":
                    return False
            return True

        await poll_until(all_completed, timeout=5.0)
        assert max_active == 2
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_concurrency_one_preserves_sequential_execution(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    with pytest.raises(ValueError):
        Worker(redis_client=redis_client, session_factory=session_factory, concurrency=0)

    active = 0
    max_active = 0

    async def seq_task(payload):
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await asyncio.sleep(0.05)
        active -= 1
        return {"seq": payload["i"]}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "seq_task", seq_task)

    job_ids = []
    for i in range(3):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "seq_task", "payload": {"i": i}},
        )
        job_ids.append(resp.json()["id"])

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-seq-worker",
        block_ms=100,
        concurrency=1,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def all_completed():
            for jid in job_ids:
                r = await client.get(f"/api/v1/jobs/{jid}/status")
                if r.json()["status"] != "completed":
                    return False
            return True

        await poll_until(all_completed, timeout=5.0)
        assert max_active == 1
    finally:
        stop_event.set()
        await worker_task


@pytest.mark.asyncio
async def test_failure_isolation_during_concurrent_execution(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    async def slow_ok(payload):
        await asyncio.sleep(0.15)
        return {"ok": payload["i"]}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "slow_ok", slow_ok)

    fail_resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "fail_task", "payload": {"message": "isolated_boom"}},
    )
    ok_ids = []
    for i in range(3):
        r = await client.post(
            "/api/v1/jobs",
            json={"task_type": "slow_ok", "payload": {"i": i}},
        )
        ok_ids.append(r.json()["id"])

    fail_id = fail_resp.json()["id"]
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    stop_event = asyncio.Event()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-isolation-worker",
        block_ms=100,
        concurrency=4,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    try:
        async def all_done():
            f = (await client.get(f"/api/v1/jobs/{fail_id}")).json()
            if f["status"] != "failed":
                return False
            for jid in ok_ids:
                o = (await client.get(f"/api/v1/jobs/{jid}")).json()
                if o["status"] != "completed":
                    return False
            return True

        await poll_until(all_done, timeout=5.0)
        pending_info = await redis_client.xpending(
            settings.redis_stream_name,
            settings.redis_consumer_group,
        )
        assert pending_info["pending"] == 0
    finally:
        stop_event.set()
        await worker_task


def test_unique_consumer_identities(monkeypatch) -> None:
    monkeypatch.setattr("workers.worker.settings.redis_consumer_name", "")
    names = {default_consumer_name() for _ in range(5)}
    assert len(names) == 5


@pytest.mark.asyncio
async def test_two_workers_share_consumer_group(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    async def quick_io(payload):
        await asyncio.sleep(0.08)
        return {"i": payload["i"]}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "quick_io", quick_io)

    job_ids = []
    for i in range(6):
        r = await client.post(
            "/api/v1/jobs",
            json={"task_type": "quick_io", "payload": {"i": i}},
        )
        job_ids.append(r.json()["id"])

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    w1 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="worker-alpha",
        block_ms=100,
        concurrency=2,
    )
    w2 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="worker-beta",
        block_ms=100,
        concurrency=2,
    )
    t1 = asyncio.create_task(w1.run_forever(stop_event=stop_event))
    t2 = asyncio.create_task(w2.run_forever(stop_event=stop_event))

    try:
        async def all_done():
            for jid in job_ids:
                r = await client.get(f"/api/v1/jobs/{jid}/status")
                if r.json()["status"] != "completed":
                    return False
            return True

        await poll_until(all_done, timeout=5.0)
        consumers = await redis_client.xinfo_consumers(
            settings.redis_stream_name,
            settings.redis_consumer_group,
        )
        consumer_names = {c["name"] for c in consumers}
        assert {"worker-alpha", "worker-beta"}.issubset(consumer_names)
    finally:
        stop_event.set()
        await asyncio.gather(t1, t2)


@pytest.mark.asyncio
async def test_atomic_pending_to_running_prevents_duplicate_execution(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    exec_count = 0
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_task(payload):
        nonlocal exec_count
        exec_count += 1
        started.set()
        await asyncio.wait_for(release.wait(), timeout=2.0)
        return {"count": exec_count}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "gated_task", gated_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "gated_task", "payload": {}},
    )
    job_id = resp.json()["id"]

    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    # Duplicate message for the same job_id
    dup_msg_id = await redis_client.xadd(settings.redis_stream_name, {"job_id": job_id})
    w1 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="worker-acquire-1",
        block_ms=100,
        concurrency=1,
    )
    w2 = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="worker-acquire-2",
        block_ms=100,
        concurrency=1,
    )

    entries1 = await redis_client.xreadgroup(
        settings.redis_consumer_group, w1.consumer_name, {settings.redis_stream_name: ">"}, count=1
    )
    msg1_id, fields1 = entries1[0][1][0]

    task1 = asyncio.create_task(w1.process_message(msg1_id, fields1))
    await asyncio.wait_for(started.wait(), timeout=2.0)

    # Second worker attempts to process the duplicate message while job is running
    entries2 = await redis_client.xreadgroup(
        settings.redis_consumer_group, w2.consumer_name, {settings.redis_stream_name: ">"}, count=1
    )
    msg2_id, fields2 = entries2[0][1][0]
    assert msg2_id == dup_msg_id
    await w2.process_message(msg2_id, fields2)

    assert exec_count == 1
    # Duplicate message was left unacknowledged because job is currently running
    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 2

    release.set()
    await task1

    # Now only the duplicate message remains pending
    pending_after = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_after["pending"] == 1


@pytest.mark.asyncio
async def test_graceful_shutdown_finishes_active_job(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    started = asyncio.Event()

    async def medium_task(payload):
        started.set()
        await asyncio.sleep(0.2)
        return {"graceful": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "medium_task", medium_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "medium_task", "payload": {}},
    )
    job_id = resp.json()["id"]

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-graceful-worker",
        block_ms=100,
        concurrency=2,
        shutdown_grace_seconds=2.0,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    await asyncio.wait_for(started.wait(), timeout=2.0)
    stop_event.set()
    await worker_task

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "completed"
    assert detail["result"] == {"graceful": True}

    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 0


@pytest.mark.asyncio
async def test_grace_period_expiry_leaves_job_unacknowledged_and_not_failed(
    client: AsyncClient,
    redis_client: Redis,
    session_factory: async_sessionmaker[AsyncSession],
    monkeypatch,
) -> None:
    started = asyncio.Event()

    async def very_long_task(payload):
        started.set()
        await asyncio.sleep(5.0)
        return {"never": True}

    monkeypatch.setitem(worker_tasks.TASK_REGISTRY, "very_long_task", very_long_task)

    resp = await client.post(
        "/api/v1/jobs",
        json={"task_type": "very_long_task", "payload": {}},
    )
    job_id = resp.json()["id"]

    stop_event = asyncio.Event()
    await ensure_consumer_group(redis_client)
    await Scheduler(redis_client=redis_client).run_cycle()
    worker = Worker(
        redis_client=redis_client,
        session_factory=session_factory,
        consumer_name="test-cancel-worker",
        block_ms=100,
        concurrency=1,
        shutdown_grace_seconds=0.1,
    )
    worker_task = asyncio.create_task(worker.run_forever(stop_event=stop_event))

    await asyncio.wait_for(started.wait(), timeout=2.0)
    stop_event.set()
    await worker_task

    detail = (await client.get(f"/api/v1/jobs/{job_id}")).json()
    assert detail["status"] == "running"
    assert detail["error"] is None

    pending_info = await redis_client.xpending(
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert pending_info["pending"] == 1

