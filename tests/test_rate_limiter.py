import asyncio
import json
import time

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.job import Job
from rate_limiter.limiter import METRICS_KEY, RateLimiter
from rate_limiter.policies import RateLimitPolicy
from task_queue.redis_client import create_redis_client

settings = get_settings()


@pytest.mark.asyncio
async def test_token_bucket_burst_fractional_refill_cap_ttl_and_backward_clock(
    redis_client: Redis,
) -> None:
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(algorithm="token_bucket", capacity=3, refill_per_second=2)
    identity = "tb-test-1"

    # Initial full bucket: 3 allowed -> remaining 2, 1, 0
    r1 = await limiter.check(redis_client, identity, policy)
    r2 = await limiter.check(redis_client, identity, policy)
    r3 = await limiter.check(redis_client, identity, policy)
    assert (r1.allowed, r1.remaining) == (True, 2)
    assert (r2.allowed, r2.remaining) == (True, 1)
    assert (r3.allowed, r3.remaining) == (True, 0)

    # 4th request rejected with positive Retry-After
    r4 = await limiter.check(redis_client, identity, policy)
    assert r4.allowed is False
    assert r4.remaining == 0
    assert r4.retry_after >= 1

    # Fractional refill preservation: 2 tokens/sec -> 0.30s (~0.6 tok) + 0.30s (~0.6 tok) => >= 1 token
    await asyncio.sleep(0.30)
    r_mid = await limiter.check(redis_client, identity, policy)
    assert r_mid.allowed is False
    await asyncio.sleep(0.30)
    r_after = await limiter.check(redis_client, identity, policy)
    assert r_after.allowed is True

    # Safe TTL >= full refill time
    ttl = await redis_client.ttl(limiter.bucket_key(identity))
    assert ttl >= 2

    # Capacity cap after long inactivity (simulate old last_refill_us)
    bkey = limiter.bucket_key(identity)
    sec, usec = await redis_client.time()
    now_us = sec * 1_000_000 + usec
    await redis_client.hset(
        bkey,
        mapping={"tokens": "0", "last_refill_us": str(now_us - 60_000_000)},
    )
    r_capped = await limiter.check(redis_client, identity, policy)
    assert r_capped.allowed is True
    assert r_capped.remaining == 2  # capped at capacity=3, minus 1 = 2

    # Conservative backward clock handling: future last_refill_us grants 0 tokens & isn't moved back
    future_us = now_us + 10_000_000
    await redis_client.hset(
        bkey,
        mapping={"tokens": "0", "last_refill_us": str(future_us)},
    )
    r_back = await limiter.check(redis_client, identity, policy)
    assert r_back.allowed is False
    stored_last = int(await redis_client.hget(bkey, "last_refill_us"))
    assert stored_last == future_us


@pytest.mark.asyncio
async def test_token_bucket_concurrent_atomicity_independent_connections(
    redis_client: Redis,
) -> None:
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(algorithm="token_bucket", capacity=5, refill_per_second=1)
    identity = "tb-concurrent"

    clients = [create_redis_client(settings.test_redis_url) for _ in range(12)]
    try:
        t0 = time.monotonic()
        decisions = await asyncio.gather(
            *[limiter.check(c, identity, policy) for c in clients]
        )
        elapsed = time.monotonic() - t0
    finally:
        await asyncio.gather(*[c.aclose() for c in clients])

    allowed_count = sum(1 for d in decisions if d.allowed)
    max_possible = 5 + int(elapsed * 1) + (1 if elapsed >= 0.9 else 0)
    assert 5 <= allowed_count <= max_possible


@pytest.mark.asyncio
async def test_sliding_window_exact_rolling_boundary_and_backward_clock(
    redis_client: Redis,
) -> None:
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(algorithm="sliding_window", window_limit=4, window_seconds=1)
    identity = "sw-rolling"

    # 2 requests at t=0
    d1 = await limiter.check(redis_client, identity, policy)
    d2 = await limiter.check(redis_client, identity, policy)
    assert (d1.allowed, d1.remaining) == (True, 3)
    assert (d2.allowed, d2.remaining) == (True, 2)

    # 2 more at t=0.55s -> total 4 in rolling 1s window
    await asyncio.sleep(0.55)
    d3 = await limiter.check(redis_client, identity, policy)
    d4 = await limiter.check(redis_client, identity, policy)
    assert (d3.allowed, d3.remaining) == (True, 1)
    assert (d4.allowed, d4.remaining) == (True, 0)

    # 5th rejected and NOT inserted into Sorted Set
    d5 = await limiter.check(redis_client, identity, policy)
    assert d5.allowed is False
    assert d5.retry_after >= 1
    assert await redis_client.zcard(limiter.window_key(identity)) == 4

    # Wait until first 2 expire (past 1.05s from t=0) while last 2 are still active
    await asyncio.sleep(0.55)
    d6 = await limiter.check(redis_client, identity, policy)
    d7 = await limiter.check(redis_client, identity, policy)
    d8 = await limiter.check(redis_client, identity, policy)
    assert d6.allowed is True
    assert d7.allowed is True
    assert d8.allowed is False  # No fixed-window boundary burst!

    ttl = await redis_client.ttl(limiter.window_key(identity))
    assert ttl >= 1

    # Backward clock protection: entry in future is not prematurely pruned
    sec, usec = await redis_client.time()
    future_us = (sec + 5) * 1_000_000 + usec
    await redis_client.zadd(limiter.window_key(identity), {"future:1": future_us})
    await limiter.check(redis_client, identity, policy)
    assert await redis_client.zscore(limiter.window_key(identity), "future:1") == float(future_us)


@pytest.mark.asyncio
async def test_sliding_window_concurrent_atomicity_independent_connections(
    redis_client: Redis,
) -> None:
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(algorithm="sliding_window", window_limit=5, window_seconds=10)
    identity = "sw-concurrent"

    clients = [create_redis_client(settings.test_redis_url) for _ in range(12)]
    try:
        decisions = await asyncio.gather(
            *[limiter.check(c, identity, policy) for c in clients]
        )
    finally:
        await asyncio.gather(*[c.aclose() for c in clients])

    assert sum(1 for d in decisions if d.allowed) == 5
    assert sum(1 for d in decisions if not d.allowed) == 7
    assert await redis_client.zcard(limiter.window_key(identity)) == 5


@pytest.mark.asyncio
async def test_api_policies_keys_429_401_422_and_db_protection(
    client: AsyncClient,
    db_session: AsyncSession,
    redis_client: Redis,
    monkeypatch,
) -> None:
    policies_json = json.dumps(
        {
            "key-tb-secret": {"algorithm": "token_bucket", "capacity": 2, "refill_per_second": 1},
            "key-sw-secret": {"algorithm": "sliding_window", "window_limit": 2, "window_seconds": 10},
        }
    )
    monkeypatch.setattr(settings, "rate_limit_api_keys_json", policies_json)
    monkeypatch.setattr(settings, "rate_limit_default_algorithm", "token_bucket")
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 2)
    monkeypatch.setattr(settings, "rate_limit_refill_per_second", 1)

    # 1. Unknown and malformed X-API-Key rejected without creating Redis buckets
    r_unknown = await client.get("/api/v1/jobs", headers={"X-API-Key": "not-configured"})
    assert r_unknown.status_code == 401
    r_bad = await client.get("/api/v1/jobs", headers={"X-API-Key": "bad key"})
    assert r_bad.status_code == 422
    r_dup = await client.get(
        "/api/v1/jobs",
        headers=[("X-API-Key", "key-tb-secret"), ("X-API-Key", "key-sw-secret")],
    )
    assert r_dup.status_code == 422
    assert len(await redis_client.keys("taskflow:ratelimit:*")) == 0

    # 2. Key-1 (token_bucket capacity=2): 2 allowed, 3rd returns 429; no job created on 429
    for i in range(2):
        ok = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"i": i}},
            headers={"X-API-Key": "key-tb-secret"},
        )
        assert ok.status_code == 201
        assert ok.headers["X-RateLimit-Algorithm"] == "token_bucket"
        assert ok.headers["X-RateLimit-Limit"] == "2"

    r_429 = await client.post(
        "/api/v1/jobs",
        json={"task_type": "echo", "payload": {"i": 99}},
        headers={"X-API-Key": "key-tb-secret"},
    )
    assert r_429.status_code == 429
    assert int(r_429.headers["Retry-After"]) >= 1
    assert r_429.headers["Cache-Control"] == "no-store"
    assert r_429.headers["X-RateLimit-Remaining"] == "0"

    total_jobs = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total_jobs == 2

    # 3. Key-2 (sliding_window limit=2) has independent quota
    r_k2 = await client.get("/api/v1/jobs", headers={"X-API-Key": "key-sw-secret"})
    assert r_k2.status_code == 200
    assert r_k2.headers["X-RateLimit-Algorithm"] == "sliding_window"
    assert r_k2.headers["X-RateLimit-Remaining"] == "1"

    # 4. Anonymous shared quota is independent of keys
    r_anon = await client.get("/api/v1/jobs")
    assert r_anon.status_code == 200
    assert r_anon.headers["X-RateLimit-Remaining"] == "1"

    # 5. Excluded routes remain accessible even after anonymous quota exhausted
    await client.get("/api/v1/jobs")
    assert (await client.get("/api/v1/jobs")).status_code == 429
    assert (await client.get("/health")).status_code == 200
    assert (await client.get("/docs")).status_code == 200
    assert (await client.get("/openapi.json")).status_code == 200

    # 6. Bounded metrics recorded
    metrics = await redis_client.hgetall(METRICS_KEY)
    assert int(metrics["allowed_total"]) == 5
    assert int(metrics["rejected_total"]) == 2
    assert set(metrics.keys()).issubset(
        {
            "allowed_total",
            "rejected_total",
            "token_bucket_allowed",
            "token_bucket_rejected",
            "sliding_window_allowed",
            "sliding_window_rejected",
        }
    )


@pytest.mark.asyncio
async def test_redis_failure_fail_closed_503_and_noscript_recovery(
    client: AsyncClient,
    redis_client: Redis,
    monkeypatch,
) -> None:
    # 1. SCRIPT FLUSH -> NOSCRIPT recovery works transparently
    await redis_client.script_flush()
    r_ok = await client.get("/api/v1/jobs")
    assert r_ok.status_code == 200

    # 2. Redis failure -> HTTP 503 fail closed
    async def failing_evalsha(*args, **kwargs):
        raise RedisError("Simulated Redis failure")

    monkeypatch.setattr(redis_client, "evalsha", failing_evalsha)
    monkeypatch.setattr(redis_client, "eval", failing_evalsha)

    r_503 = await client.post("/api/v1/jobs", json={"task_type": "echo", "payload": {}})
    assert r_503.status_code == 503


@pytest.mark.asyncio
async def test_idempotent_replay_consumes_http_quota_without_duplicating_job(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch,
) -> None:
    monkeypatch.setattr(settings, "rate_limit_bucket_capacity", 3)
    headers = {"Idempotency-Key": "rate-idem-1"}
    body = {"task_type": "echo", "payload": {"idem": True}}

    r1 = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r1.status_code == 201
    assert r1.headers["X-RateLimit-Remaining"] == "2"

    r2 = await client.post("/api/v1/jobs", json=body, headers=headers)
    assert r2.status_code == 200
    assert r2.headers.get("Idempotency-Replayed") == "true"
    assert r2.headers["X-RateLimit-Remaining"] == "1"
    assert r2.json()["id"] == r1.json()["id"]

    total_jobs = (await db_session.execute(select(func.count()).select_from(Job))).scalar_one()
    assert total_jobs == 1

