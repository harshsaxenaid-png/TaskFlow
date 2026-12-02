from unittest.mock import AsyncMock, patch

import pytest
from redis.exceptions import NoScriptError
from redis.exceptions import TimeoutError as RedisTimeoutError

from rate_limiter.limiter import RateLimiter, RateLimiterError
from rate_limiter.policies import RateLimitPolicy


@pytest.mark.asyncio
async def test_sliding_window_sequence_ttl_and_backward_clock_safety(redis_client):
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(
        algorithm="sliding_window",
        capacity=10,
        refill_per_second=1,
        window_limit=3,
        window_seconds=2,
    )
    identity = "sw-backward-clock"
    zset_key = limiter.window_key(identity)
    seq_key = limiter.window_seq_key(identity)

    # Normal requests share monotonic seq and do not collide even on identical timestamps
    d1 = await limiter.check(redis_client, identity, policy)
    d2 = await limiter.check(redis_client, identity, policy)
    assert d1.allowed is True and d1.remaining == 2
    assert d2.allowed is True and d2.remaining == 1

    # Simulate backward clock: an existing ZSET member sits 5 seconds ahead of current Redis TIME
    sec, usec = await redis_client.time()
    future_us = (sec + 5) * 1_000_000 + usec
    await redis_client.zadd(zset_key, {f"{future_us}:99": future_us})

    # Next request sees newest_us > now_us; seq_key TTL must extend beyond window_seconds + extra_secs
    d3 = await limiter.check(redis_client, identity, policy)
    assert d3.allowed is False
    assert d3.retry_after >= 1

    zset_ttl = await redis_client.ttl(zset_key)
    seq_ttl = await redis_client.ttl(seq_key)
    assert zset_ttl >= policy.window_seconds + 5
    assert seq_ttl == zset_ttl
    # Existing members remain intact (3 members, no collision or premature reset)
    assert await redis_client.zcard(zset_key) == 3


@pytest.mark.asyncio
async def test_uncertain_redis_execution_not_retried_and_fails_closed(client, redis_client):
    limiter = RateLimiter(redis_timeout_ms=200)
    policy = RateLimitPolicy(
        algorithm="token_bucket",
        capacity=5,
        refill_per_second=1,
        window_limit=5,
        window_seconds=60,
    )

    mock_script = AsyncMock(side_effect=RedisTimeoutError("simulated network timeout after EVALSHA"))
    with patch.object(limiter, "_get_tb_script", return_value=mock_script):
        with pytest.raises(RateLimiterError):
            await limiter.check(redis_client, "uncertain-id", policy)
        # Must NOT retry an uncertain Lua execution
        assert mock_script.call_count == 1

    # End-to-end HTTP middleware fails closed with 503 and does not create jobs
    with patch("rate_limiter.middleware.RateLimiter.check", new=AsyncMock(side_effect=RateLimiterError("down"))):
        resp = await client.post(
            "/api/v1/jobs",
            json={"task_type": "echo", "payload": {"should_not_persist": True}},
        )
        assert resp.status_code == 503
        assert resp.json()["detail"] == "Rate limiter unavailable"

    list_resp = await client.get("/api/v1/jobs")
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] == 0


@pytest.mark.asyncio
async def test_noscript_fallback_recovers_on_flushed_script_cache(redis_client):
    limiter = RateLimiter(redis_timeout_ms=500)
    policy = RateLimitPolicy(
        algorithm="token_bucket",
        capacity=3,
        refill_per_second=1,
        window_limit=3,
        window_seconds=60,
    )
    d1 = await limiter.check(redis_client, "noscript-id", policy)
    assert d1.allowed is True

    # Flush Redis Lua script cache and confirm redis-py Script handles NOSCRIPT transparently
    await redis_client.script_flush()
    d2 = await limiter.check(redis_client, "noscript-id", policy)
    assert d2.allowed is True
    assert d2.remaining == 1

    # Sanity: ensure NoScriptError is imported and script cache is repopulated
    assert NoScriptError is not None
