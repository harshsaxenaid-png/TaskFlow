import asyncio
import json
import os
import statistics
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine

from app.models.job import Job
from rate_limiter.limiter import RateLimiter
from rate_limiter.policies import RateLimitPolicy

BENCH_REDIS_URL = os.getenv("BENCH_REDIS_URL", "redis://127.0.0.1:16379/0")
BENCH_API_URL = os.getenv("BENCH_API_URL", "http://127.0.0.1:18000")
BENCH_DB_URL = os.getenv(
    "BENCH_DB_URL",
    "postgresql+asyncpg://taskflow:taskflow_password@127.0.0.1:15432/taskflow_bench",
)
RESULTS_DIR = Path(__file__).resolve().parent / "results"


def _pct(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round(q * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 3)


async def _bench_lua_scenario(
    redis_client: Redis,
    limiter: RateLimiter,
    *,
    name: str,
    policy: RateLimitPolicy,
    total_requests: int,
    concurrency: int,
    unique_identities: bool,
) -> dict[str, Any]:
    run_tag = uuid.uuid4().hex[:8]
    sem = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    allowed = 0
    rejected = 0
    sample_key: str | None = None

    # Warm-up 20 calls so Lua scripts are cached in Redis
    warm_policy = RateLimitPolicy(
        algorithm=policy.algorithm,
        capacity=10000,
        refill_per_second=1000,
        window_limit=10000,
        window_seconds=60,
    )
    for i in range(20):
        await limiter.check(redis_client, f"warm-{run_tag}-{i}", warm_policy)

    async def _one(i: int) -> tuple[bool, float, str]:
        ident = f"bench-{run_tag}-{i if unique_identities else 'shared'}"
        async with sem:
            t0 = time.perf_counter()
            dec = await limiter.check(redis_client, ident, policy)
            dt_ms = (time.perf_counter() - t0) * 1000.0
            return dec.allowed, dt_ms, ident

    t_start = time.perf_counter()
    results = await asyncio.gather(*(_one(i) for i in range(total_requests)))
    elapsed = time.perf_counter() - t_start

    for is_ok, dt_ms, ident in results:
        latencies_ms.append(dt_ms)
        if sample_key is None:
            sample_key = (
                limiter.bucket_key(ident)
                if policy.algorithm == "token_bucket"
                else limiter.window_key(ident)
            )
        if is_ok:
            allowed += 1
        else:
            rejected += 1

    latencies_ms.sort()
    mem_bytes = None
    if sample_key:
        try:
            mem_bytes = await redis_client.memory_usage(sample_key)
        except Exception:
            mem_bytes = None

    return {
        "scenario": name,
        "algorithm": policy.algorithm,
        "workload": "accepted_unique_keys" if unique_identities else "saturated_shared_key",
        "total_requests": total_requests,
        "concurrency": concurrency,
        "elapsed_seconds": round(elapsed, 4),
        "decisions_per_sec": round(total_requests / elapsed, 2) if elapsed > 0 else 0.0,
        "allowed": allowed,
        "rejected": rejected,
        "mean_ms": round(statistics.mean(latencies_ms), 3),
        "p50_ms": _pct(latencies_ms, 0.50),
        "p95_ms": _pct(latencies_ms, 0.95),
        "p99_ms": _pct(latencies_ms, 0.99),
        "sample_redis_key_bytes": mem_bytes,
    }


async def run_http_distributed_enforcement() -> dict[str, Any]:
    """Verify distributed Token Bucket & Sliding Window enforcement over Nginx (3 API replicas)."""
    engine = create_async_engine(BENCH_DB_URL, pool_size=2, max_overflow=2)
    async with engine.begin() as conn:
        before_count = (await conn.execute(select(func.count()).select_from(Job))).scalar_one()

    async with httpx.AsyncClient(base_url=BENCH_API_URL, timeout=10.0) as client:
        # 1. Token Bucket: bench-tb (capacity=10, refill_per_second=2)
        async def _post_tb(i: int):
            return await client.post(
                "/api/v1/jobs",
                headers={"X-API-Key": "bench-tb"},
                json={"task_type": "echo", "payload": {"rl": i}},
            )

        tb_resps = await asyncio.gather(*(_post_tb(i) for i in range(20)))
        tb_201 = sum(1 for r in tb_resps if r.status_code == 201)
        tb_429 = sum(1 for r in tb_resps if r.status_code == 429)
        tb_instances = sorted({r.headers.get("X-Instance-ID") for r in tb_resps if r.headers.get("X-Instance-ID")})

        # Wait 1.6s -> expect >= 2 refilled tokens
        await asyncio.sleep(1.6)
        tb_refill = await _post_tb(99)

        # 2. Sliding Window: bench-sw (window_limit=8, window_seconds=4)
        async def _post_sw(i: int):
            return await client.post(
                "/api/v1/jobs",
                headers={"X-API-Key": "bench-sw"},
                json={"task_type": "echo", "payload": {"sw": i}},
            )

        sw_resps = await asyncio.gather(*(_post_sw(i) for i in range(16)))
        sw_201 = sum(1 for r in sw_resps if r.status_code == 201)
        sw_429 = sum(1 for r in sw_resps if r.status_code == 429)
        sw_instances = sorted({r.headers.get("X-Instance-ID") for r in sw_resps if r.headers.get("X-Instance-ID")})
        sw_retry_afters = [int(r.headers["Retry-After"]) for r in sw_resps if r.status_code == 429 and "Retry-After" in r.headers]

    async with engine.begin() as conn:
        after_count = (await conn.execute(select(func.count()).select_from(Job))).scalar_one()
    await engine.dispose()

    expected_jobs_created = tb_201 + (1 if tb_refill.status_code == 201 else 0) + sw_201
    actual_jobs_created = int(after_count - before_count)

    return {
        "token_bucket": {
            "sent": 20,
            "accepted_201": tb_201,
            "rejected_429": tb_429,
            "refill_after_1_6s_status": tb_refill.status_code,
            "replicas_hit": tb_instances,
        },
        "sliding_window": {
            "sent": 16,
            "accepted_201": sw_201,
            "rejected_429": sw_429,
            "retry_after_min": min(sw_retry_afters) if sw_retry_afters else None,
            "retry_after_max": max(sw_retry_afters) if sw_retry_afters else None,
            "replicas_hit": sw_instances,
        },
        "expected_db_jobs_created": expected_jobs_created,
        "actual_db_jobs_created": actual_jobs_created,
        "zero_leaked_jobs_on_429": expected_jobs_created == actual_jobs_created,
    }


async def run_rate_limiter_benchmarks() -> dict[str, Any]:
    redis_client = Redis.from_url(BENCH_REDIS_URL, decode_responses=False)
    limiter = RateLimiter(redis_timeout_ms=1000, key_prefix=f"bench:rl:{uuid.uuid4().hex[:6]}")

    tb_high = RateLimitPolicy(algorithm="token_bucket", capacity=1000, refill_per_second=100, window_limit=1000, window_seconds=60)
    sw_high = RateLimitPolicy(algorithm="sliding_window", capacity=1000, refill_per_second=100, window_limit=1000, window_seconds=60)
    tb_sat = RateLimitPolicy(algorithm="token_bucket", capacity=50, refill_per_second=1, window_limit=50, window_seconds=60)
    sw_sat = RateLimitPolicy(algorithm="sliding_window", capacity=50, refill_per_second=1, window_limit=50, window_seconds=60)

    lua_results = []
    for conc in (10, 50):
        lua_results.append(
            await _bench_lua_scenario(
                redis_client, limiter,
                name=f"Token Bucket (accepted, c={conc})",
                policy=tb_high, total_requests=1000, concurrency=conc, unique_identities=True,
            )
        )
        lua_results.append(
            await _bench_lua_scenario(
                redis_client, limiter,
                name=f"Sliding Window (accepted, c={conc})",
                policy=sw_high, total_requests=1000, concurrency=conc, unique_identities=True,
            )
        )
    lua_results.append(
        await _bench_lua_scenario(
            redis_client, limiter,
            name="Token Bucket (saturated shared key, c=50)",
            policy=tb_sat, total_requests=1000, concurrency=50, unique_identities=False,
        )
    )
    lua_results.append(
        await _bench_lua_scenario(
            redis_client, limiter,
            name="Sliding Window (saturated shared key, c=50)",
            policy=sw_sat, total_requests=1000, concurrency=50, unique_identities=False,
        )
    )

    await redis_client.aclose()

    http_results = await run_http_distributed_enforcement()
    payload = {
        "recorded_at": datetime.now(timezone.utc).isoformat(),
        "lua_operation_benchmarks": lua_results,
        "distributed_http_enforcement": http_results,
    }
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "rate_limiter_benchmark.json").write_text(
        json.dumps(payload, indent=2), encoding="utf-8"
    )
    return payload


if __name__ == "__main__":
    out = asyncio.run(run_rate_limiter_benchmarks())
    print(json.dumps(out, indent=2))

