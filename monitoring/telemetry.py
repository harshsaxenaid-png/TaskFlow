import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any

from redis.asyncio import Redis
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from task_queue.redis_client import get_redis_client

logger = logging.getLogger("taskflow.monitoring.telemetry")

TELEMETRY_TIMEOUT_SECONDS = 0.25
HEARTBEAT_KEY_PREFIX = "taskflow:monitoring:heartbeats"
HEARTBEAT_META_PREFIX = "taskflow:monitoring:heartbeat_meta"
API_LATENCY_KEY = "taskflow:monitoring:api:latency"
API_STATUS_CODES_KEY = "taskflow:monitoring:api:status_codes"
API_OUTCOMES_KEY = "taskflow:monitoring:api:outcomes"
API_INSTANCES_ZSET_KEY = "taskflow:monitoring:api:instances"
API_INSTANCE_HASH_PREFIX = "taskflow:monitoring:api:instance"
API_INSTANCE_TTL_SECONDS = 3600
RELIABILITY_METRICS_KEY = "taskflow:monitoring:reliability"

LATENCY_BUCKET_BOUNDS_MS: tuple[int, ...] = (
    5,
    10,
    25,
    50,
    100,
    250,
    500,
    1000,
    2500,
    5000,
)
LATENCY_BUCKET_FIELDS: tuple[str, ...] = tuple(f"b_{b}" for b in LATENCY_BUCKET_BOUNDS_MS) + (
    "b_inf",
)

LATENCY_EXCLUDED_EXACT_PATHS = frozenset(
    {
        "/health",
        "/docs",
        "/docs/oauth2-redirect",
        "/redoc",
        "/openapi.json",
        "/api/v1/metrics",
    }
)
LATENCY_EXCLUDED_PREFIXES = ("/api/v1/metrics/",)


def is_latency_tracked_path(path: str) -> bool:
    """Return True if an HTTP path should be included in job API latency statistics."""
    if path in LATENCY_EXCLUDED_EXACT_PATHS:
        return False
    if any(path.startswith(prefix) for prefix in LATENCY_EXCLUDED_PREFIXES):
        return False
    return path.startswith("/api/v1/")


def bucket_field_for_duration_ms(duration_ms: float) -> str:
    """Map a request duration in milliseconds to its fixed histogram bucket field."""
    for bound in LATENCY_BUCKET_BOUNDS_MS:
        if duration_ms <= bound:
            return f"b_{bound}"
    return "b_inf"


def compute_histogram_percentiles(
    buckets: dict[str, int],
    total_count: int,
) -> tuple[float | None, float | None, bool, bool]:
    """Approximate p50 and p95 latencies (ms) from combined histogram bucket counts.

    Returns (p50_ms, p95_ms, p50_overflow, p95_overflow).
    If a quantile lands in the >5000ms overflow bucket, its value is None and overflow=True.
    """
    if total_count <= 0:
        return None, None, False, False

    def _quantile(q: float) -> tuple[float | None, bool]:
        target = q * total_count
        cumulative = 0
        prev_bound = 0.0
        for bound in LATENCY_BUCKET_BOUNDS_MS:
            field = f"b_{bound}"
            count = max(0, int(buckets.get(field, 0)))
            if cumulative + count >= target:
                if count <= 0:
                    return float(bound), False
                fraction = (target - cumulative) / count
                fraction = max(0.0, min(1.0, fraction))
                return round(prev_bound + fraction * (bound - prev_bound), 2), False
            cumulative += count
            prev_bound = float(bound)
        return None, True

    p50_ms, p50_overflow = _quantile(0.50)
    p95_ms, p95_overflow = _quantile(0.95)
    return p50_ms, p95_ms, p50_overflow, p95_overflow


async def _redis_server_epoch(redis_client: Redis) -> float:
    sec, usec = await redis_client.time()
    return float(sec) + float(usec) / 1_000_000.0


async def record_service_heartbeat(
    redis_client: Redis,
    service_type: str,
    instance_id: str,
    ttl_seconds: int,
    metadata: dict[str, Any] | None = None,
) -> None:
    """Best-effort registration/renewal of a service liveness heartbeat in Redis."""
    try:
        async def _op() -> None:
            now_ts = await _redis_server_epoch(redis_client)
            cutoff = now_ts - float(ttl_seconds)
            zset_key = f"{HEARTBEAT_KEY_PREFIX}:{service_type}"
            meta_key = f"{HEARTBEAT_META_PREFIX}:{service_type}:{instance_id}"

            mapping: dict[str, str] = {"last_seen_epoch": f"{now_ts:.3f}"}
            if metadata:
                for key, value in metadata.items():
                    mapping[str(key)] = str(value)

            async with redis_client.pipeline(transaction=False) as pipe:
                pipe.zremrangebyscore(zset_key, "-inf", cutoff)
                pipe.zadd(zset_key, {instance_id: now_ts})
                pipe.hset(meta_key, mapping=mapping)
                pipe.expire(meta_key, max(2, int(ttl_seconds) * 2))
                await pipe.execute()

        await asyncio.wait_for(_op(), timeout=TELEMETRY_TIMEOUT_SECONDS)
    except Exception:
        logger.debug(
            "Best-effort heartbeat failed for service=%s id=%s",
            service_type,
            instance_id,
            exc_info=True,
        )


async def remove_service_heartbeat(
    redis_client: Redis,
    service_type: str,
    instance_id: str,
) -> None:
    """Best-effort removal of a service heartbeat during graceful shutdown."""
    try:
        async def _op() -> None:
            zset_key = f"{HEARTBEAT_KEY_PREFIX}:{service_type}"
            meta_key = f"{HEARTBEAT_META_PREFIX}:{service_type}:{instance_id}"
            async with redis_client.pipeline(transaction=False) as pipe:
                pipe.zrem(zset_key, instance_id)
                pipe.delete(meta_key)
                await pipe.execute()

        await asyncio.wait_for(_op(), timeout=TELEMETRY_TIMEOUT_SECONDS)
    except Exception:
        logger.debug(
            "Best-effort heartbeat removal failed for service=%s id=%s",
            service_type,
            instance_id,
            exc_info=True,
        )


async def list_live_services(
    redis_client: Redis,
    service_type: str,
    ttl_seconds: int,
) -> list[dict[str, Any]]:
    """Return live service instances whose heartbeat is within ttl_seconds."""
    now_ts = await _redis_server_epoch(redis_client)
    cutoff = now_ts - float(ttl_seconds)
    zset_key = f"{HEARTBEAT_KEY_PREFIX}:{service_type}"

    async with redis_client.pipeline(transaction=False) as pipe:
        pipe.zremrangebyscore(zset_key, "-inf", cutoff)
        pipe.zrangebyscore(zset_key, cutoff, "+inf", withscores=True)
        _, raw_entries = await pipe.execute()

    if not raw_entries:
        return []

    entries: list[tuple[str, float]] = []
    async with redis_client.pipeline(transaction=False) as pipe:
        for member, score in raw_entries:
            member_str = member.decode() if isinstance(member, bytes) else str(member)
            entries.append((member_str, float(score)))
            pipe.hgetall(f"{HEARTBEAT_META_PREFIX}:{service_type}:{member_str}")
        meta_results = await pipe.execute()

    services: list[dict[str, Any]] = []
    for (member_str, score), raw_meta in zip(entries, meta_results):
        meta = {
            (k.decode() if isinstance(k, bytes) else str(k)): (
                v.decode() if isinstance(v, bytes) else str(v)
            )
            for k, v in (raw_meta or {}).items()
        }
        services.append(
            {
                "id": member_str,
                "last_seen_epoch": round(score, 3),
                "age_seconds": round(max(0.0, now_ts - score), 2),
                "meta": meta,
            }
        )
    services.sort(key=lambda item: item["id"])
    return services


async def record_api_observation(
    redis_client: Redis,
    instance_id: str,
    status_code: int,
    duration_ms: float,
) -> None:
    """Best-effort recording of API request latency, status code, and instance count."""
    try:
        async def _op() -> None:
            now_ts = await _redis_server_epoch(redis_client)
            now_iso = datetime.now(timezone.utc).isoformat()
            bucket_field = bucket_field_for_duration_ms(duration_ms)
            inst_hash_key = f"{API_INSTANCE_HASH_PREFIX}:{instance_id}"

            async with redis_client.pipeline(transaction=False) as pipe:
                pipe.hsetnx(API_LATENCY_KEY, "started_at", now_iso)
                pipe.hincrby(API_LATENCY_KEY, "count", 1)
                pipe.hincrbyfloat(API_LATENCY_KEY, "total_ms", round(duration_ms, 4))
                pipe.hincrby(API_LATENCY_KEY, bucket_field, 1)
                pipe.hincrby(API_STATUS_CODES_KEY, str(status_code), 1)
                pipe.zremrangebyscore(
                    API_INSTANCES_ZSET_KEY, "-inf", now_ts - API_INSTANCE_TTL_SECONDS
                )
                pipe.zadd(API_INSTANCES_ZSET_KEY, {instance_id: now_ts})
                pipe.hincrby(inst_hash_key, "count", 1)
                pipe.expire(inst_hash_key, API_INSTANCE_TTL_SECONDS)
                await pipe.execute()

        await asyncio.wait_for(_op(), timeout=TELEMETRY_TIMEOUT_SECONDS)
    except Exception:
        logger.debug("Best-effort API latency recording failed", exc_info=True)


async def increment_reliability_counter(
    redis_client: Redis,
    field: str,
    amount: int = 1,
) -> None:
    """Best-effort increment of a confirmed reliability recovery/repair counter."""
    if amount <= 0:
        return
    try:
        async def _op() -> None:
            now_iso = datetime.now(timezone.utc).isoformat()
            async with redis_client.pipeline(transaction=False) as pipe:
                pipe.hsetnx(RELIABILITY_METRICS_KEY, "started_at", now_iso)
                pipe.hincrby(RELIABILITY_METRICS_KEY, field, amount)
                await pipe.execute()

        await asyncio.wait_for(_op(), timeout=TELEMETRY_TIMEOUT_SECONDS)
    except Exception:
        logger.debug("Best-effort reliability counter increment failed", exc_info=True)


async def increment_api_outcome(
    redis_client: Redis,
    field: str,
    amount: int = 1,
) -> None:
    """Best-effort increment of an API outcome counter (e.g., queue_full_rejections)."""
    if amount <= 0:
        return
    try:
        await asyncio.wait_for(
            redis_client.hincrby(API_OUTCOMES_KEY, field, amount),
            timeout=TELEMETRY_TIMEOUT_SECONDS,
        )
    except Exception:
        logger.debug("Best-effort API outcome counter increment failed", exc_info=True)


class ApiLatencyMiddleware:
    """Lightweight ASGI middleware recording shared API latency and status codes in Redis."""

    def __init__(self, app: ASGIApp, instance_id: str) -> None:
        self.app = app
        self.instance_id = instance_id

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        method = scope.get("method", "GET").upper()
        path: str = scope.get("path", "")
        if method == "OPTIONS" or not is_latency_tracked_path(path):
            await self.app(scope, receive, send)
            return

        start_perf = time.perf_counter()
        status_code = 500

        async def send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message.get("status", 500))
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            duration_ms = (time.perf_counter() - start_perf) * 1000.0
            try:
                fastapi_app: Any = scope.get("app")
                redis_resolver = get_redis_client
                if fastapi_app is not None and hasattr(fastapi_app, "dependency_overrides"):
                    redis_resolver = fastapi_app.dependency_overrides.get(
                        get_redis_client, get_redis_client
                    )
                redis_client = await redis_resolver()
                await record_api_observation(
                    redis_client=redis_client,
                    instance_id=self.instance_id,
                    status_code=status_code,
                    duration_ms=duration_ms,
                )
            except Exception:
                logger.debug("Failed to record API latency observation", exc_info=True)

