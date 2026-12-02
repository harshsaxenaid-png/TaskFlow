import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy import case, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.models.job import Job, JobStatus
from monitoring.telemetry import (
    API_INSTANCE_HASH_PREFIX,
    API_INSTANCES_ZSET_KEY,
    API_LATENCY_KEY,
    API_OUTCOMES_KEY,
    API_STATUS_CODES_KEY,
    LATENCY_BUCKET_FIELDS,
    RELIABILITY_METRICS_KEY,
    compute_histogram_percentiles,
    list_live_services,
)
from rate_limiter.limiter import METRICS_KEY as RATE_LIMIT_METRICS_KEY
from rate_limiter.policies import parse_api_key_policies, RateLimitPolicy

logger = logging.getLogger("taskflow.metrics_service")


def _decode_hash(raw: dict[Any, Any] | None) -> dict[str, str]:
    if not raw:
        return {}
    return {
        (k.decode() if isinstance(k, bytes) else str(k)): (
            v.decode() if isinstance(v, bytes) else str(v)
        )
        for k, v in raw.items()
    }


def _to_int(val: str | None, default: int = 0) -> int:
    if val is None:
        return default
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


def _to_float(val: str | None, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


async def _collect_db_metrics(
    db: AsyncSession,
    settings: Settings,
) -> dict[str, Any]:
    """Query PostgreSQL for authoritative job counts, capacity, retries, and throughput."""
    now_res = await db.execute(select(func.now()))
    db_now = now_res.scalar_one()
    if db_now.tzinfo is None:
        db_now = db_now.replace(tzinfo=timezone.utc)
    else:
        db_now = db_now.astimezone(timezone.utc)

    cutoff_60s = db_now - timedelta(seconds=60)
    bucket_start = db_now.replace(second=0, microsecond=0) - timedelta(minutes=14)

    agg_stmt = select(
        func.count().label("total"),
        func.coalesce(
            func.sum(case((Job.status == JobStatus.PENDING, 1), else_=0)), 0
        ).label("pending"),
        func.coalesce(
            func.sum(case((Job.status == JobStatus.RUNNING, 1), else_=0)), 0
        ).label("running"),
        func.coalesce(
            func.sum(case((Job.status == JobStatus.COMPLETED, 1), else_=0)), 0
        ).label("completed"),
        func.coalesce(
            func.sum(case((Job.status == JobStatus.FAILED, 1), else_=0)), 0
        ).label("failed"),
        func.coalesce(
            func.sum(case((Job.attempt_count > 1, 1), else_=0)), 0
        ).label("multiple_attempt_jobs"),
        func.coalesce(
            func.sum(
                case(
                    (Job.attempt_count > 1, Job.attempt_count - 1),
                    else_=0,
                )
            ),
            0,
        ).label("total_additional_attempts"),
        func.coalesce(
            func.sum(
                case(
                    (
                        (Job.status == JobStatus.PENDING)
                        & (Job.next_attempt_at.is_not(None)),
                        1,
                    ),
                    else_=0,
                )
            ),
            0,
        ).label("pending_retries"),
        func.coalesce(
            func.sum(case((Job.dead_lettered_at.is_not(None), 1), else_=0)), 0
        ).label("dlq_confirmed"),
        func.coalesce(
            func.sum(
                case(
                    (
                        (Job.status == JobStatus.COMPLETED)
                        & (Job.completed_at >= cutoff_60s),
                        1,
                    ),
                    else_=0,
                )
            ),
            0,
        ).label("completed_last_60s"),
        func.coalesce(
            func.sum(
                case(
                    (
                        (Job.status == JobStatus.FAILED)
                        & (Job.completed_at >= cutoff_60s),
                        1,
                    ),
                    else_=0,
                )
            ),
            0,
        ).label("failed_last_60s"),
    )
    row = (await db.execute(agg_stmt)).one()

    pending = int(row.pending)
    running = int(row.running)
    completed = int(row.completed)
    failed = int(row.failed)
    total = int(row.total)
    outstanding = pending + running
    max_cap = int(settings.max_outstanding_jobs)
    available_cap = max(0, max_cap - outstanding)
    utilization_pct = round((outstanding / max_cap) * 100.0, 2) if max_cap > 0 else 0.0

    completed_60s = int(row.completed_last_60s)
    failed_60s = int(row.failed_last_60s)

    # 15 one-minute buckets using DB clock
    minute_col = func.date_trunc("minute", Job.completed_at).label("bucket")
    series_stmt = (
        select(
            minute_col,
            func.coalesce(
                func.sum(case((Job.status == JobStatus.COMPLETED, 1), else_=0)), 0
            ).label("completed"),
            func.coalesce(
                func.sum(case((Job.status == JobStatus.FAILED, 1), else_=0)), 0
            ).label("failed"),
        )
        .where(
            Job.completed_at.is_not(None),
            Job.completed_at >= bucket_start,
            Job.status.in_((JobStatus.COMPLETED, JobStatus.FAILED)),
        )
        .group_by(minute_col)
        .order_by(minute_col)
    )
    series_rows = (await db.execute(series_stmt)).all()
    bucket_map: dict[datetime, tuple[int, int]] = {}
    for s_row in series_rows:
        b_dt = s_row.bucket
        if b_dt.tzinfo is None:
            b_dt = b_dt.replace(tzinfo=timezone.utc)
        else:
            b_dt = b_dt.astimezone(timezone.utc)
        bucket_map[b_dt] = (int(s_row.completed), int(s_row.failed))

    series: list[dict[str, Any]] = []
    for i in range(15):
        b_time = bucket_start + timedelta(minutes=i)
        c_val, f_val = bucket_map.get(b_time, (0, 0))
        series.append(
            {
                "bucket_start": b_time.isoformat(),
                "completed": c_val,
                "failed": f_val,
            }
        )

    return {
        "observed_at": db_now.isoformat(),
        "jobs": {
            "pending": pending,
            "running": running,
            "completed": completed,
            "failed": failed,
            "total": total,
            "multiple_attempt_jobs": int(row.multiple_attempt_jobs),
            "total_additional_attempts": int(row.total_additional_attempts),
            "pending_retries": int(row.pending_retries),
            "dlq_confirmed": int(row.dlq_confirmed),
        },
        "capacity": {
            "max_outstanding_jobs": max_cap,
            "outstanding_jobs": outstanding,
            "available_capacity": available_cap,
            "utilization_pct": utilization_pct,
        },
        "throughput": {
            "window_seconds": 60,
            "completed_last_60s": completed_60s,
            "failed_last_60s": failed_60s,
            "successful_jobs_per_sec": round(completed_60s / 60.0, 4),
            "terminal_jobs_per_sec": round((completed_60s + failed_60s) / 60.0, 4),
            "series": series,
        },
    }


async def _collect_redis_metrics(
    redis_client: Redis,
    settings: Settings,
) -> dict[str, Any]:
    """Collect Redis queue stats, service heartbeats, rate limiter, and latency metrics."""
    await redis_client.ping()

    async with redis_client.pipeline(transaction=False) as pipe:
        pipe.zcard(settings.redis_scheduler_ready_key)
        pipe.zcard(settings.redis_scheduler_delayed_key)
        pipe.hgetall(API_LATENCY_KEY)
        pipe.hgetall(API_STATUS_CODES_KEY)
        pipe.hgetall(API_OUTCOMES_KEY)
        pipe.hgetall(RATE_LIMIT_METRICS_KEY)
        pipe.hgetall(RELIABILITY_METRICS_KEY)
        pipe.zrange(API_INSTANCES_ZSET_KEY, 0, -1)
        (
            ready_size,
            delayed_size,
            raw_latency,
            raw_status_codes,
            raw_outcomes,
            raw_rl_metrics,
            raw_reliability,
            raw_api_inst_members,
        ) = await pipe.execute()

    unread_lag: int | None = None
    unacked_messages: int | None = None
    try:
        groups = await redis_client.xinfo_groups(settings.redis_stream_name)
        for group in groups:
            g_name = group.get("name")
            if isinstance(g_name, bytes):
                g_name = g_name.decode()
            if g_name == settings.redis_consumer_group:
                raw_lag = group.get("lag")
                unread_lag = int(raw_lag) if raw_lag is not None else None
                raw_pending = group.get("pending")
                unacked_messages = int(raw_pending) if raw_pending is not None else None
                break
    except ResponseError:
        unread_lag = None
        unacked_messages = None

    ttl = settings.monitoring_heartbeat_ttl_seconds
    api_live = await list_live_services(redis_client, "api", ttl)
    worker_live = await list_live_services(redis_client, "worker", ttl)
    scheduler_live = await list_live_services(redis_client, "scheduler", ttl)

    # Fetch per-instance request counts from expiring hashes
    inst_members = [
        m.decode() if isinstance(m, bytes) else str(m)
        for m in (raw_api_inst_members or [])
    ]
    per_instance_requests: dict[str, int] = {}
    if inst_members:
        async with redis_client.pipeline(transaction=False) as pipe:
            for member in inst_members:
                pipe.hget(f"{API_INSTANCE_HASH_PREFIX}:{member}", "count")
            counts = await pipe.execute()
        for member, cnt in zip(inst_members, counts):
            if cnt is not None:
                c_val = cnt.decode() if isinstance(cnt, bytes) else str(cnt)
                per_instance_requests[member] = _to_int(c_val, 0)

    api_instances = [
        {
            "instance_id": item["id"],
            "last_seen_epoch": item["last_seen_epoch"],
            "age_seconds": item["age_seconds"],
            "request_count": per_instance_requests.get(item["id"], 0),
        }
        for item in api_live
    ]
    workers = []
    for item in worker_live:
        concurrency = _to_int(item["meta"].get("concurrency"), 1)
        in_flight = _to_int(item["meta"].get("in_flight"), 0)
        workers.append(
            {
                "worker_id": item["id"],
                "concurrency": concurrency,
                "in_flight": in_flight,
                "available_slots": max(0, concurrency - in_flight),
                "last_seen_epoch": item["last_seen_epoch"],
                "age_seconds": item["age_seconds"],
            }
        )
    schedulers = [
        {
            "scheduler_id": item["id"],
            "last_seen_epoch": item["last_seen_epoch"],
            "age_seconds": item["age_seconds"],
        }
        for item in scheduler_live
    ]

    lat_map = _decode_hash(raw_latency)
    observed_requests = _to_int(lat_map.get("count"), 0)
    total_ms = _to_float(lat_map.get("total_ms"), 0.0)
    mean_latency_ms = round(total_ms / observed_requests, 2) if observed_requests > 0 else None
    histogram_buckets = {field: _to_int(lat_map.get(field), 0) for field in LATENCY_BUCKET_FIELDS}
    p50_ms, p95_ms, p50_overflow, p95_overflow = compute_histogram_percentiles(
        histogram_buckets, observed_requests
    )

    status_codes_raw = _decode_hash(raw_status_codes)
    status_codes = {k: _to_int(v, 0) for k, v in sorted(status_codes_raw.items())}
    outcomes = _decode_hash(raw_outcomes)

    rl_map = _decode_hash(raw_rl_metrics)
    rl_allowed = _to_int(rl_map.get("allowed_total"), 0)
    rl_rejected = _to_int(rl_map.get("rejected_total"), 0)
    rl_total = rl_allowed + rl_rejected
    rl_rejection_pct = round((rl_rejected / rl_total) * 100.0, 2) if rl_total > 0 else 0.0

    rel_map = _decode_hash(raw_reliability)

    return {
        "queues": {
            "ready_size": int(ready_size or 0),
            "delayed_size": int(delayed_size or 0),
            "unread_lag": unread_lag,
            "unacked_messages": unacked_messages,
        },
        "services": {
            "api_instances": api_instances,
            "workers": workers,
            "scheduler": schedulers,
            "heartbeat_ttl_seconds": ttl,
        },
        "api_traffic": {
            "observation_started_at": lat_map.get("started_at"),
            "observed_requests": observed_requests,
            "mean_latency_ms": mean_latency_ms,
            "p50_latency_ms": p50_ms,
            "p95_latency_ms": p95_ms,
            "p50_overflow": p50_overflow,
            "p95_overflow": p95_overflow,
            "histogram_buckets": histogram_buckets,
            "status_codes": status_codes,
            "rate_limiter": {
                "allowed": rl_allowed,
                "rejected": rl_rejected,
                "total": rl_total,
                "rejection_pct": rl_rejection_pct,
                "redis_errors": _to_int(rl_map.get("redis_errors"), 0),
                "token_bucket_allowed": _to_int(rl_map.get("token_bucket_allowed"), 0),
                "token_bucket_rejected": _to_int(rl_map.get("token_bucket_rejected"), 0),
                "sliding_window_allowed": _to_int(rl_map.get("sliding_window_allowed"), 0),
                "sliding_window_rejected": _to_int(rl_map.get("sliding_window_rejected"), 0),
            },
            "queue_full_rejections": _to_int(outcomes.get("queue_full_rejections"), 0),
            "admission_unavailable_responses": _to_int(
                outcomes.get("admission_unavailable_responses"), 0
            ),
            "per_instance_requests": per_instance_requests,
        },
        "reliability": {
            "observation_started_at": rel_map.get("started_at"),
            "expired_lease_recoveries": (
                _to_int(rel_map.get("expired_lease_recoveries"), 0)
                if "expired_lease_recoveries" in rel_map
                else (0 if "started_at" in rel_map else None)
            ),
            "reconciliation_repairs": (
                _to_int(rel_map.get("reconciliation_repairs"), 0)
                if "reconciliation_repairs" in rel_map
                else (0 if "started_at" in rel_map else None)
            ),
        },
    }


async def collect_system_metrics(
    db: AsyncSession,
    redis_client: Redis,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Assemble the complete /api/v1/metrics payload from PostgreSQL and Redis."""
    cfg = settings or get_settings()

    db_status = "connected"
    db_metrics: dict[str, Any] | None = None
    try:
        db_metrics = await _collect_db_metrics(db, cfg)
    except Exception:
        logger.exception("Failed collecting PostgreSQL metrics")
        db_status = "disconnected"

    redis_status = "connected"
    redis_metrics: dict[str, Any] | None = None
    try:
        redis_metrics = await _collect_redis_metrics(redis_client, cfg)
    except Exception:
        logger.exception("Failed collecting Redis metrics")
        redis_status = "disconnected"

    scheduler_status = "unavailable"
    if redis_metrics is not None and redis_metrics["services"]["scheduler"]:
        scheduler_status = "available"

    default_policy = RateLimitPolicy(
        algorithm=cfg.rate_limit_default_algorithm,
        capacity=cfg.rate_limit_bucket_capacity,
        refill_per_second=cfg.rate_limit_refill_per_second,
        window_limit=cfg.rate_limit_window_limit,
        window_seconds=cfg.rate_limit_window_seconds,
    )
    key_policies = parse_api_key_policies(cfg.rate_limit_api_keys_json, default_policy)

    return {
        "observed_at": (
            db_metrics["observed_at"]
            if db_metrics is not None
            else datetime.now(timezone.utc).isoformat()
        ),
        "availability": {
            "database": db_status,
            "redis": redis_status,
            "scheduler": scheduler_status,
        },
        "jobs": db_metrics["jobs"] if db_metrics is not None else None,
        "capacity": db_metrics["capacity"] if db_metrics is not None else None,
        "throughput": db_metrics["throughput"] if db_metrics is not None else None,
        "queues": redis_metrics["queues"] if redis_metrics is not None else None,
        "services": redis_metrics["services"] if redis_metrics is not None else None,
        "api_traffic": redis_metrics["api_traffic"] if redis_metrics is not None else None,
        "reliability": redis_metrics["reliability"] if redis_metrics is not None else None,
        "config": {
            "rate_limit_enabled": cfg.rate_limit_enabled,
            "rate_limit_default_algorithm": cfg.rate_limit_default_algorithm,
            "rate_limit_bucket_capacity": cfg.rate_limit_bucket_capacity,
            "rate_limit_refill_per_second": cfg.rate_limit_refill_per_second,
            "rate_limit_window_limit": cfg.rate_limit_window_limit,
            "rate_limit_window_seconds": cfg.rate_limit_window_seconds,
            "configured_api_key_count": len(key_policies),
            "max_outstanding_jobs": cfg.max_outstanding_jobs,
            "queue_full_retry_after_seconds": cfg.queue_full_retry_after_seconds,
            "scheduler_max_stream_backlog": cfg.scheduler_max_stream_backlog,
            "monitoring_heartbeat_interval_seconds": cfg.monitoring_heartbeat_interval_seconds,
            "monitoring_heartbeat_ttl_seconds": cfg.monitoring_heartbeat_ttl_seconds,
        },
    }


async def get_queues_preview(
    db: AsyncSession,
    redis_client: Redis,
    settings: Settings | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Return bounded previews of ready/delayed Sorted Sets and pending retry jobs."""
    cfg = settings or get_settings()
    bounded_limit = max(1, min(limit, 50))

    raw_ready = await redis_client.zrange(
        cfg.redis_scheduler_ready_key, 0, bounded_limit - 1, withscores=True
    )
    raw_delayed = await redis_client.zrange(
        cfg.redis_scheduler_delayed_key, 0, bounded_limit - 1, withscores=True
    )

    ready_items = [
        {
            "job_id": m.decode() if isinstance(m, bytes) else str(m),
            "score": float(s),
        }
        for m, s in raw_ready
    ]
    delayed_items = [
        {
            "job_id": m.decode() if isinstance(m, bytes) else str(m),
            "scheduled_epoch": float(s),
            "scheduled_at": datetime.fromtimestamp(float(s), tz=timezone.utc).isoformat(),
        }
        for m, s in raw_delayed
    ]

    retry_stmt = (
        select(Job)
        .where(Job.status == JobStatus.PENDING, Job.next_attempt_at.is_not(None))
        .order_by(Job.next_attempt_at.asc())
        .limit(bounded_limit)
    )
    retry_jobs = (await db.execute(retry_stmt)).scalars().all()
    pending_retries = [
        {
            "id": str(job.id),
            "task_type": job.task_type,
            "priority": job.priority,
            "attempt_count": job.attempt_count,
            "max_attempts": job.max_attempts,
            "next_attempt_at": job.next_attempt_at.isoformat() if job.next_attempt_at else None,
            "last_error": job.last_error,
        }
        for job in retry_jobs
    ]

    return {
        "limit": bounded_limit,
        "ready_items": ready_items,
        "delayed_items": delayed_items,
        "pending_retries": pending_retries,
    }


async def get_job_diagnostics(
    db: AsyncSession,
    job_id: uuid.UUID,
) -> dict[str, Any] | None:
    """Return read-only execution diagnostics for a single job without sensitive fields."""
    job = await db.get(Job, job_id)
    if job is None:
        return None

    if job.dead_lettered_at is not None:
        dlq_status = "published"
    elif job.status == JobStatus.FAILED:
        dlq_status = "pending_publication"
    else:
        dlq_status = "not_applicable"

    return {
        "id": str(job.id),
        "lease_owner": job.lease_owner,
        "lease_expires_at": job.lease_expires_at.isoformat() if job.lease_expires_at else None,
        "fencing_token": job.fencing_token,
        "delivery_generation": job.delivery_generation,
        "dead_lettered_at": job.dead_lettered_at.isoformat() if job.dead_lettered_at else None,
        "dlq_status": dlq_status,
    }

