import logging
import random
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

from redis.asyncio import Redis
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.job import Job, JobStatus
from scheduler.scheduling_queue import SchedulingQueue, make_delivery_key
from task_queue.dead_letter import DeadLetterQueue, DlqPublishError
from workers.retry_policy import calculate_backoff_delay

logger = logging.getLogger("taskflow.recovery")

ACK_AND_CLEANUP_LUA = """
local stream_key = KEYS[1]
local dispatched_key = KEYS[2]
local group_name = ARGV[1]
local message_id = ARGV[2]
local delivery_key = ARGV[3]

redis.call("XACK", stream_key, group_name, message_id)
local marker_raw = redis.call("HGET", dispatched_key, delivery_key)
if marker_raw then
    local ok, decoded = pcall(cjson.decode, marker_raw)
    if ok and decoded and decoded.stream_id == message_id then
        redis.call("HDEL", dispatched_key, delivery_key)
    end
end
return 1
"""


async def ack_and_cleanup_marker(
    redis_client: Redis,
    stream_name: str,
    group_name: str,
    dispatched_key: str,
    message_id: str,
    job_id: uuid.UUID,
    delivery_generation: int,
) -> None:
    """Atomically acknowledge a stream entry and remove matching dispatch marker."""
    script = redis_client.register_script(ACK_AND_CLEANUP_LUA)
    await script(
        keys=[stream_name, dispatched_key],
        args=[group_name, message_id, make_delivery_key(job_id, delivery_generation)],
    )


async def publish_dlq_and_mark(
    session_factory: async_sessionmaker[AsyncSession],
    dlq: DeadLetterQueue,
    job_id: uuid.UUID,
    delivery_generation: int,
    task_type: str,
    final_error: str,
    attempt_count: int,
    failed_at: datetime,
    failure_category: str,
) -> bool:
    """Publish terminal failure to DLQ idempotently and set dead_lettered_at."""
    try:
        await dlq.publish(
            job_id=job_id,
            delivery_generation=delivery_generation,
            task_type=task_type,
            final_error=final_error,
            attempt_count=attempt_count,
            failed_at=failed_at.isoformat(),
            failure_category=failure_category,
        )
    except DlqPublishError:
        return False

    try:
        async with session_factory() as session:
            db_now = func.clock_timestamp()
            stmt = (
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status == JobStatus.FAILED,
                    Job.dead_lettered_at.is_(None),
                )
                .values(dead_lettered_at=db_now, updated_at=db_now)
            )
            await session.execute(stmt)
            await session.commit()
    except Exception:
        logger.exception(
            "job_id=%s failed to record dead_lettered_at after DLQ publish",
            job_id,
        )
        return False
    return True


async def recover_expired_lease(
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    scheduling_queue: SchedulingQueue,
    dlq: DeadLetterQueue,
    job_id: uuid.UUID,
    observed_generation: int,
    observed_lease_owner: str | None,
    observed_fencing_token: int,
    retry_base_delay: float,
    retry_max_delay: float,
    rng: Callable[[float, float], float] = random.uniform,
    reason: str = "Execution lease expired (worker lost)",
    allow_legacy_leaseless: bool = False,
) -> str:
    """Shared atomic transition for an expired-lease running job.

    Returns one of:
    - "recovered_to_retry"
    - "retry_committed_enqueue_failed"
    - "recovered_to_dlq"
    - "failed_dlq_pending"
    - "not_expired_or_raced"
    """
    async with session_factory() as session:
        db_now_row = (
            await session.execute(
                select(
                    Job.status,
                    Job.delivery_generation,
                    Job.attempt_count,
                    Job.max_attempts,
                    Job.lease_owner,
                    Job.lease_expires_at,
                    Job.fencing_token,
                    Job.task_type,
                    Job.priority,
                    Job.scheduled_at,
                    func.clock_timestamp().label("db_now"),
                ).where(Job.id == job_id)
            )
        ).first()

        if db_now_row is None or db_now_row.status != JobStatus.RUNNING:
            return "not_expired_or_raced"

        if (
            db_now_row.delivery_generation != observed_generation
            or db_now_row.lease_owner != observed_lease_owner
            or db_now_row.fencing_token != observed_fencing_token
        ):
            return "not_expired_or_raced"

        is_legacy_leaseless = (
            db_now_row.lease_owner is None and db_now_row.lease_expires_at is None
        )
        if is_legacy_leaseless and not allow_legacy_leaseless:
            return "not_expired_or_raced"

        if (
            db_now_row.lease_expires_at is not None
            and db_now_row.lease_expires_at > db_now_row.db_now
        ):
            return "not_expired_or_raced"

        attempt_count = db_now_row.attempt_count
        max_attempts = db_now_row.max_attempts
        task_type = db_now_row.task_type
        priority = db_now_row.priority
        scheduled_at = db_now_row.scheduled_at

    # Build conditional ownership + expiry predicate
    def _lease_match_cond(db_now):
        owner_cond = (
            Job.lease_owner.is_(None)
            if observed_lease_owner is None
            else Job.lease_owner == observed_lease_owner
        )
        expiry_cond = (
            or_(Job.lease_expires_at.is_(None), Job.lease_expires_at <= db_now)
            if allow_legacy_leaseless and observed_lease_owner is None
            else and_(Job.lease_expires_at.is_not(None), Job.lease_expires_at <= db_now)
        )
        return (
            Job.id == job_id,
            Job.status == JobStatus.RUNNING,
            Job.delivery_generation == observed_generation,
            Job.fencing_token == observed_fencing_token,
            owner_cond,
            expiry_cond,
        )

    recovery_error = f"LeaseExpiredError: {reason}"

    if attempt_count < max_attempts:
        delay_seconds = calculate_backoff_delay(
            attempt_number=max(1, attempt_count),
            base_delay=retry_base_delay,
            max_delay=retry_max_delay,
            rng=rng,
        )
        r_sec, r_usec = await redis_client.time()
        redis_now = datetime.fromtimestamp(r_sec + r_usec / 1_000_000, tz=timezone.utc)
        next_attempt_at = redis_now + timedelta(seconds=delay_seconds)
        new_generation = observed_generation + 1

        async with session_factory() as session:
            db_now = func.clock_timestamp()
            stmt = (
                update(Job)
                .where(*_lease_match_cond(db_now))
                .values(
                    status=JobStatus.PENDING,
                    last_error=recovery_error,
                    next_attempt_at=next_attempt_at,
                    delivery_generation=new_generation,
                    lease_owner=None,
                    lease_expires_at=None,
                    updated_at=db_now,
                )
                .returning(Job.id)
            )
            updated = (await session.execute(stmt)).first()
            await session.commit()
            if updated is None:
                return "not_expired_or_raced"

        effective_sched = next_attempt_at
        if scheduled_at is not None and scheduled_at > effective_sched:
            effective_sched = scheduled_at

        try:
            await scheduling_queue.enqueue(
                job_id=job_id,
                priority=priority,
                scheduled_at=effective_sched,
                delivery_generation=new_generation,
            )
        except Exception:
            logger.exception(
                "job_id=%s recovered to retry gen=%d in DB, but Redis enqueue failed",
                job_id,
                new_generation,
            )
            return "retry_committed_enqueue_failed"

        logger.warning(
            "job_id=%s recovered expired lease -> retry gen=%d attempt=%d/%d delay_s=%.2f",
            job_id,
            new_generation,
            attempt_count,
            max_attempts,
            delay_seconds,
        )
        return "recovered_to_retry"

    # Attempts exhausted -> terminal FAILED + DLQ
    failed_at_dt: datetime | None = None
    async with session_factory() as session:
        db_now = func.clock_timestamp()
        stmt = (
            update(Job)
            .where(*_lease_match_cond(db_now))
            .values(
                status=JobStatus.FAILED,
                result=None,
                error=recovery_error,
                last_error=recovery_error,
                completed_at=db_now,
                updated_at=db_now,
                lease_owner=None,
                lease_expires_at=None,
            )
            .returning(Job.completed_at)
        )
        row = (await session.execute(stmt)).first()
        await session.commit()
        if row is None:
            return "not_expired_or_raced"
        failed_at_dt = row.completed_at

    dlq_ok = await publish_dlq_and_mark(
        session_factory=session_factory,
        dlq=dlq,
        job_id=job_id,
        delivery_generation=observed_generation,
        task_type=task_type,
        final_error=recovery_error,
        attempt_count=attempt_count,
        failed_at=failed_at_dt or datetime.now(timezone.utc),
        failure_category="lease_expired",
    )
    if not dlq_ok:
        return "failed_dlq_pending"

    logger.warning(
        "job_id=%s recovered expired lease -> terminal failed + DLQ (attempts=%d/%d)",
        job_id,
        attempt_count,
        max_attempts,
    )
    return "recovered_to_dlq"

