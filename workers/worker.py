import asyncio
import logging
import os
import random
import signal
import socket
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.session import AsyncSessionLocal, engine
from app.models.job import Job, JobStatus
from monitoring.telemetry import (
    increment_reliability_counter,
    record_service_heartbeat,
    remove_service_heartbeat,
)
from scheduler.scheduling_queue import SchedulingQueue, make_delivery_key
from task_queue.dead_letter import DeadLetterQueue
from task_queue.redis_client import create_redis_client, ensure_consumer_group
from workers.recovery import (
    ack_and_cleanup_marker,
    publish_dlq_and_mark,
    recover_expired_lease,
)
from workers.retry_policy import (
    ExecutionTimeoutError,
    calculate_backoff_delay,
    classify_error,
)
from workers.tasks import UnsupportedTaskError, execute_task

settings = get_settings()

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("taskflow.worker")


def default_consumer_name() -> str:
    """Return configured consumer name or a unique host/pid/uuid-based name."""
    if settings.redis_consumer_name:
        return settings.redis_consumer_name
    return f"worker-{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


class Worker:
    """Concurrent asynchronous Redis Streams worker with crash recovery, leases, retries, timeouts, and DLQ."""

    def __init__(
        self,
        redis_client: Redis,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        stream_name: str | None = None,
        group_name: str | None = None,
        consumer_name: str | None = None,
        block_ms: int | None = None,
        concurrency: int | None = None,
        shutdown_grace_seconds: float | None = None,
        dispatched_key: str | None = None,
        lease_seconds: float | None = None,
        heartbeat_seconds: float | None = None,
        retry_base_delay: float | None = None,
        retry_max_delay: float | None = None,
        recovery_interval_seconds: float | None = None,
        recovery_min_idle_ms: int | None = None,
        recovery_batch_size: int | None = None,
        rng: Callable[[float, float], float] = random.uniform,
        scheduling_queue: SchedulingQueue | None = None,
        dlq: DeadLetterQueue | None = None,
    ) -> None:
        self.redis = redis_client
        self.session_factory = session_factory
        self.stream_name = stream_name or settings.redis_stream_name
        self.group_name = group_name or settings.redis_consumer_group
        self.consumer_name = consumer_name or default_consumer_name()
        self.block_ms = block_ms if block_ms is not None else settings.worker_block_ms
        self.concurrency = concurrency if concurrency is not None else settings.worker_concurrency
        if self.concurrency < 1:
            raise ValueError("Worker concurrency must be >= 1")
        self.shutdown_grace_seconds = (
            shutdown_grace_seconds
            if shutdown_grace_seconds is not None
            else settings.worker_shutdown_grace_seconds
        )
        self.dispatched_key = dispatched_key or settings.redis_scheduler_dispatched_key
        self.lease_seconds = (
            lease_seconds if lease_seconds is not None else settings.worker_lease_seconds
        )
        self.heartbeat_seconds = (
            heartbeat_seconds
            if heartbeat_seconds is not None
            else settings.worker_heartbeat_seconds
        )
        if self.lease_seconds <= 0 or self.heartbeat_seconds <= 0:
            raise ValueError("Lease and heartbeat intervals must be positive")
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("heartbeat_seconds must be shorter than lease_seconds")

        self.retry_base_delay = (
            retry_base_delay
            if retry_base_delay is not None
            else settings.retry_base_delay_seconds
        )
        self.retry_max_delay = (
            retry_max_delay
            if retry_max_delay is not None
            else settings.retry_max_delay_seconds
        )
        self.recovery_interval_seconds = (
            recovery_interval_seconds
            if recovery_interval_seconds is not None
            else settings.worker_recovery_interval_seconds
        )
        self.recovery_min_idle_ms = (
            recovery_min_idle_ms
            if recovery_min_idle_ms is not None
            else settings.worker_recovery_min_idle_ms
        )
        self.recovery_batch_size = (
            recovery_batch_size
            if recovery_batch_size is not None
            else settings.worker_recovery_batch_size
        )

        self._rng = rng
        self.scheduling_queue = scheduling_queue or SchedulingQueue(
            redis_client=self.redis,
            stream_name=self.stream_name,
            group_name=self.group_name,
            dispatched_key=self.dispatched_key,
        )
        self.dlq = dlq or DeadLetterQueue(redis_client=self.redis)

        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._recovery_cursor: str = "0-0"
        self._last_recovery_at: float = 0.0

    async def _ack(self, message_id: str) -> None:
        await self.redis.xack(self.stream_name, self.group_name, message_id)

    async def _ack_and_cleanup(
        self,
        message_id: str,
        job_id: uuid.UUID,
        generation: int,
    ) -> None:
        await ack_and_cleanup_marker(
            redis_client=self.redis,
            stream_name=self.stream_name,
            group_name=self.group_name,
            dispatched_key=self.dispatched_key,
            message_id=message_id,
            job_id=job_id,
            delivery_generation=generation,
        )

    async def _is_generation_tracked(self, job_id: uuid.UUID, generation: int) -> bool:
        key = make_delivery_key(job_id, generation)
        if await self.redis.hexists(self.scheduling_queue.membership_key, key):
            return True
        if await self.redis.hexists(self.dispatched_key, key):
            return True
        return False

    async def _run_message_with_semaphore(self, message_id: str, fields: dict[str, Any]) -> None:
        async with self._semaphore:
            await self.process_message(message_id, fields)

    def _reap_completed_tasks(self) -> None:
        done_tasks = {task for task in self._active_tasks if task.done()}
        for task in done_tasks:
            self._active_tasks.discard(task)
            if task.cancelled():
                continue
            exc = task.exception()
            if exc is not None:
                logger.error(
                    "consumer=%s background task raised unhandled exception: %s",
                    self.consumer_name,
                    exc,
                    exc_info=exc,
                )

    async def renew_lease(
        self,
        job_id: uuid.UUID,
        delivery_generation: int,
        fencing_token: int,
    ) -> bool:
        """Atomically renew an active unexpired lease using PostgreSQL server time."""
        db_now = func.clock_timestamp()
        new_expiry = db_now + func.make_interval(0, 0, 0, 0, 0, 0, float(self.lease_seconds))
        async with self.session_factory() as session:
            stmt = (
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status == JobStatus.RUNNING,
                    Job.delivery_generation == delivery_generation,
                    Job.lease_owner == self.consumer_name,
                    Job.fencing_token == fencing_token,
                    Job.lease_expires_at.is_not(None),
                    Job.lease_expires_at > db_now,
                )
                .values(lease_expires_at=new_expiry, updated_at=db_now)
                .returning(Job.id)
            )
            row = (await session.execute(stmt)).first()
            await session.commit()
            return row is not None

    async def _heartbeat_loop(
        self,
        job_id: uuid.UUID,
        delivery_generation: int,
        fencing_token: int,
        exec_task: asyncio.Task[dict[str, Any]],
        ownership_lost: asyncio.Event,
    ) -> None:
        """Periodically renew the job's lease while execution is in progress."""
        while not exec_task.done():
            await asyncio.sleep(self.heartbeat_seconds)
            if exec_task.done():
                break
            try:
                renewed = await self.renew_lease(job_id, delivery_generation, fencing_token)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "consumer=%s job_id=%s fencing_token=%d heartbeat renewal failed",
                    self.consumer_name,
                    job_id,
                    fencing_token,
                )
                ownership_lost.set()
                exec_task.cancel()
                return

            if not renewed:
                logger.warning(
                    "consumer=%s job_id=%s fencing_token=%d lost lease ownership; cancelling execution",
                    self.consumer_name,
                    job_id,
                    fencing_token,
                )
                ownership_lost.set()
                exec_task.cancel()
                return

    async def _publish_dlq_and_mark(
        self,
        job_id: uuid.UUID,
        delivery_generation: int,
        task_type: str,
        final_error: str,
        attempt_count: int,
        failed_at: datetime,
        failure_category: str,
    ) -> bool:
        return await publish_dlq_and_mark(
            session_factory=self.session_factory,
            dlq=self.dlq,
            job_id=job_id,
            delivery_generation=delivery_generation,
            task_type=task_type,
            final_error=final_error,
            attempt_count=attempt_count,
            failed_at=failed_at,
            failure_category=failure_category,
        )

    async def _execute_with_timeout(
        self,
        task_type: str,
        payload: dict[str, Any],
        attempt_count: int,
        timeout_seconds: float,
    ) -> dict[str, Any]:
        try:
            async with asyncio.timeout(timeout_seconds):
                return await execute_task(task_type, payload, attempt_count=attempt_count)
        except TimeoutError as exc:
            raise ExecutionTimeoutError(
                f"Task exceeded execution timeout of {timeout_seconds}s"
            ) from exc

    async def process_message(self, message_id: str, fields: dict[str, Any]) -> None:
        """Process a single Redis Stream message with leases, retries, timeouts, DLQ, and recovery."""
        raw_job_id = fields.get("job_id")
        if not raw_job_id:
            logger.warning(
                "consumer=%s malformed message=%s missing 'job_id'; acknowledging",
                self.consumer_name,
                message_id,
            )
            await self._ack(message_id)
            return

        try:
            job_id = uuid.UUID(str(raw_job_id))
        except ValueError:
            logger.warning(
                "consumer=%s malformed message=%s invalid UUID '%s'; acknowledging",
                self.consumer_name,
                message_id,
                raw_job_id,
            )
            await self._ack(message_id)
            return

        raw_gen = fields.get("delivery_generation", "0")
        try:
            message_gen = int(raw_gen)
            if message_gen < 0:
                raise ValueError("negative generation")
        except (TypeError, ValueError):
            logger.warning(
                "consumer=%s malformed message=%s invalid delivery_generation='%s'; acknowledging",
                self.consumer_name,
                message_id,
                raw_gen,
            )
            await self._ack(message_id)
            return

        # Short-lived session 1: atomically acquire pending job -> running with lease.
        sec, usec = await self.redis.time()
        redis_now = datetime.fromtimestamp(sec + usec / 1_000_000, tz=timezone.utc)
        async with self.session_factory() as session:
            db_now = func.clock_timestamp()
            lease_expiry = db_now + func.make_interval(
                0, 0, 0, 0, 0, 0, float(self.lease_seconds)
            )
            acquire_stmt = (
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status == JobStatus.PENDING,
                    Job.delivery_generation == message_gen,
                    Job.attempt_count < Job.max_attempts,
                    or_(Job.scheduled_at.is_(None), Job.scheduled_at <= redis_now),
                    or_(Job.next_attempt_at.is_(None), Job.next_attempt_at <= redis_now),
                )
                .values(
                    status=JobStatus.RUNNING,
                    attempt_count=Job.attempt_count + 1,
                    fencing_token=Job.fencing_token + 1,
                    lease_owner=self.consumer_name,
                    lease_expires_at=lease_expiry,
                    started_at=db_now,
                    updated_at=db_now,
                )
                .returning(
                    Job.task_type,
                    Job.payload,
                    Job.fencing_token,
                    Job.delivery_generation,
                    Job.attempt_count,
                    Job.max_attempts,
                    Job.execution_timeout_seconds,
                    Job.priority,
                    Job.scheduled_at,
                )
            )
            row = (await session.execute(acquire_stmt)).first()
            await session.commit()

            if row is None:
                existing = (
                    await session.execute(
                        select(
                            Job.status,
                            Job.delivery_generation,
                            Job.task_type,
                            Job.priority,
                            Job.error,
                            Job.last_error,
                            Job.completed_at,
                            Job.dead_lettered_at,
                            Job.scheduled_at,
                            Job.next_attempt_at,
                            Job.attempt_count,
                            Job.max_attempts,
                            Job.lease_owner,
                            Job.lease_expires_at,
                            Job.fencing_token,
                            func.clock_timestamp().label("db_now"),
                        ).where(Job.id == job_id)
                    )
                ).first()

                if existing is None:
                    logger.warning(
                        "consumer=%s job_id=%s not found in database; acknowledging message=%s",
                        self.consumer_name,
                        job_id,
                        message_id,
                    )
                    await self._ack_and_cleanup(message_id, job_id, message_gen)
                    return

                if existing.status == JobStatus.COMPLETED:
                    logger.info(
                        "consumer=%s job_id=%s already completed; acknowledging message=%s",
                        self.consumer_name,
                        job_id,
                        message_id,
                    )
                    await self._ack_and_cleanup(message_id, job_id, message_gen)
                    return

                if existing.status == JobStatus.FAILED:
                    if existing.dead_lettered_at is not None:
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                        return

                    if existing.attempt_count == 0 and existing.last_error is None:
                        logger.info(
                            "consumer=%s job_id=%s historical failed job without DLQ; acknowledging message=%s",
                            self.consumer_name,
                            job_id,
                            message_id,
                        )
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                        return

                    dlq_ok = await self._publish_dlq_and_mark(
                        job_id=job_id,
                        delivery_generation=existing.delivery_generation,
                        task_type=existing.task_type,
                        final_error=existing.error or existing.last_error or "Unknown failure",
                        attempt_count=existing.attempt_count,
                        failed_at=existing.completed_at or existing.db_now,
                        failure_category="terminal",
                    )
                    if dlq_ok:
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                    return

                if message_gen < existing.delivery_generation:
                    if existing.status == JobStatus.RUNNING or await self._is_generation_tracked(
                        job_id, existing.delivery_generation
                    ):
                        logger.info(
                            "consumer=%s job_id=%s obsolete generation=%d (current=%d); acknowledging message=%s",
                            self.consumer_name,
                            job_id,
                            message_gen,
                            existing.delivery_generation,
                            message_id,
                        )
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                        return

                    # Repair incomplete retry handoff before acknowledging old message
                    effective_sched = existing.next_attempt_at
                    if existing.scheduled_at is not None and (
                        effective_sched is None or existing.scheduled_at > effective_sched
                    ):
                        effective_sched = existing.scheduled_at
                    try:
                        await self.scheduling_queue.enqueue(
                            job_id=job_id,
                            priority=existing.priority,
                            scheduled_at=effective_sched,
                            delivery_generation=existing.delivery_generation,
                        )
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                    except Exception:
                        logger.warning(
                            "consumer=%s job_id=%s failed to repair untracked gen=%d; "
                            "leaving message=%s unacknowledged",
                            self.consumer_name,
                            job_id,
                            existing.delivery_generation,
                            message_id,
                        )
                    return

                if message_gen > existing.delivery_generation:
                    logger.warning(
                        "consumer=%s job_id=%s inconsistent future generation=%d (current=%d); "
                        "leaving message=%s unacknowledged",
                        self.consumer_name,
                        job_id,
                        message_gen,
                        existing.delivery_generation,
                        message_id,
                    )
                    return

                if existing.status == JobStatus.RUNNING:
                    lease_valid = (
                        existing.lease_expires_at is not None
                        and existing.lease_expires_at > existing.db_now
                    )
                    if lease_valid:
                        logger.warning(
                            "consumer=%s job_id=%s already running with valid lease (owner=%s); "
                            "leaving message=%s unacknowledged",
                            self.consumer_name,
                            job_id,
                            existing.lease_owner,
                            message_id,
                        )
                        return

                    # Expired lease -> invoke shared atomic recovery transition
                    outcome = await recover_expired_lease(
                        session_factory=self.session_factory,
                        redis_client=self.redis,
                        scheduling_queue=self.scheduling_queue,
                        dlq=self.dlq,
                        job_id=job_id,
                        observed_generation=existing.delivery_generation,
                        observed_lease_owner=existing.lease_owner,
                        observed_fencing_token=existing.fencing_token,
                        retry_base_delay=self.retry_base_delay,
                        retry_max_delay=self.retry_max_delay,
                        rng=self._rng,
                    )
                    if outcome in ("recovered_to_retry", "recovered_to_dlq"):
                        await increment_reliability_counter(self.redis, "expired_lease_recoveries")
                        await self._ack_and_cleanup(message_id, job_id, message_gen)
                    return

                if existing.attempt_count >= existing.max_attempts:
                    logger.warning(
                        "consumer=%s job_id=%s attempt budget exhausted (%d/%d); "
                        "leaving message=%s unacknowledged",
                        self.consumer_name,
                        job_id,
                        existing.attempt_count,
                        existing.max_attempts,
                        message_id,
                    )
                    return

                logger.warning(
                    "consumer=%s job_id=%s scheduled_at=%s next_attempt_at=%s not yet eligible; "
                    "skipping premature execution and leaving message=%s unacknowledged",
                    self.consumer_name,
                    job_id,
                    existing.scheduled_at,
                    existing.next_attempt_at,
                    message_id,
                )
                return

            task_type = row.task_type
            payload = dict(row.payload or {})
            fencing_token = row.fencing_token
            delivery_generation = row.delivery_generation
            attempt_count = row.attempt_count
            max_attempts = row.max_attempts
            timeout_seconds = float(row.execution_timeout_seconds)
            priority = row.priority
            scheduled_at = row.scheduled_at

        start_ts = time.monotonic()
        logger.info(
            "consumer=%s job_id=%s gen=%d attempt=%d/%d fencing_token=%d event=started task_type=%s",
            self.consumer_name,
            job_id,
            delivery_generation,
            attempt_count,
            max_attempts,
            fencing_token,
            task_type,
        )

        # Execute task outside any open DB transaction while renewing lease via heartbeat.
        ownership_lost = asyncio.Event()
        exec_task = asyncio.create_task(
            self._execute_with_timeout(
                task_type=task_type,
                payload=payload,
                attempt_count=attempt_count,
                timeout_seconds=timeout_seconds,
            )
        )
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(
                job_id=job_id,
                delivery_generation=delivery_generation,
                fencing_token=fencing_token,
                exec_task=exec_task,
                ownership_lost=ownership_lost,
            )
        )

        final_result: dict[str, Any] | None = None
        caught_exc: Exception | None = None
        try:
            final_result = await exec_task
        except asyncio.CancelledError:
            if ownership_lost.is_set():
                logger.warning(
                    "consumer=%s job_id=%s fencing_token=%d execution cancelled after lease loss; "
                    "skipping DB persistence and leaving message=%s unacknowledged",
                    self.consumer_name,
                    job_id,
                    fencing_token,
                    message_id,
                )
                return
            duration_ms = (time.monotonic() - start_ts) * 1000
            logger.warning(
                "consumer=%s job_id=%s event=cancelled_during_shutdown duration_ms=%.2f message=%s unacknowledged",
                self.consumer_name,
                job_id,
                duration_ms,
                message_id,
            )
            raise
        except Exception as exc:
            caught_exc = exc
        finally:
            if not heartbeat_task.done():
                heartbeat_task.cancel()
            await asyncio.gather(heartbeat_task, return_exceptions=True)

        if ownership_lost.is_set():
            logger.warning(
                "consumer=%s job_id=%s fencing_token=%d ownership lost; "
                "skipping DB finalization and leaving message=%s unacknowledged",
                self.consumer_name,
                job_id,
                fencing_token,
                message_id,
            )
            return

        duration_ms = (time.monotonic() - start_ts) * 1000

        # Success path
        if caught_exc is None:
            try:
                async with self.session_factory() as session:
                    db_now = func.clock_timestamp()
                    finalize_stmt = (
                        update(Job)
                        .where(
                            Job.id == job_id,
                            Job.status == JobStatus.RUNNING,
                            Job.delivery_generation == delivery_generation,
                            Job.lease_owner == self.consumer_name,
                            Job.fencing_token == fencing_token,
                            Job.lease_expires_at.is_not(None),
                            Job.lease_expires_at > db_now,
                        )
                        .values(
                            status=JobStatus.COMPLETED,
                            result=final_result,
                            error=None,
                            completed_at=db_now,
                            updated_at=db_now,
                            lease_owner=None,
                            lease_expires_at=None,
                        )
                        .returning(Job.id)
                    )
                    updated = (await session.execute(finalize_stmt)).first()
                    await session.commit()
                    if updated is None:
                        logger.warning(
                            "consumer=%s job_id=%s fencing_token=%d fenced out on completion; "
                            "leaving message=%s unacknowledged",
                            self.consumer_name,
                            job_id,
                            fencing_token,
                            message_id,
                        )
                        return
            except Exception:
                logger.exception(
                    "consumer=%s job_id=%s failed to persist completion; leaving message=%s unacknowledged",
                    self.consumer_name,
                    job_id,
                    message_id,
                )
                return

            await self._ack_and_cleanup(message_id, job_id, delivery_generation)
            logger.info(
                "consumer=%s job_id=%s gen=%d fencing_token=%d event=completed duration_ms=%.2f message=%s acknowledged",
                self.consumer_name,
                job_id,
                delivery_generation,
                fencing_token,
                duration_ms,
                message_id,
            )
            return

        # Failure path: classify retryable vs terminal
        is_retryable, failure_category = classify_error(
            caught_exc,
            unsupported_types=(UnsupportedTaskError,),
        )
        formatted_error = f"{type(caught_exc).__name__}: {caught_exc}"

        if is_retryable and attempt_count < max_attempts:
            delay_seconds = calculate_backoff_delay(
                attempt_number=attempt_count,
                base_delay=self.retry_base_delay,
                max_delay=self.retry_max_delay,
                rng=self._rng,
            )
            r_sec, r_usec = await self.redis.time()
            redis_now_retry = datetime.fromtimestamp(
                r_sec + r_usec / 1_000_000, tz=timezone.utc
            )
            next_attempt_at = redis_now_retry + timedelta(seconds=delay_seconds)
            new_generation = delivery_generation + 1

            try:
                async with self.session_factory() as session:
                    db_now = func.clock_timestamp()
                    retry_stmt = (
                        update(Job)
                        .where(
                            Job.id == job_id,
                            Job.status == JobStatus.RUNNING,
                            Job.delivery_generation == delivery_generation,
                            Job.lease_owner == self.consumer_name,
                            Job.fencing_token == fencing_token,
                            Job.lease_expires_at.is_not(None),
                            Job.lease_expires_at > db_now,
                        )
                        .values(
                            status=JobStatus.PENDING,
                            last_error=formatted_error,
                            next_attempt_at=next_attempt_at,
                            delivery_generation=new_generation,
                            lease_owner=None,
                            lease_expires_at=None,
                            updated_at=db_now,
                        )
                        .returning(Job.id)
                    )
                    updated = (await session.execute(retry_stmt)).first()
                    await session.commit()
                    if updated is None:
                        logger.warning(
                            "consumer=%s job_id=%s fencing_token=%d fenced out during retry transition; "
                            "leaving message=%s unacknowledged",
                            self.consumer_name,
                            job_id,
                            fencing_token,
                            message_id,
                        )
                        return
            except Exception:
                logger.exception(
                    "consumer=%s job_id=%s failed to persist retry transition; leaving message=%s unacknowledged",
                    self.consumer_name,
                    job_id,
                    message_id,
                )
                return

            effective_sched = next_attempt_at
            if scheduled_at is not None and scheduled_at > effective_sched:
                effective_sched = scheduled_at

            try:
                await self.scheduling_queue.enqueue(
                    job_id=job_id,
                    priority=priority,
                    scheduled_at=effective_sched,
                    delivery_generation=new_generation,
                )
            except Exception:
                logger.exception(
                    "consumer=%s job_id=%s new_gen=%d retry persisted in DB but Redis enqueue failed; "
                    "leaving old message=%s unacknowledged for reconciliation",
                    self.consumer_name,
                    job_id,
                    new_generation,
                    message_id,
                )
                return

            await self._ack_and_cleanup(message_id, job_id, delivery_generation)
            logger.warning(
                "consumer=%s job_id=%s attempt=%d/%d category=%s scheduled_retry_gen=%d delay_s=%.2f message=%s acknowledged",
                self.consumer_name,
                job_id,
                attempt_count,
                max_attempts,
                failure_category,
                new_generation,
                delay_seconds,
                message_id,
            )
            return

        # Terminal failure path -> fenced DB failure update -> idempotent DLQ -> ack
        logger.error(
            "consumer=%s job_id=%s attempt=%d/%d category=%s event=terminal_failure error=%s",
            self.consumer_name,
            job_id,
            attempt_count,
            max_attempts,
            failure_category,
            formatted_error,
        )

        failed_at_dt: datetime | None = None
        try:
            async with self.session_factory() as session:
                db_now = func.clock_timestamp()
                fail_stmt = (
                    update(Job)
                    .where(
                        Job.id == job_id,
                        Job.status == JobStatus.RUNNING,
                        Job.delivery_generation == delivery_generation,
                        Job.lease_owner == self.consumer_name,
                        Job.fencing_token == fencing_token,
                        Job.lease_expires_at.is_not(None),
                        Job.lease_expires_at > db_now,
                    )
                    .values(
                        status=JobStatus.FAILED,
                        result=None,
                        error=formatted_error,
                        last_error=formatted_error,
                        completed_at=db_now,
                        updated_at=db_now,
                        lease_owner=None,
                        lease_expires_at=None,
                    )
                    .returning(Job.completed_at)
                )
                row_fail = (await session.execute(fail_stmt)).first()
                await session.commit()
                if row_fail is None:
                    logger.warning(
                        "consumer=%s job_id=%s fencing_token=%d fenced out during terminal failure; "
                        "leaving message=%s unacknowledged",
                        self.consumer_name,
                        job_id,
                        fencing_token,
                        message_id,
                    )
                    return
                failed_at_dt = row_fail.completed_at
        except Exception:
            logger.exception(
                "consumer=%s job_id=%s failed to persist terminal failure; leaving message=%s unacknowledged",
                self.consumer_name,
                job_id,
                message_id,
            )
            return

        dlq_ok = await self._publish_dlq_and_mark(
            job_id=job_id,
            delivery_generation=delivery_generation,
            task_type=task_type,
            final_error=formatted_error,
            attempt_count=attempt_count,
            failed_at=failed_at_dt or datetime.now(timezone.utc),
            failure_category=failure_category,
        )
        if not dlq_ok:
            logger.error(
                "consumer=%s job_id=%s DLQ confirmation incomplete; leaving message=%s unacknowledged",
                self.consumer_name,
                job_id,
                message_id,
            )
            return

        await self._ack_and_cleanup(message_id, job_id, delivery_generation)
        logger.info(
            "consumer=%s job_id=%s gen=%d fencing_token=%d event=failed_and_dead_lettered duration_ms=%.2f message=%s acknowledged",
            self.consumer_name,
            job_id,
            delivery_generation,
            fencing_token,
            duration_ms,
            message_id,
        )

    async def reclaim_once(self, available_slots: int | None = None) -> int:
        """Reclaim abandoned pending stream messages via XAUTOCLAIM within available capacity."""
        self._reap_completed_tasks()
        if available_slots is None:
            available_slots = self.concurrency - len(self._active_tasks)
        if available_slots <= 0:
            return 0

        count = min(available_slots, self.recovery_batch_size)
        claimed_total = 0

        for _ in range(5):
            res = await self.redis.xautoclaim(
                name=self.stream_name,
                groupname=self.group_name,
                consumername=self.consumer_name,
                min_idle_time=self.recovery_min_idle_ms,
                start_id=self._recovery_cursor,
                count=count,
            )
            next_cursor = str(res[0])
            claimed_messages = res[1]
            deleted_ids = res[2] if len(res) > 2 else []

            if deleted_ids:
                logger.warning(
                    "consumer=%s XAUTOCLAIM encountered deleted stream entries=%s; "
                    "reconciliation will repair any missing PostgreSQL deliveries",
                    self.consumer_name,
                    deleted_ids,
                )

            self._recovery_cursor = next_cursor

            if claimed_messages:
                for msg_id, fields in claimed_messages:
                    task = asyncio.create_task(
                        self._run_message_with_semaphore(msg_id, fields)
                    )
                    self._active_tasks.add(task)
                    claimed_total += 1
                break

            if self._recovery_cursor == "0-0":
                break

        return claimed_total

    async def run_once(self) -> int:
        """Read and process at most one message sequentially (test/helper method)."""
        entries = await self.redis.xreadgroup(
            groupname=self.group_name,
            consumername=self.consumer_name,
            streams={self.stream_name: ">"},
            count=1,
            block=self.block_ms,
        )
        if not entries:
            return 0

        processed = 0
        for _stream, messages in entries:
            for message_id, fields in messages:
                await self.process_message(message_id, fields)
                processed += 1
        return processed

    async def _drain_active_tasks(self) -> None:
        self._reap_completed_tasks()
        if not self._active_tasks:
            return

        logger.info(
            "consumer=%s draining %d active job(s) (grace_seconds=%.1f)",
            self.consumer_name,
            len(self._active_tasks),
            self.shutdown_grace_seconds,
        )
        _done, pending = await asyncio.wait(
            self._active_tasks,
            timeout=self.shutdown_grace_seconds,
        )
        self._reap_completed_tasks()

        if pending:
            logger.warning(
                "consumer=%s grace period expired; cancelling %d unfinished job(s)",
                self.consumer_name,
                len(pending),
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            self._reap_completed_tasks()

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Continuously consume and process jobs concurrently with periodic XAUTOCLAIM."""
        await ensure_consumer_group(self.redis, self.stream_name, self.group_name)
        logger.info(
            "consumer=%s event=listening stream=%s group=%s concurrency=%d lease_s=%.1f heartbeat_s=%.1f",
            self.consumer_name,
            self.stream_name,
            self.group_name,
            self.concurrency,
            self.lease_seconds,
            self.heartbeat_seconds,
        )

        event = stop_event or asyncio.Event()
        self._last_recovery_at = time.monotonic()
        last_service_hb_at = 0.0
        hb_interval = settings.monitoring_heartbeat_interval_seconds
        hb_ttl = settings.monitoring_heartbeat_ttl_seconds
        effective_block_ms = min(
            self.block_ms,
            max(50, int(self.recovery_interval_seconds * 1000)),
            max(50, int(hb_interval * 1000)),
        )

        try:
            while not event.is_set():
                self._reap_completed_tasks()
                now_hb = time.monotonic()
                if now_hb - last_service_hb_at >= hb_interval:
                    last_service_hb_at = now_hb
                    await record_service_heartbeat(
                        redis_client=self.redis,
                        service_type="worker",
                        instance_id=self.consumer_name,
                        ttl_seconds=hb_ttl,
                        metadata={
                            "concurrency": self.concurrency,
                            "in_flight": len(self._active_tasks),
                        },
                    )
                available_slots = self.concurrency - len(self._active_tasks)

                if available_slots <= 0:
                    stop_waiter = asyncio.create_task(event.wait())
                    wait_set = set(self._active_tasks) | {stop_waiter}
                    await asyncio.wait(
                        wait_set,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if not stop_waiter.done():
                        stop_waiter.cancel()
                        await asyncio.gather(stop_waiter, return_exceptions=True)
                    self._reap_completed_tasks()
                    continue

                now_mono = time.monotonic()
                if now_mono - self._last_recovery_at >= self.recovery_interval_seconds:
                    self._last_recovery_at = now_mono
                    try:
                        reclaimed = await self.reclaim_once(available_slots=available_slots)
                        if reclaimed > 0:
                            available_slots -= reclaimed
                            if available_slots <= 0:
                                continue
                    except Exception:
                        logger.exception(
                            "consumer=%s error during XAUTOCLAIM recovery",
                            self.consumer_name,
                        )

                try:
                    entries = await self.redis.xreadgroup(
                        groupname=self.group_name,
                        consumername=self.consumer_name,
                        streams={self.stream_name: ">"},
                        count=available_slots,
                        block=effective_block_ms,
                    )
                except asyncio.CancelledError:
                    logger.info("consumer=%s event=cancelled", self.consumer_name)
                    break
                except Exception:
                    logger.exception(
                        "consumer=%s unexpected error reading from Redis; retrying",
                        self.consumer_name,
                    )
                    await asyncio.sleep(1)
                    continue

                if not entries:
                    continue

                for _stream, messages in entries:
                    for message_id, fields in messages:
                        task = asyncio.create_task(
                            self._run_message_with_semaphore(message_id, fields)
                        )
                        self._active_tasks.add(task)
        finally:
            await self._drain_active_tasks()
            await remove_service_heartbeat(self.redis, "worker", self.consumer_name)


async def run_worker() -> None:
    """Entrypoint for running the standalone worker process."""
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    redis_client = create_redis_client()
    worker = Worker(redis_client=redis_client)

    try:
        await worker.run_forever(stop_event=stop_event)
    finally:
        await redis_client.aclose()
        await engine.dispose()
        logger.info("consumer=%s event=stopped_cleanly", worker.consumer_name)


if __name__ == "__main__":
    asyncio.run(run_worker())
