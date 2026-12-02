import asyncio
import logging
import os
import signal
import socket
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.session import AsyncSessionLocal, engine
from app.models.job import Job, JobStatus
from task_queue.redis_client import create_redis_client, ensure_consumer_group
from workers.tasks import execute_task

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
    """Concurrent asynchronous Redis Streams worker."""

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
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self._active_tasks: set[asyncio.Task[None]] = set()

    async def _ack(self, message_id: str) -> None:
        await self.redis.xack(self.stream_name, self.group_name, message_id)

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

    async def process_message(self, message_id: str, fields: dict[str, Any]) -> None:
        """Process a single Redis Stream message with atomic DB acquisition."""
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

        # Short-lived session 1: atomically acquire pending job -> running using Redis server time.
        sec, usec = await self.redis.time()
        redis_now = datetime.fromtimestamp(sec + usec / 1_000_000, tz=timezone.utc)
        async with self.session_factory() as session:
            now = datetime.now(timezone.utc)
            acquire_stmt = (
                update(Job)
                .where(
                    Job.id == job_id,
                    Job.status == JobStatus.PENDING,
                    or_(
                        Job.scheduled_at.is_(None),
                        Job.scheduled_at <= redis_now,
                    ),
                )
                .values(status=JobStatus.RUNNING, started_at=now, updated_at=now)
                .returning(Job.task_type, Job.payload)
            )
            row = (await session.execute(acquire_stmt)).first()
            await session.commit()

            if row is None:
                existing = (
                    await session.execute(
                        select(Job.status, Job.scheduled_at).where(Job.id == job_id)
                    )
                ).first()

                if existing is None:
                    logger.warning(
                        "consumer=%s job_id=%s not found in database; acknowledging message=%s",
                        self.consumer_name,
                        job_id,
                        message_id,
                    )
                    await self._ack(message_id)
                    return

                existing_status, existing_scheduled_at = existing

                if existing_status in (JobStatus.COMPLETED, JobStatus.FAILED):
                    logger.info(
                        "consumer=%s job_id=%s already terminal status=%s; acknowledging message=%s",
                        self.consumer_name,
                        job_id,
                        existing_status.value,
                        message_id,
                    )
                    await self._ack(message_id)
                    return

                if existing_status == JobStatus.PENDING:
                    logger.warning(
                        "consumer=%s job_id=%s scheduled_at=%s is in the future; "
                        "skipping premature execution and leaving message=%s unacknowledged",
                        self.consumer_name,
                        job_id,
                        existing_scheduled_at,
                        message_id,
                    )
                    return

                logger.warning(
                    "consumer=%s job_id=%s already running on another worker; leaving message=%s unacknowledged",
                    self.consumer_name,
                    job_id,
                    message_id,
                )
                return

            task_type = row.task_type
            payload = dict(row.payload or {})

        start_ts = time.monotonic()
        logger.info(
            "consumer=%s job_id=%s event=started task_type=%s",
            self.consumer_name,
            job_id,
            task_type,
        )

        # Execute task outside any open database transaction.
        final_result: dict[str, Any] | None = None
        final_error: str | None = None
        try:
            final_result = await execute_task(task_type, payload)
            final_status = JobStatus.COMPLETED
        except asyncio.CancelledError:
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
            logger.exception(
                "consumer=%s job_id=%s event=execution_error error=%s",
                self.consumer_name,
                job_id,
                exc,
            )
            final_status = JobStatus.FAILED
            final_error = f"{type(exc).__name__}: {exc}"

        duration_ms = (time.monotonic() - start_ts) * 1000

        # Short-lived session 2: persist final outcome, then acknowledge Redis message.
        try:
            async with self.session_factory() as session:
                result = await session.execute(select(Job).where(Job.id == job_id))
                job = result.scalar_one_or_none()
                if job is None:
                    logger.error(
                        "consumer=%s job_id=%s disappeared before final update; leaving message=%s unacknowledged",
                        self.consumer_name,
                        job_id,
                        message_id,
                    )
                    return

                completed_at = datetime.now(timezone.utc)
                job.status = final_status
                job.result = final_result
                job.error = final_error
                job.completed_at = completed_at
                job.updated_at = completed_at
                await session.commit()
        except Exception:
            logger.exception(
                "consumer=%s job_id=%s failed to persist final status; leaving message=%s unacknowledged",
                self.consumer_name,
                job_id,
                message_id,
            )
            return

        await self._ack(message_id)
        logger.info(
            "consumer=%s job_id=%s event=%s duration_ms=%.2f message=%s acknowledged",
            self.consumer_name,
            job_id,
            final_status.value,
            duration_ms,
            message_id,
        )

    async def run_once(self) -> int:
        """Read and process at most `concurrency` available messages sequentially (legacy helper)."""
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
        """Continuously consume and process jobs concurrently up to `concurrency`."""
        await ensure_consumer_group(self.redis, self.stream_name, self.group_name)
        logger.info(
            "consumer=%s event=listening stream=%s group=%s concurrency=%d",
            self.consumer_name,
            self.stream_name,
            self.group_name,
            self.concurrency,
        )

        event = stop_event or asyncio.Event()
        try:
            while not event.is_set():
                self._reap_completed_tasks()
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

                try:
                    entries = await self.redis.xreadgroup(
                        groupname=self.group_name,
                        consumername=self.consumer_name,
                        streams={self.stream_name: ">"},
                        count=available_slots,
                        block=self.block_ms,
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
