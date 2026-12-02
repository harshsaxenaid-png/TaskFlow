import asyncio
import logging
import os
import signal
import socket
import uuid
from datetime import datetime, timezone
from typing import Any

from redis.asyncio import Redis
from sqlalchemy import select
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
    """Return configured consumer name or a unique host/pid-based name."""
    if settings.redis_consumer_name:
        return settings.redis_consumer_name
    return f"worker-{socket.gethostname()}-{os.getpid()}"


class Worker:
    """Single-job asynchronous Redis Streams worker."""

    def __init__(
        self,
        redis_client: Redis,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        stream_name: str | None = None,
        group_name: str | None = None,
        consumer_name: str | None = None,
        block_ms: int | None = None,
    ) -> None:
        self.redis = redis_client
        self.session_factory = session_factory
        self.stream_name = stream_name or settings.redis_stream_name
        self.group_name = group_name or settings.redis_consumer_group
        self.consumer_name = consumer_name or default_consumer_name()
        self.block_ms = block_ms if block_ms is not None else settings.worker_block_ms

    async def _ack(self, message_id: str) -> None:
        await self.redis.xack(self.stream_name, self.group_name, message_id)

    async def process_message(self, message_id: str, fields: dict[str, Any]) -> None:
        """Process a single Redis Stream message and update PostgreSQL."""
        raw_job_id = fields.get("job_id")
        if not raw_job_id:
            logger.warning("Malformed message %s missing 'job_id'; acknowledging", message_id)
            await self._ack(message_id)
            return

        try:
            job_id = uuid.UUID(str(raw_job_id))
        except ValueError:
            logger.warning(
                "Malformed message %s with invalid UUID '%s'; acknowledging",
                message_id,
                raw_job_id,
            )
            await self._ack(message_id)
            return

        # Short-lived session 1: load job, check terminal state, mark running.
        async with self.session_factory() as session:
            result = await session.execute(select(Job).where(Job.id == job_id))
            job = result.scalar_one_or_none()

            if job is None:
                logger.warning("Job %s not found in database; acknowledging %s", job_id, message_id)
                await self._ack(message_id)
                return

            if job.status in (JobStatus.COMPLETED, JobStatus.FAILED):
                logger.info(
                    "Job %s is already terminal (%s); skipping and acknowledging %s",
                    job_id,
                    job.status.value,
                    message_id,
                )
                await self._ack(message_id)
                return

            now = datetime.now(timezone.utc)
            job.status = JobStatus.RUNNING
            job.started_at = now
            job.updated_at = now
            await session.commit()

            task_type = job.task_type
            payload = dict(job.payload or {})

        logger.info("Executing job %s (task_type=%s)", job_id, task_type)

        # Execute task outside any open database transaction.
        final_result: dict[str, Any] | None = None
        final_error: str | None = None
        try:
            final_result = await execute_task(task_type, payload)
            final_status = JobStatus.COMPLETED
        except Exception as exc:
            logger.exception("Job %s failed during execution", job_id)
            final_status = JobStatus.FAILED
            final_error = f"{type(exc).__name__}: {exc}"

        # Short-lived session 2: persist final outcome, then acknowledge Redis message.
        try:
            async with self.session_factory() as session:
                result = await session.execute(select(Job).where(Job.id == job_id))
                job = result.scalar_one_or_none()
                if job is None:
                    logger.error(
                        "Job %s disappeared before final update; not acknowledging %s",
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
                "Failed to persist final status for job %s; leaving message %s unacknowledged",
                job_id,
                message_id,
            )
            return

        await self._ack(message_id)
        logger.info(
            "Finished job %s with status=%s (acknowledged %s)",
            job_id,
            final_status.value,
            message_id,
        )

    async def run_once(self) -> int:
        """Read and process at most one new message from the stream."""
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

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Continuously consume and process jobs until stop_event is set."""
        await ensure_consumer_group(self.redis, self.stream_name, self.group_name)
        logger.info(
            "Worker '%s' listening on stream '%s' (group='%s')",
            self.consumer_name,
            self.stream_name,
            self.group_name,
        )

        event = stop_event or asyncio.Event()
        while not event.is_set():
            try:
                await self.run_once()
            except asyncio.CancelledError:
                logger.info("Worker '%s' cancelled; shutting down", self.consumer_name)
                break
            except Exception:
                logger.exception("Unexpected error in worker loop; retrying")
                await asyncio.sleep(1)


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
        logger.info("Worker '%s' stopped cleanly", worker.consumer_name)


if __name__ == "__main__":
    asyncio.run(run_worker())

