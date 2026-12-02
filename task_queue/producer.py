import logging
import uuid
from datetime import datetime

from redis.asyncio import Redis

from scheduler.scheduling_queue import (
    EnqueueResult,
    SchedulingQueue,
    SchedulingQueueError,
)

logger = logging.getLogger("taskflow.producer")


class JobQueueError(Exception):
    """Raised when scheduling a job in Redis fails."""

    def __init__(self, job_id: uuid.UUID, message: str) -> None:
        self.job_id = job_id
        super().__init__(message)


async def publish_job(
    client: Redis,
    job_id: uuid.UUID,
    priority: int = 5,
    scheduled_at: datetime | None = None,
    delivery_generation: int = 0,
    stream_name: str | None = None,
) -> EnqueueResult:
    """Enqueue a job into the Redis scheduling queue (ready or delayed)."""
    queue = SchedulingQueue(redis_client=client, stream_name=stream_name)
    try:
        return await queue.enqueue(
            job_id=job_id,
            priority=priority,
            scheduled_at=scheduled_at,
            delivery_generation=delivery_generation,
        )
    except SchedulingQueueError as exc:
        raise JobQueueError(job_id=exc.job_id, message=str(exc)) from exc
