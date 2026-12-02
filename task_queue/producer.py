import logging
import uuid

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings

logger = logging.getLogger("taskflow.producer")


class JobQueueError(Exception):
    """Raised when publishing a job to Redis Streams fails."""

    def __init__(self, job_id: uuid.UUID, message: str) -> None:
        self.job_id = job_id
        super().__init__(message)


async def publish_job(
    client: Redis,
    job_id: uuid.UUID,
    stream_name: str | None = None,
) -> str:
    """Publish a job ID to Redis Streams and return the stream message ID."""
    settings = get_settings()
    stream = stream_name or settings.redis_stream_name

    try:
        message_id: str = await client.xadd(stream, {"job_id": str(job_id)})
        logger.info("Published job %s to stream '%s' (message_id=%s)", job_id, stream, message_id)
        return message_id
    except (RedisError, OSError) as exc:
        logger.error("Failed to publish job %s to Redis stream '%s': %s", job_id, stream, exc)
        raise JobQueueError(
            job_id=job_id,
            message=f"Job {job_id} was saved but failed to enqueue in Redis",
        ) from exc
