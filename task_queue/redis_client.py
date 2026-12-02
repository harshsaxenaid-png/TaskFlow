import logging

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from app.core.config import get_settings

logger = logging.getLogger("taskflow.redis")

_redis_client: Redis | None = None


def create_redis_client(url: str | None = None) -> Redis:
    """Create a new async Redis client."""
    settings = get_settings()
    target_url = url or settings.redis_url
    return Redis.from_url(target_url, decode_responses=True)


async def get_redis_client() -> Redis:
    """Return the shared async Redis client, initializing it if needed."""
    global _redis_client
    if _redis_client is None:
        _redis_client = create_redis_client()
    return _redis_client


async def close_redis_client() -> None:
    """Close the shared async Redis client."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


async def ensure_consumer_group(
    client: Redis,
    stream_name: str | None = None,
    group_name: str | None = None,
) -> None:
    """Create the Redis Stream consumer group idempotently from ID 0-0."""
    settings = get_settings()
    stream = stream_name or settings.redis_stream_name
    group = group_name or settings.redis_consumer_group

    try:
        await client.xgroup_create(
            name=stream,
            groupname=group,
            id="0-0",
            mkstream=True,
        )
        logger.info("Created Redis consumer group '%s' on stream '%s'", group, stream)
    except ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            logger.debug("Redis consumer group '%s' already exists on '%s'", group, stream)
        else:
            raise

