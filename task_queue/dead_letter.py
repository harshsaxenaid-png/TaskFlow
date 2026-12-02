import logging
import uuid
from dataclasses import dataclass

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings

logger = logging.getLogger("taskflow.dlq")

PUBLISH_DLQ_LUA = """
local dlq_stream_key = KEYS[1]
local dlq_published_key = KEYS[2]

local terminal_identity = ARGV[1]
local job_id = ARGV[2]
local delivery_generation = ARGV[3]
local task_type = ARGV[4]
local final_error = ARGV[5]
local attempt_count = ARGV[6]
local failed_at = ARGV[7]
local failure_category = ARGV[8]

if not terminal_identity or terminal_identity == "" then
    return redis.error_reply("ERR invalid terminal_identity")
end
if not job_id or job_id == "" then
    return redis.error_reply("ERR invalid job_id")
end
if not task_type or task_type == "" then
    return redis.error_reply("ERR invalid task_type")
end

local stream_type = redis.call("TYPE", dlq_stream_key)["ok"]
if stream_type ~= "none" and stream_type ~= "stream" then
    return redis.error_reply("ERR invalid dlq_stream_key type")
end
local hash_type = redis.call("TYPE", dlq_published_key)["ok"]
if hash_type ~= "none" and hash_type ~= "hash" then
    return redis.error_reply("ERR invalid dlq_published_key type")
end

if redis.call("HEXISTS", dlq_published_key, terminal_identity) == 1 then
    local existing_id = redis.call("HGET", dlq_published_key, terminal_identity)
    return {"duplicate", existing_id}
end

local dlq_id = redis.call(
    "XADD",
    dlq_stream_key,
    "*",
    "job_id",
    job_id,
    "delivery_generation",
    delivery_generation,
    "task_type",
    task_type,
    "error",
    final_error,
    "attempt_count",
    attempt_count,
    "failed_at",
    failed_at,
    "failure_category",
    failure_category
)
redis.call("HSET", dlq_published_key, terminal_identity, dlq_id)
return {"published", dlq_id}
"""


class DlqPublishError(Exception):
    """Raised when publishing a terminally failed job to DLQ fails."""


@dataclass(frozen=True)
class DlqPublishResult:
    outcome: str  # "published" or "duplicate"
    dlq_stream_id: str


class DeadLetterQueue:
    """Idempotent Redis Stream Dead Letter Queue publisher."""

    def __init__(
        self,
        redis_client: Redis,
        dlq_stream_name: str | None = None,
        dlq_published_key: str | None = None,
    ) -> None:
        settings = get_settings()
        self.redis = redis_client
        self.dlq_stream_name = dlq_stream_name or settings.redis_dlq_stream_name
        self.dlq_published_key = dlq_published_key or settings.redis_dlq_published_key
        self._publish_script = self.redis.register_script(PUBLISH_DLQ_LUA)

    async def publish(
        self,
        job_id: uuid.UUID,
        delivery_generation: int,
        task_type: str,
        final_error: str,
        attempt_count: int,
        failed_at: str,
        failure_category: str,
    ) -> DlqPublishResult:
        """Idempotently publish a terminally failed job to the DLQ stream."""
        terminal_identity = f"{job_id}:{delivery_generation}"
        try:
            res = await self._publish_script(
                keys=[self.dlq_stream_name, self.dlq_published_key],
                args=[
                    terminal_identity,
                    str(job_id),
                    str(delivery_generation),
                    task_type,
                    final_error,
                    str(attempt_count),
                    failed_at,
                    failure_category,
                ],
            )
            outcome = str(res[0])
            dlq_stream_id = str(res[1])
            logger.info(
                "DLQ %s job_id=%s gen=%d dlq_id=%s category=%s",
                outcome,
                job_id,
                delivery_generation,
                dlq_stream_id,
                failure_category,
            )
            return DlqPublishResult(outcome=outcome, dlq_stream_id=dlq_stream_id)
        except (RedisError, OSError) as exc:
            logger.error(
                "Failed to publish job_id=%s gen=%d to DLQ '%s': %s",
                job_id,
                delivery_generation,
                self.dlq_stream_name,
                exc,
            )
            raise DlqPublishError(f"Failed to publish job {job_id} to DLQ") from exc

