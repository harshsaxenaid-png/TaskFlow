import logging
import math
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings

logger = logging.getLogger("taskflow.scheduling_queue")

ENQUEUE_LUA = """
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local sequence_key = KEYS[3]
local membership_key = KEYS[4]
local dispatched_key = KEYS[5]

local job_id = ARGV[1]
local priority = tonumber(ARGV[2])
local sched_ms = tonumber(ARGV[3]) or 0
local generation = tonumber(ARGV[4]) or 0

if not job_id or job_id == "" then
    return redis.error_reply("ERR invalid job_id")
end
if not priority or priority < 1 or priority > 10 then
    return redis.error_reply("ERR invalid priority")
end
if generation < 0 or generation ~= math.floor(generation) then
    return redis.error_reply("ERR invalid delivery_generation")
end

local delivery_key = job_id .. ":" .. tostring(generation)

if redis.call("HEXISTS", membership_key, delivery_key) == 1 then
    local existing = redis.call("HGET", membership_key, delivery_key)
    return {"duplicate", existing}
end
if generation == 0 and redis.call("HEXISTS", membership_key, job_id) == 1 then
    local existing = redis.call("HGET", membership_key, job_id)
    return {"duplicate", existing}
end

if redis.call("HEXISTS", dispatched_key, delivery_key) == 1 then
    local existing_marker = redis.call("HGET", dispatched_key, delivery_key)
    return {"already_dispatched", existing_marker}
end

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

if sched_ms > now_ms then
    redis.call("ZADD", delayed_key, sched_ms, delivery_key)
    local meta = cjson.encode({
        location = "delayed",
        priority = priority,
        member = delivery_key,
        job_id = job_id,
        delivery_generation = generation,
        scheduled_ms = sched_ms
    })
    redis.call("HSET", membership_key, delivery_key, meta)
    return {"delayed", meta}
else
    local seq = redis.call("INCR", sequence_key)
    local member = string.format("%016d:%s:%d", seq, job_id, generation)
    redis.call("ZADD", ready_key, -priority, member)
    local meta = cjson.encode({
        location = "ready",
        priority = priority,
        member = member,
        job_id = job_id,
        delivery_generation = generation
    })
    redis.call("HSET", membership_key, delivery_key, meta)
    return {"ready", meta}
end
"""

PROMOTE_DELAYED_LUA = """
local delayed_key = KEYS[1]
local ready_key = KEYS[2]
local sequence_key = KEYS[3]
local membership_key = KEYS[4]

local batch_size = tonumber(ARGV[1])
if not batch_size or batch_size < 1 then
    return redis.error_reply("ERR invalid batch_size")
end

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local due_members = redis.call("ZRANGEBYSCORE", delayed_key, "-inf", now_ms, "LIMIT", 0, batch_size)
local promoted = 0

for _, delayed_member in ipairs(due_members) do
    local job_id, gen_str = string.match(delayed_member, "^(.+):(%d+)$")
    local generation = tonumber(gen_str) or 0
    if not job_id then
        job_id = delayed_member
        generation = 0
    end
    local delivery_key = job_id .. ":" .. tostring(generation)

    local meta_raw = redis.call("HGET", membership_key, delayed_member)
    if not meta_raw then
        meta_raw = redis.call("HGET", membership_key, delivery_key)
    end
    if not meta_raw and generation == 0 then
        meta_raw = redis.call("HGET", membership_key, job_id)
    end

    local priority = 5
    if meta_raw then
        local ok, decoded = pcall(cjson.decode, meta_raw)
        if ok and decoded then
            if decoded.priority then
                priority = tonumber(decoded.priority) or 5
            end
            if decoded.job_id then
                job_id = tostring(decoded.job_id)
            end
            if decoded.delivery_generation ~= nil then
                generation = tonumber(decoded.delivery_generation) or generation
                delivery_key = job_id .. ":" .. tostring(generation)
            end
        end
    end

    local seq = redis.call("INCR", sequence_key)
    local ready_member = string.format("%016d:%s:%d", seq, job_id, generation)

    -- Insert into destination ready queue before removing from delayed queue.
    redis.call("ZADD", ready_key, -priority, ready_member)
    redis.call("HSET", membership_key, delivery_key, cjson.encode({
        location = "ready",
        priority = priority,
        member = ready_member,
        job_id = job_id,
        delivery_generation = generation
    }))
    if delayed_member ~= delivery_key then
        redis.call("HDEL", membership_key, delayed_member)
    end
    redis.call("ZREM", delayed_key, delayed_member)
    promoted = promoted + 1
end

return promoted
"""

DISPATCH_READY_LUA = """
local ready_key = KEYS[1]
local stream_key = KEYS[2]
local membership_key = KEYS[3]
local dispatched_key = KEYS[4]

local batch_size = tonumber(ARGV[1])
local max_backlog = tonumber(ARGV[2])
local group_name = ARGV[3]

if not batch_size or batch_size < 1 then
    return redis.error_reply("ERR invalid batch_size")
end
if not max_backlog or max_backlog < 1 then
    return redis.error_reply("ERR invalid max_backlog")
end
if not group_name or group_name == "" then
    return redis.error_reply("ERR invalid group_name")
end

local ok, groups = pcall(redis.call, "XINFO", "GROUPS", stream_key)
if not ok or type(groups) ~= "table" then
    return {"ERR_LAG", "XINFO GROUPS failed"}
end

local lag = nil
for _, grp in ipairs(groups) do
    local grp_name = nil
    local grp_lag = nil
    for i = 1, #grp, 2 do
        if grp[i] == "name" then
            grp_name = grp[i + 1]
        elseif grp[i] == "lag" then
            grp_lag = grp[i + 1]
        end
    end
    if grp_name == group_name then
        lag = grp_lag
        break
    end
end

if type(lag) ~= "number" or lag < 0 then
    return {"ERR_LAG", "consumer group lag unavailable"}
end

local capacity = max_backlog - lag
if capacity <= 0 then
    return {"OK", 0}
end

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local to_dispatch = math.min(capacity, batch_size)
local members = redis.call("ZRANGE", ready_key, 0, to_dispatch - 1)
local dispatched = 0

for _, member in ipairs(members) do
    local job_id, gen_str = string.match(member, "^%d+:(.+):(%d+)$")
    local generation = tonumber(gen_str)
    if not job_id then
        job_id = string.match(member, "^%d+:(.+)$") or member
        generation = 0
    end
    local delivery_key = job_id .. ":" .. tostring(generation)

    if redis.call("HEXISTS", dispatched_key, delivery_key) == 0 then
        local stream_id = redis.call(
            "XADD",
            stream_key,
            "*",
            "job_id",
            job_id,
            "delivery_generation",
            tostring(generation)
        )
        local marker = cjson.encode({
            stream_id = stream_id,
            job_id = job_id,
            delivery_generation = generation,
            dispatched_ms = now_ms
        })
        redis.call("HSET", dispatched_key, delivery_key, marker)
        dispatched = dispatched + 1
    end

    redis.call("ZREM", ready_key, member)
    redis.call("HDEL", membership_key, delivery_key)
    if generation == 0 then
        redis.call("HDEL", membership_key, job_id)
    end
end

return {"OK", dispatched}
"""


class SchedulingQueueError(Exception):
    """Raised when scheduling a job in Redis fails."""

    def __init__(self, job_id: uuid.UUID, message: str) -> None:
        self.job_id = job_id
        super().__init__(message)


class LagUnavailableError(Exception):
    """Raised when Redis consumer-group lag is unavailable or invalid."""


@dataclass(frozen=True)
class EnqueueResult:
    outcome: str  # "ready", "delayed", "duplicate", or "already_dispatched"
    metadata: str


def make_delivery_key(job_id: uuid.UUID | str, generation: int = 0) -> str:
    """Return the canonical Redis logical delivery key '<job_id>:<generation>'."""
    return f"{job_id}:{generation}"


class SchedulingQueue:
    """Atomic Redis Sorted Set and Lua-based generation-aware scheduling queue."""

    def __init__(
        self,
        redis_client: Redis,
        ready_key: str | None = None,
        delayed_key: str | None = None,
        sequence_key: str | None = None,
        membership_key: str | None = None,
        dispatched_key: str | None = None,
        stream_name: str | None = None,
        group_name: str | None = None,
    ) -> None:
        settings = get_settings()
        self.redis = redis_client
        self.ready_key = ready_key or settings.redis_scheduler_ready_key
        self.delayed_key = delayed_key or settings.redis_scheduler_delayed_key
        self.sequence_key = sequence_key or settings.redis_scheduler_sequence_key
        self.membership_key = membership_key or settings.redis_scheduler_membership_key
        self.dispatched_key = dispatched_key or settings.redis_scheduler_dispatched_key
        self.stream_name = stream_name or settings.redis_stream_name
        self.group_name = group_name or settings.redis_consumer_group

        self._enqueue_script = self.redis.register_script(ENQUEUE_LUA)
        self._promote_script = self.redis.register_script(PROMOTE_DELAYED_LUA)
        self._dispatch_script = self.redis.register_script(DISPATCH_READY_LUA)

    async def enqueue(
        self,
        job_id: uuid.UUID,
        priority: int = 5,
        scheduled_at: datetime | None = None,
        delivery_generation: int = 0,
    ) -> EnqueueResult:
        """Atomically enqueue a job generation into ready or delayed queue."""
        sched_ms = 0
        if scheduled_at is not None:
            utc_dt = (
                scheduled_at.astimezone(timezone.utc)
                if scheduled_at.tzinfo is not None
                else scheduled_at.replace(tzinfo=timezone.utc)
            )
            sched_ms = math.ceil(utc_dt.timestamp() * 1000)

        try:
            res = await self._enqueue_script(
                keys=[
                    self.ready_key,
                    self.delayed_key,
                    self.sequence_key,
                    self.membership_key,
                    self.dispatched_key,
                ],
                args=[str(job_id), str(priority), str(sched_ms), str(delivery_generation)],
            )
            outcome = str(res[0])
            meta = str(res[1])
            logger.info(
                "Enqueued job_id=%s gen=%d outcome=%s priority=%d",
                job_id,
                delivery_generation,
                outcome,
                priority,
            )
            return EnqueueResult(outcome=outcome, metadata=meta)
        except (RedisError, OSError) as exc:
            logger.error(
                "Failed to schedule job %s (gen=%d) in Redis: %s",
                job_id,
                delivery_generation,
                exc,
            )
            raise SchedulingQueueError(
                job_id=job_id,
                message=f"Job {job_id} was saved but failed to schedule in Redis",
            ) from exc

    async def promote_due_jobs(self, batch_size: int = 50) -> int:
        """Promote due delayed jobs into the ready queue in bounded batches."""
        total_promoted = 0
        while True:
            promoted = int(
                await self._promote_script(
                    keys=[
                        self.delayed_key,
                        self.ready_key,
                        self.sequence_key,
                        self.membership_key,
                    ],
                    args=[str(batch_size)],
                )
            )
            total_promoted += promoted
            if promoted < batch_size:
                break
        if total_promoted > 0:
            logger.info("Promoted %d due delayed job(s) to ready queue", total_promoted)
        return total_promoted

    async def dispatch_ready_jobs(self, batch_size: int = 50, max_backlog: int = 9) -> int:
        """Dispatch highest-priority ready jobs to Redis Streams within backlog capacity."""
        res = await self._dispatch_script(
            keys=[
                self.ready_key,
                self.stream_name,
                self.membership_key,
                self.dispatched_key,
            ],
            args=[str(batch_size), str(max_backlog), self.group_name],
        )
        status_tag = str(res[0])
        if status_tag == "ERR_LAG":
            reason = str(res[1]) if len(res) > 1 else "unknown"
            raise LagUnavailableError(reason)
        dispatched = int(res[1])
        if dispatched > 0:
            logger.info("Dispatched %d ready job(s) to stream '%s'", dispatched, self.stream_name)
        return dispatched

    async def clear_dispatch_marker(self, job_id: uuid.UUID, delivery_generation: int) -> None:
        """Remove the generation-specific dispatch marker after safe resolution."""
        await self.redis.hdel(
            self.dispatched_key,
            make_delivery_key(job_id, delivery_generation),
        )
