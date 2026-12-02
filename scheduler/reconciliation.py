import json
import logging
import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from redis.asyncio import Redis
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.db.session import AsyncSessionLocal
from app.models.job import Job, JobStatus
from monitoring.telemetry import increment_reliability_counter
from scheduler.scheduling_queue import SchedulingQueue, make_delivery_key
from task_queue.dead_letter import DeadLetterQueue
from task_queue.redis_client import ensure_consumer_group
from workers.recovery import publish_dlq_and_mark, recover_expired_lease

logger = logging.getLogger("taskflow.reconciliation")

REMOVE_STALE_MEMBERSHIP_LUA = """
local membership_key = KEYS[1]
local delivery_key = ARGV[1]
local expected_raw = ARGV[2]

local current = redis.call("HGET", membership_key, delivery_key)
if current == expected_raw then
    redis.call("HDEL", membership_key, delivery_key)
    return 1
end
return 0
"""

REMOVE_STALE_MARKER_LUA = """
local dispatched_key = KEYS[1]
local delivery_key = ARGV[1]
local expected_stream_id = ARGV[2]

local current = redis.call("HGET", dispatched_key, delivery_key)
if current then
    local ok, decoded = pcall(cjson.decode, current)
    if ok and decoded and decoded.stream_id == expected_stream_id then
        redis.call("HDEL", dispatched_key, delivery_key)
        return 1
    end
end
return 0
"""


def parse_stream_id(stream_id: str) -> tuple[int, int]:
    """Parse a Redis stream ID '<ms>-<seq>' into a comparable integer tuple."""
    parts = stream_id.split("-", 1)
    ms = int(parts[0])
    seq = int(parts[1]) if len(parts) > 1 else 0
    return (ms, seq)


@dataclass
class ReconciliationStats:
    pending_repaired: int = 0
    expired_recovered: int = 0
    dlq_repaired: int = 0
    errors: int = 0


class Reconciler:
    """Bounded, fair, keyset-paginated PostgreSQL-to-Redis reconciler."""

    def __init__(
        self,
        redis_client: Redis,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        scheduling_queue: SchedulingQueue | None = None,
        dlq: DeadLetterQueue | None = None,
        batch_size: int | None = None,
        lease_seconds: float | None = None,
        retry_base_delay: float | None = None,
        retry_max_delay: float | None = None,
        rng: Callable[[float, float], float] = random.uniform,
        recover_legacy_leaseless: bool = False,
    ) -> None:
        settings = get_settings()
        self.redis = redis_client
        self.session_factory = session_factory
        self.scheduling_queue = scheduling_queue or SchedulingQueue(redis_client=redis_client)
        self.dlq = dlq or DeadLetterQueue(redis_client=redis_client)
        self.batch_size = (
            batch_size if batch_size is not None else settings.reconciliation_batch_size
        )
        self.lease_seconds = (
            lease_seconds if lease_seconds is not None else settings.worker_lease_seconds
        )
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
        self._rng = rng
        self.recover_legacy_leaseless = recover_legacy_leaseless

        self._remove_stale_membership = self.redis.register_script(
            REMOVE_STALE_MEMBERSHIP_LUA
        )
        self._remove_stale_marker = self.redis.register_script(REMOVE_STALE_MARKER_LUA)

        self._pending_cursor: tuple[datetime, uuid.UUID] | None = None
        self._running_cursor: tuple[datetime, uuid.UUID] | None = None
        self._failed_cursor: tuple[datetime, uuid.UUID] | None = None

    @staticmethod
    def _keyset_filter(cursor: tuple[datetime, uuid.UUID] | None):
        if cursor is None:
            return None
        last_created, last_id = cursor
        return or_(
            Job.created_at > last_created,
            and_(Job.created_at == last_created, Job.id > last_id),
        )

    async def _is_stream_entry_deliverable(
        self,
        stream_id: str,
        job_id: uuid.UUID,
        generation: int,
    ) -> bool:
        """Verify stream entry exists, matches job/gen, and is unread or in group PEL."""
        entries = await self.redis.xrange(
            self.scheduling_queue.stream_name,
            min=stream_id,
            max=stream_id,
            count=1,
        )
        if not entries:
            return False

        _eid, fields = entries[0]
        if fields.get("job_id") != str(job_id):
            return False
        msg_gen = int(fields.get("delivery_generation", "0"))
        if msg_gen != generation:
            return False

        await ensure_consumer_group(
            self.redis,
            self.scheduling_queue.stream_name,
            self.scheduling_queue.group_name,
        )
        groups = await self.redis.xinfo_groups(self.scheduling_queue.stream_name)
        last_delivered_id = "0-0"
        for grp in groups:
            if grp.get("name") == self.scheduling_queue.group_name:
                last_delivered_id = str(grp.get("last-delivered-id") or "0-0")
                break

        if parse_stream_id(stream_id) > parse_stream_id(last_delivered_id):
            return True

        pending = await self.redis.xpending_range(
            self.scheduling_queue.stream_name,
            self.scheduling_queue.group_name,
            min=stream_id,
            max=stream_id,
            count=1,
        )
        return len(pending) > 0

    async def has_valid_delivery_path(self, job_id: uuid.UUID, generation: int) -> bool:
        """Check whether (job_id, generation) has a valid ready, delayed, or live stream path."""
        delivery_key = make_delivery_key(job_id, generation)

        # 1. Check membership + backing sorted set
        meta_raw = await self.redis.hget(self.scheduling_queue.membership_key, delivery_key)
        used_key = delivery_key
        if meta_raw is None and generation == 0:
            meta_raw = await self.redis.hget(self.scheduling_queue.membership_key, str(job_id))
            used_key = str(job_id)

        if meta_raw is not None:
            valid_membership = False
            try:
                meta = json.loads(meta_raw)
                loc = meta.get("location")
                member = meta.get("member")
                meta_gen = int(meta.get("delivery_generation", 0))
                if meta_gen == generation and member:
                    if loc == "ready":
                        valid_membership = (
                            await self.redis.zscore(self.scheduling_queue.ready_key, member)
                            is not None
                        )
                    elif loc == "delayed":
                        valid_membership = (
                            await self.redis.zscore(self.scheduling_queue.delayed_key, member)
                            is not None
                        )
            except Exception:
                valid_membership = False

            if valid_membership:
                return True

            # Stale membership entry without matching sorted-set entry -> clean up atomically
            await self._remove_stale_membership(
                keys=[self.scheduling_queue.membership_key],
                args=[used_key, meta_raw],
            )

        # 2. Check dispatch marker + live stream entry
        marker_raw = await self.redis.hget(self.scheduling_queue.dispatched_key, delivery_key)
        if marker_raw is not None:
            stream_id: str | None = None
            try:
                marker = json.loads(marker_raw)
                stream_id = marker.get("stream_id")
                marker_gen = int(marker.get("delivery_generation", 0))
                if (
                    stream_id
                    and marker_gen == generation
                    and await self._is_stream_entry_deliverable(stream_id, job_id, generation)
                ):
                    return True
            except Exception:
                pass

            if stream_id:
                await self._remove_stale_marker(
                    keys=[self.scheduling_queue.dispatched_key],
                    args=[delivery_key, stream_id],
                )
            else:
                await self.redis.hdel(self.scheduling_queue.dispatched_key, delivery_key)

        return False

    async def reconcile_pending_batch(self) -> tuple[int, int]:
        """Reconcile one bounded batch of pending jobs. Returns (repaired, errors)."""
        async with self.session_factory() as session:
            stmt = select(Job).where(
                Job.status == JobStatus.PENDING,
                Job.attempt_count < Job.max_attempts,
            )
            kf = self._keyset_filter(self._pending_cursor)
            if kf is not None:
                stmt = stmt.where(kf)
            stmt = stmt.order_by(Job.created_at.asc(), Job.id.asc()).limit(self.batch_size)
            jobs = list((await session.execute(stmt)).scalars().all())

        if not jobs:
            self._pending_cursor = None
            return 0, 0

        self._pending_cursor = (
            (jobs[-1].created_at, jobs[-1].id) if len(jobs) == self.batch_size else None
        )

        repaired = 0
        errors = 0
        for job in jobs:
            try:
                if await self.has_valid_delivery_path(job.id, job.delivery_generation):
                    continue

                # Revalidate authoritative DB state before repairing Redis
                async with self.session_factory() as session:
                    fresh = (
                        await session.execute(select(Job).where(Job.id == job.id))
                    ).scalar_one_or_none()
                    if (
                        fresh is None
                        or fresh.status != JobStatus.PENDING
                        or fresh.delivery_generation != job.delivery_generation
                        or fresh.attempt_count >= fresh.max_attempts
                    ):
                        continue

                    effective_sched = fresh.next_attempt_at
                    if fresh.scheduled_at is not None and (
                        effective_sched is None or fresh.scheduled_at > effective_sched
                    ):
                        effective_sched = fresh.scheduled_at

                    priority = fresh.priority
                    generation = fresh.delivery_generation

                res = await self.scheduling_queue.enqueue(
                    job_id=job.id,
                    priority=priority,
                    scheduled_at=effective_sched,
                    delivery_generation=generation,
                )
                if res.outcome in ("ready", "delayed"):
                    repaired += 1
                    logger.info(
                        "Reconciled missing delivery path for pending job_id=%s gen=%d outcome=%s",
                        job.id,
                        generation,
                        res.outcome,
                    )
            except Exception:
                errors += 1
                logger.exception("Error reconciling pending job_id=%s", job.id)

        return repaired, errors

    async def reconcile_expired_running_batch(self) -> tuple[int, int]:
        """Recover one bounded batch of expired-lease running jobs."""
        async with self.session_factory() as session:
            db_now = func.clock_timestamp()
            stmt = select(
                Job.id,
                Job.created_at,
                Job.delivery_generation,
                Job.lease_owner,
                Job.lease_expires_at,
                Job.fencing_token,
                Job.updated_at,
                db_now.label("db_now"),
            ).where(Job.status == JobStatus.RUNNING)
            kf = self._keyset_filter(self._running_cursor)
            if kf is not None:
                stmt = stmt.where(kf)
            stmt = stmt.order_by(Job.created_at.asc(), Job.id.asc()).limit(self.batch_size)
            rows = (await session.execute(stmt)).all()

        if not rows:
            self._running_cursor = None
            return 0, 0

        self._running_cursor = (
            (rows[-1].created_at, rows[-1].id) if len(rows) == self.batch_size else None
        )

        recovered = 0
        errors = 0
        for row in rows:
            try:
                is_expired = (
                    row.lease_expires_at is not None and row.lease_expires_at <= row.db_now
                )
                is_legacy_abandoned = (
                    self.recover_legacy_leaseless
                    and row.lease_owner is None
                    and row.lease_expires_at is None
                    and row.fencing_token == 0
                )
                if not is_expired and not is_legacy_abandoned:
                    continue

                outcome = await recover_expired_lease(
                    session_factory=self.session_factory,
                    redis_client=self.redis,
                    scheduling_queue=self.scheduling_queue,
                    dlq=self.dlq,
                    job_id=row.id,
                    observed_generation=row.delivery_generation,
                    observed_lease_owner=row.lease_owner,
                    observed_fencing_token=row.fencing_token,
                    retry_base_delay=self.retry_base_delay,
                    retry_max_delay=self.retry_max_delay,
                    rng=self._rng,
                    reason=(
                        "Legacy running job without lease recovered"
                        if is_legacy_abandoned
                        else "Execution lease expired"
                    ),
                    allow_legacy_leaseless=is_legacy_abandoned,
                )
                if outcome in (
                    "recovered_to_retry",
                    "retry_committed_enqueue_failed",
                    "recovered_to_dlq",
                ):
                    recovered += 1
            except Exception:
                errors += 1
                logger.exception("Error reconciling running job_id=%s", row.id)

        return recovered, errors

    async def reconcile_failed_dlq_batch(self) -> tuple[int, int]:
        """Repair one bounded batch of Phase 5B+ failed jobs missing valid DLQ entries."""
        async with self.session_factory() as session:
            stmt = select(Job).where(Job.status == JobStatus.FAILED)
            kf = self._keyset_filter(self._failed_cursor)
            if kf is not None:
                stmt = stmt.where(kf)
            stmt = stmt.order_by(Job.created_at.asc(), Job.id.asc()).limit(self.batch_size)
            jobs = list((await session.execute(stmt)).scalars().all())

        if not jobs:
            self._failed_cursor = None
            return 0, 0

        self._failed_cursor = (
            (jobs[-1].created_at, jobs[-1].id) if len(jobs) == self.batch_size else None
        )

        repaired = 0
        errors = 0
        for job in jobs:
            # Skip historical pre-5B failed jobs without inventing DLQ metadata
            if job.attempt_count == 0 and job.last_error is None:
                continue

            try:
                delivery_key = make_delivery_key(job.id, job.delivery_generation)
                dlq_id = await self.redis.hget(self.dlq.dlq_published_key, delivery_key)
                stream_ok = False
                if dlq_id:
                    found = await self.redis.xrange(
                        self.dlq.dlq_stream_name,
                        min=dlq_id,
                        max=dlq_id,
                        count=1,
                    )
                    stream_ok = len(found) > 0

                if job.dead_lettered_at is not None and stream_ok:
                    continue

                if dlq_id and not stream_ok:
                    # Redis lost the DLQ stream entry -> remove stale reference before republishing
                    await self.redis.hdel(self.dlq.dlq_published_key, delivery_key)

                if job.dead_lettered_at is None:
                    ok = await publish_dlq_and_mark(
                        session_factory=self.session_factory,
                        dlq=self.dlq,
                        job_id=job.id,
                        delivery_generation=job.delivery_generation,
                        task_type=job.task_type,
                        final_error=job.error or job.last_error or "Unknown terminal failure",
                        attempt_count=job.attempt_count,
                        failed_at=job.completed_at or datetime.now(timezone.utc),
                        failure_category="reconciled_terminal",
                    )
                    if ok:
                        repaired += 1
                else:
                    # dead_lettered_at already set in PG, but Redis DLQ entry was lost
                    await self.dlq.publish(
                        job_id=job.id,
                        delivery_generation=job.delivery_generation,
                        task_type=job.task_type,
                        final_error=job.error or job.last_error or "Unknown terminal failure",
                        attempt_count=job.attempt_count,
                        failed_at=(job.completed_at or datetime.now(timezone.utc)).isoformat(),
                        failure_category="reconciled_dlq_repair",
                    )
                    repaired += 1
            except Exception:
                errors += 1
                logger.exception("Error reconciling DLQ for failed job_id=%s", job.id)

        return repaired, errors

    async def reconcile_once(self) -> ReconciliationStats:
        """Run one bounded reconciliation pass across all categories."""
        stats = ReconciliationStats()
        # Recover expired leases first so newly retried jobs can also have paths checked
        exp_rec, exp_err = await self.reconcile_expired_running_batch()
        stats.expired_recovered = exp_rec
        stats.errors += exp_err

        pend_rep, pend_err = await self.reconcile_pending_batch()
        stats.pending_repaired = pend_rep
        stats.errors += pend_err

        dlq_rep, dlq_err = await self.reconcile_failed_dlq_batch()
        stats.dlq_repaired = dlq_rep
        stats.errors += dlq_err

        if stats.expired_recovered > 0:
            await increment_reliability_counter(
                self.redis, "expired_lease_recoveries", stats.expired_recovered
            )
        repairs = stats.pending_repaired + stats.dlq_repaired
        if repairs > 0:
            await increment_reliability_counter(
                self.redis, "reconciliation_repairs", repairs
            )

        if stats.pending_repaired or stats.expired_recovered or stats.dlq_repaired:
            logger.info(
                "Reconciliation pass: expired_recovered=%d pending_repaired=%d dlq_repaired=%d errors=%d",
                stats.expired_recovered,
                stats.pending_repaired,
                stats.dlq_repaired,
                stats.errors,
            )
        return stats

