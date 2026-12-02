import logging
import uuid

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from app.schemas.job import JobCreate
from app.services.admission_control import admit_new_job
from app.services.idempotency import compute_request_fingerprint
from scheduler.reconciliation import Reconciler
from task_queue.producer import JobQueueError, publish_job

logger = logging.getLogger("taskflow.job_service")


class IdempotencyConflictError(Exception):
    """Raised when an Idempotency-Key is reused with a different request."""

    def __init__(self, job_id: uuid.UUID) -> None:
        self.job_id = job_id
        super().__init__("Idempotency-Key conflict: request does not match existing job")


class JobService:
    """Business logic for creating and querying jobs."""

    @staticmethod
    def _fingerprints_match(job_in: JobCreate, existing: Job, current_fp: str) -> bool:
        if existing.request_fingerprint is None:
            return False
        if existing.request_fingerprint == current_fp:
            return True

        # Allow legitimate replay if server defaults changed for omitted optional fields.
        if job_in.max_attempts is None or job_in.execution_timeout_seconds is None:
            replay_fp = compute_request_fingerprint(
                task_type=job_in.task_type,
                payload=job_in.payload,
                priority=job_in.priority,
                scheduled_at=job_in.scheduled_at,
                max_attempts=(
                    job_in.max_attempts
                    if job_in.max_attempts is not None
                    else existing.max_attempts
                ),
                execution_timeout_seconds=(
                    job_in.execution_timeout_seconds
                    if job_in.execution_timeout_seconds is not None
                    else existing.execution_timeout_seconds
                ),
            )
            return existing.request_fingerprint == replay_fp
        return False

    @staticmethod
    async def create_job(
        db: AsyncSession,
        job_in: JobCreate,
        redis_client: Redis,
        idempotency_key: str | None = None,
    ) -> tuple[Job, bool]:
        """Create a new job (with admission control) or return an existing idempotent job.

        Returns (job, is_replay).
        """
        settings = get_settings()
        max_attempts = (
            job_in.max_attempts
            if job_in.max_attempts is not None
            else settings.default_max_attempts
        )
        execution_timeout_seconds = (
            job_in.execution_timeout_seconds
            if job_in.execution_timeout_seconds is not None
            else settings.default_execution_timeout_seconds
        )

        # Always compute canonical fingerprint to validate finite JSON numerics.
        fingerprint = compute_request_fingerprint(
            task_type=job_in.task_type,
            payload=job_in.payload,
            priority=job_in.priority,
            scheduled_at=job_in.scheduled_at,
            max_attempts=max_attempts,
            execution_timeout_seconds=execution_timeout_seconds,
        )

        job, is_existing = await admit_new_job(
            db,
            job_in,
            max_attempts=max_attempts,
            execution_timeout_seconds=execution_timeout_seconds,
            idempotency_key=idempotency_key,
            request_fingerprint=fingerprint if idempotency_key is not None else None,
            max_outstanding_jobs=settings.max_outstanding_jobs,
            lock_timeout_ms=settings.admission_lock_timeout_ms,
            retry_after_seconds=settings.queue_full_retry_after_seconds,
        )

        if not is_existing:
            await publish_job(
                redis_client,
                job.id,
                priority=job.priority,
                scheduled_at=job.scheduled_at,
                delivery_generation=job.delivery_generation,
            )
            return job, False

        # Existing idempotent record
        if not JobService._fingerprints_match(job_in, job, fingerprint):
            raise IdempotencyConflictError(job.id)

        if job.status != JobStatus.PENDING:
            return job, True

        try:
            reconciler = Reconciler(redis_client=redis_client)
            has_path = await reconciler.has_valid_delivery_path(
                job.id,
                job.delivery_generation,
            )
            if not has_path:
                effective_sched = job.next_attempt_at
                if job.scheduled_at is not None and (
                    effective_sched is None or job.scheduled_at > effective_sched
                ):
                    effective_sched = job.scheduled_at
                await publish_job(
                    redis_client,
                    job.id,
                    priority=job.priority,
                    scheduled_at=effective_sched,
                    delivery_generation=job.delivery_generation,
                )
        except JobQueueError:
            raise
        except (RedisError, OSError) as exc:
            logger.error(
                "Failed to verify/repair delivery path on idempotent replay for job %s: %s",
                job.id,
                exc,
            )
            raise JobQueueError(
                job_id=job.id,
                message=f"Job {job.id} exists but its queue delivery could not be confirmed",
            ) from exc

        return job, True

    @staticmethod
    async def get_job(db: AsyncSession, job_id: uuid.UUID) -> Job | None:
        result = await db.execute(select(Job).where(Job.id == job_id))
        return result.scalar_one_or_none()

    @staticmethod
    async def list_jobs(
        db: AsyncSession,
        status: JobStatus | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[Job], int]:
        filters = []
        if status is not None:
            filters.append(Job.status == status)

        count_stmt = select(func.count()).select_from(Job).where(*filters)
        total_result = await db.execute(count_stmt)
        total = total_result.scalar_one()

        stmt = (
            select(Job)
            .where(*filters)
            .order_by(Job.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        result = await db.execute(stmt)
        jobs = list(result.scalars().all())
        return jobs, total

    @staticmethod
    async def list_dlq_jobs(
        db: AsyncSession,
        limit: int = 20,
        offset: int = 0,
    ) -> tuple[list[Job], int]:
        count_stmt = (
            select(func.count()).select_from(Job).where(Job.status == JobStatus.FAILED)
        )
        total = (await db.execute(count_stmt)).scalar_one()

        stmt = (
            select(Job)
            .where(Job.status == JobStatus.FAILED)
            .order_by(Job.completed_at.desc().nullslast(), Job.created_at.desc())
            .limit(limit)
            .offset(offset)
        )
        jobs = list((await db.execute(stmt)).scalars().all())
        return jobs, total
