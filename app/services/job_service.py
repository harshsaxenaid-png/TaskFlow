import logging
import uuid

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.job import Job, JobStatus
from app.schemas.job import JobCreate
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
        """Create a new job or return an existing idempotent job.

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

        if idempotency_key is None:
            job = Job(
                task_type=job_in.task_type,
                payload=job_in.payload,
                priority=job_in.priority,
                scheduled_at=job_in.scheduled_at,
                max_attempts=max_attempts,
                execution_timeout_seconds=execution_timeout_seconds,
                status=JobStatus.PENDING,
            )
            db.add(job)
            await db.commit()
            await db.refresh(job)

            await publish_job(
                redis_client,
                job.id,
                priority=job.priority,
                scheduled_at=job.scheduled_at,
                delivery_generation=job.delivery_generation,
            )
            return job, False

        # Atomic PostgreSQL insertion using ON CONFLICT DO NOTHING
        new_id = uuid.uuid4()
        stmt = (
            pg_insert(Job)
            .values(
                id=new_id,
                task_type=job_in.task_type,
                payload=job_in.payload,
                priority=job_in.priority,
                scheduled_at=job_in.scheduled_at,
                max_attempts=max_attempts,
                execution_timeout_seconds=execution_timeout_seconds,
                status=JobStatus.PENDING,
                idempotency_key=idempotency_key,
                request_fingerprint=fingerprint,
            )
            .on_conflict_do_nothing(index_elements=["idempotency_key"])
            .returning(Job.id)
        )
        inserted_id = (await db.execute(stmt)).scalar_one_or_none()
        await db.commit()

        if inserted_id is not None:
            job = await JobService.get_job(db, inserted_id)
            assert job is not None
            await publish_job(
                redis_client,
                job.id,
                priority=job.priority,
                scheduled_at=job.scheduled_at,
                delivery_generation=job.delivery_generation,
            )
            return job, False

        # Conflict: read authoritative existing record under READ COMMITTED
        existing = (
            await db.execute(select(Job).where(Job.idempotency_key == idempotency_key))
        ).scalar_one_or_none()
        if existing is None:
            raise RuntimeError("Idempotency conflict detected but existing record not found")

        if not JobService._fingerprints_match(job_in, existing, fingerprint):
            raise IdempotencyConflictError(existing.id)

        # Replay of running or terminal job: return without re-enqueueing
        if existing.status != JobStatus.PENDING:
            return existing, True

        # Replay of pending job: ensure authoritative generation has a valid delivery path
        try:
            reconciler = Reconciler(redis_client=redis_client)
            has_path = await reconciler.has_valid_delivery_path(
                existing.id,
                existing.delivery_generation,
            )
            if not has_path:
                effective_sched = existing.next_attempt_at
                if existing.scheduled_at is not None and (
                    effective_sched is None or existing.scheduled_at > effective_sched
                ):
                    effective_sched = existing.scheduled_at
                await publish_job(
                    redis_client,
                    existing.id,
                    priority=existing.priority,
                    scheduled_at=effective_sched,
                    delivery_generation=existing.delivery_generation,
                )
        except JobQueueError:
            raise
        except (RedisError, OSError) as exc:
            logger.error(
                "Failed to verify/repair delivery path on idempotent replay for job %s: %s",
                existing.id,
                exc,
            )
            raise JobQueueError(
                job_id=existing.id,
                message=f"Job {existing.id} exists but its queue delivery could not be confirmed",
            ) from exc

        return existing, True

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
