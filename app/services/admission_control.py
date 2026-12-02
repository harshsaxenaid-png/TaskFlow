import logging
import uuid
from dataclasses import dataclass

from sqlalchemy import case, func, select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models.job import AdmissionControl, Job, JobStatus
from app.schemas.job import JobCreate

logger = logging.getLogger("taskflow.admission")


class QueueFullError(Exception):
    """Raised when outstanding jobs have reached MAX_OUTSTANDING_JOBS."""

    def __init__(
        self,
        max_outstanding_jobs: int,
        current_outstanding: int,
        retry_after_seconds: int,
    ) -> None:
        self.max_outstanding_jobs = max_outstanding_jobs
        self.current_outstanding = current_outstanding
        self.retry_after_seconds = retry_after_seconds
        super().__init__(
            f"Queue capacity full ({current_outstanding}/{max_outstanding_jobs} outstanding jobs)"
        )


class AdmissionTimeoutError(Exception):
    """Raised when acquiring the admission lock times out or fails."""


@dataclass(frozen=True)
class QueueCapacitySnapshot:
    """Authoritative PostgreSQL queue capacity snapshot for monitoring."""

    max_outstanding_jobs: int
    outstanding_jobs: int
    available_capacity: int
    pending_jobs: int
    running_jobs: int


async def get_queue_capacity_snapshot(db: AsyncSession) -> QueueCapacitySnapshot:
    """Return consistent pending/running/capacity counts from PostgreSQL."""
    settings = get_settings()
    row = (
        await db.execute(
            select(
                func.coalesce(
                    func.sum(case((Job.status == JobStatus.PENDING, 1), else_=0)),
                    0,
                ).label("pending_count"),
                func.coalesce(
                    func.sum(case((Job.status == JobStatus.RUNNING, 1), else_=0)),
                    0,
                ).label("running_count"),
            ).where(Job.status.in_((JobStatus.PENDING, JobStatus.RUNNING)))
        )
    ).one()

    pending = int(row.pending_count)
    running = int(row.running_count)
    outstanding = pending + running
    max_cap = settings.max_outstanding_jobs
    available = max(0, max_cap - outstanding)

    return QueueCapacitySnapshot(
        max_outstanding_jobs=max_cap,
        outstanding_jobs=outstanding,
        available_capacity=available,
        pending_jobs=pending,
        running_jobs=running,
    )


async def admit_new_job(
    db: AsyncSession,
    job_in: JobCreate,
    *,
    max_attempts: int,
    execution_timeout_seconds: float,
    idempotency_key: str | None,
    request_fingerprint: str | None,
    max_outstanding_jobs: int,
    lock_timeout_ms: int,
    retry_after_seconds: int,
) -> tuple[Job, bool]:
    """Atomically admit a new job under the PostgreSQL singleton lock.

    Returns (job, is_existing_idempotent_record).
    """
    # Fast-path for existing idempotency keys without taking the admission lock
    if idempotency_key is not None:
        existing = (
            await db.execute(select(Job).where(Job.idempotency_key == idempotency_key))
        ).scalar_one_or_none()
        if existing is not None:
            return existing, True

    try:
        # Ensure we start a clean transaction and set transaction-local lock timeout
        await db.execute(text(f"SET LOCAL lock_timeout = '{int(lock_timeout_ms)}ms'"))
        lock_row = (
            await db.execute(
                select(AdmissionControl.id)
                .where(AdmissionControl.id == 1)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if lock_row is None:
            await db.rollback()
            raise AdmissionTimeoutError("Admission control singleton row missing")

        # Recheck idempotency key inside the lock for concurrent first submissions
        if idempotency_key is not None:
            existing = (
                await db.execute(
                    select(Job).where(Job.idempotency_key == idempotency_key)
                )
            ).scalar_one_or_none()
            if existing is not None:
                db.expunge(existing)
                await db.rollback()
                return existing, True

        # Separate authoritative count query AFTER acquiring the lock (READ COMMITTED)
        outstanding = int(
            (
                await db.execute(
                    select(func.count())
                    .select_from(Job)
                    .where(Job.status.in_((JobStatus.PENDING, JobStatus.RUNNING)))
                )
            ).scalar_one()
        )

        if outstanding >= max_outstanding_jobs:
            await db.rollback()
            raise QueueFullError(
                max_outstanding_jobs=max_outstanding_jobs,
                current_outstanding=outstanding,
                retry_after_seconds=retry_after_seconds,
            )

        job = Job(
            id=uuid.uuid4(),
            task_type=job_in.task_type,
            payload=job_in.payload,
            priority=job_in.priority,
            scheduled_at=job_in.scheduled_at,
            max_attempts=max_attempts,
            execution_timeout_seconds=execution_timeout_seconds,
            status=JobStatus.PENDING,
            idempotency_key=idempotency_key,
            request_fingerprint=request_fingerprint,
        )
        db.add(job)
        await db.commit()
        await db.refresh(job)
        return job, False

    except (QueueFullError, AdmissionTimeoutError):
        raise
    except DBAPIError as exc:
        await db.rollback()
        logger.warning("Admission lock/transaction failed: %s", exc)
        raise AdmissionTimeoutError("Admission control lock timeout or database error") from exc

