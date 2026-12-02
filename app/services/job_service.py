import uuid

from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.job import Job, JobStatus
from app.schemas.job import JobCreate
from task_queue.producer import publish_job


class JobService:
    """Business logic for creating and querying jobs."""

    @staticmethod
    async def create_job(
        db: AsyncSession,
        job_in: JobCreate,
        redis_client: Redis,
    ) -> Job:
        job = Job(
            task_type=job_in.task_type,
            payload=job_in.payload,
            priority=job_in.priority,
            scheduled_at=job_in.scheduled_at,
            status=JobStatus.PENDING,
        )
        db.add(job)
        await db.commit()
        await db.refresh(job)

        # Schedule only after PostgreSQL commit succeeds.
        await publish_job(
            redis_client,
            job.id,
            priority=job.priority,
            scheduled_at=job.scheduled_at,
            delivery_generation=job.delivery_generation,
        )
        return job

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
