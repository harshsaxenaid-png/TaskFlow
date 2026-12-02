import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_db
from app.models.job import JobStatus
from app.schemas.job import (
    DlqJobResponse,
    DlqListResponse,
    JobCreate,
    JobCreateResponse,
    JobListResponse,
    JobResponse,
    JobStatusResponse,
)
from app.services.admission_control import AdmissionTimeoutError, QueueFullError
from app.services.idempotency import InvalidIdempotencyKeyError, validate_idempotency_key
from app.services.job_service import IdempotencyConflictError, JobService
from monitoring.telemetry import increment_api_outcome
from task_queue.producer import JobQueueError
from task_queue.redis_client import get_redis_client

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post(
    "",
    response_model=JobCreateResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Submit a new job",
    responses={
        200: {"description": "Idempotent replay of an existing job"},
        201: {"description": "New job created and scheduled"},
        409: {"description": "Idempotency-Key reused with a conflicting request"},
        422: {"description": "Invalid request payload or Idempotency-Key header"},
        503: {"description": "Job persisted in PostgreSQL but Redis scheduling failed"},
    },
)
async def create_job(
    job_in: JobCreate,
    request: Request,
    idempotency_key_doc: str | None = Header(
        default=None,
        alias="Idempotency-Key",
        description="Optional client-provided idempotency key (max 255 chars, case-sensitive).",
    ),
    db: AsyncSession = Depends(get_db),
    redis_client: Redis = Depends(get_redis_client),
) -> JobCreateResponse | JSONResponse:
    _ = idempotency_key_doc  # Documented in Swagger; inspect raw header list for duplicates.
    try:
        idempotency_key = validate_idempotency_key(request.headers.getlist("Idempotency-Key"))
    except InvalidIdempotencyKeyError as exc:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"detail": str(exc)},
        )

    try:
        job, is_replay = await JobService.create_job(
            db,
            job_in,
            redis_client,
            idempotency_key=idempotency_key,
        )
    except ValueError as exc:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            content={"detail": str(exc)},
        )
    except IdempotencyConflictError as exc:
        return JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={"detail": str(exc)},
        )
    except QueueFullError as exc:
        await increment_api_outcome(redis_client, "queue_full_rejections")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "code": "queue_full",
                "detail": str(exc),
                "max_outstanding_jobs": exc.max_outstanding_jobs,
                "outstanding_jobs": exc.current_outstanding,
            },
            headers={
                "Retry-After": str(exc.retry_after_seconds),
                "Cache-Control": "no-store",
            },
        )
    except AdmissionTimeoutError as exc:
        await increment_api_outcome(redis_client, "admission_unavailable_responses")
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"code": "admission_unavailable", "detail": str(exc)},
            headers={"Cache-Control": "no-store"},
        )
    except JobQueueError as exc:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": str(exc), "job_id": str(exc.job_id)},
        )

    if is_replay:
        return JSONResponse(
            status_code=status.HTTP_200_OK,
            content=JobCreateResponse.model_validate(job).model_dump(mode="json"),
            headers={"Idempotency-Replayed": "true"},
        )
    return JobCreateResponse.model_validate(job)


@router.get(
    "",
    response_model=JobListResponse,
    summary="List jobs",
)
async def list_jobs(
    status_filter: JobStatus | None = Query(default=None, alias="status"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> JobListResponse:
    jobs, total = await JobService.list_jobs(
        db,
        status=status_filter,
        limit=limit,
        offset=offset,
    )
    return JobListResponse(
        items=[JobResponse.model_validate(job) for job in jobs],
        total=total,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/dlq",
    response_model=DlqListResponse,
    summary="List terminally failed and dead-lettered jobs",
)
async def list_dlq_jobs(
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> DlqListResponse:
    jobs, total = await JobService.list_dlq_jobs(db, limit=limit, offset=offset)
    items = [
        DlqJobResponse(
            id=job.id,
            task_type=job.task_type,
            status=job.status,
            attempt_count=job.attempt_count,
            max_attempts=job.max_attempts,
            error=job.error,
            last_error=job.last_error,
            completed_at=job.completed_at,
            dead_lettered_at=job.dead_lettered_at,
            dlq_status="published" if job.dead_lettered_at is not None else "pending_publication",
        )
        for job in jobs
    ]
    return DlqListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get(
    "/{job_id}",
    response_model=JobResponse,
    summary="Get job details",
)
async def get_job(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> JobResponse:
    job = await JobService.get_job(db, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    return JobResponse.model_validate(job)


@router.get(
    "/{job_id}/status",
    response_model=JobStatusResponse,
    summary="Get job status",
)
async def get_job_status(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> JobStatusResponse:
    job = await JobService.get_job(db, job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    return JobStatusResponse.model_validate(job)
