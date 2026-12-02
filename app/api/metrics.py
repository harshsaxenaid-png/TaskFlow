import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_db
from app.services.metrics_service import (
    collect_system_metrics,
    get_job_diagnostics,
    get_queues_preview,
)
from task_queue.redis_client import get_redis_client

router = APIRouter(prefix="/metrics", tags=["metrics"])


@router.get(
    "",
    summary="Get aggregated system, queue, capacity, latency, and reliability metrics",
)
async def get_metrics(
    db: AsyncSession = Depends(get_db),
    redis_client: Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    return await collect_system_metrics(db, redis_client)


@router.get(
    "/queues/preview",
    summary="Get bounded preview of ready, delayed, and pending retry queues",
)
async def get_queue_preview(
    limit: int = Query(default=20, ge=1, le=50),
    db: AsyncSession = Depends(get_db),
    redis_client: Redis = Depends(get_redis_client),
) -> dict[str, Any]:
    return await get_queues_preview(db, redis_client, limit=limit)


@router.get(
    "/jobs/{job_id}",
    summary="Get read-only execution diagnostics for a single job",
)
async def get_single_job_diagnostics(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> dict[str, Any]:
    diagnostics = await get_job_diagnostics(db, job_id)
    if diagnostics is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    return diagnostics

