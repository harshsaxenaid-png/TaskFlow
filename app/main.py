import asyncio
import contextlib
import logging
import os
import socket
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request, status
from fastapi.responses import JSONResponse
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.jobs import router as jobs_router
from app.api.metrics import router as metrics_router
from app.core.config import get_settings
from app.db.session import engine, get_db
from monitoring.telemetry import (
    ApiLatencyMiddleware,
    record_service_heartbeat,
    remove_service_heartbeat,
)
from rate_limiter.middleware import RateLimitMiddleware
from task_queue.redis_client import close_redis_client, get_redis_client

settings = get_settings()

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("taskflow")
INSTANCE_ID = f"{socket.gethostname()}-{os.getpid()}"


class InstanceHeaderMiddleware:
    """Attach X-Instance-ID to HTTP responses for replica verification."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_instance_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["X-Instance-ID"] = INSTANCE_ID
            await send(message)

        await self.app(scope, receive, send_with_instance_id)


async def _api_heartbeat_loop(stop_event: asyncio.Event) -> None:
    interval = settings.monitoring_heartbeat_interval_seconds
    ttl = settings.monitoring_heartbeat_ttl_seconds
    while not stop_event.is_set():
        try:
            redis_client = await get_redis_client()
            await record_service_heartbeat(
                redis_client=redis_client,
                service_type="api",
                instance_id=INSTANCE_ID,
                ttl_seconds=ttl,
            )
        except Exception:
            logger.debug("API heartbeat loop iteration failed", exc_info=True)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except TimeoutError:
            continue


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting %s (%s)", settings.app_name, settings.app_env)
    redis_client = await get_redis_client()
    stop_event = asyncio.Event()
    hb_task = asyncio.create_task(_api_heartbeat_loop(stop_event))
    yield
    stop_event.set()
    hb_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await hb_task
    await remove_service_heartbeat(redis_client, "api", INSTANCE_ID)
    await close_redis_client()
    await engine.dispose()
    logger.info("Shutting down %s", settings.app_name)


app = FastAPI(
    title=settings.app_name,
    description="Distributed task processing engine with advanced API rate limiting.",
    version="0.2.0",
    lifespan=lifespan,
)
app.add_middleware(RateLimitMiddleware)
app.add_middleware(InstanceHeaderMiddleware)
app.add_middleware(ApiLatencyMiddleware, instance_id=INSTANCE_ID)


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error on %s %s", request.method, request.url.path)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )


app.include_router(jobs_router, prefix="/api/v1")
app.include_router(metrics_router, prefix="/api/v1")


@app.get("/health", tags=["health"], summary="Check application, database, and Redis health")
async def health_check(
    db: AsyncSession = Depends(get_db),
    redis_client: Redis = Depends(get_redis_client),
) -> JSONResponse:
    db_status = "connected"
    redis_status = "connected"

    try:
        await db.execute(text("SELECT 1"))
    except Exception:
        logger.exception("Database health check failed")
        db_status = "disconnected"

    try:
        await redis_client.ping()
    except Exception:
        logger.exception("Redis health check failed")
        redis_status = "disconnected"

    is_healthy = db_status == "connected" and redis_status == "connected"
    return JSONResponse(
        status_code=status.HTTP_200_OK if is_healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
        content={
            "status": "healthy" if is_healthy else "unhealthy",
            "database": db_status,
            "redis": redis_status,
        },
    )
