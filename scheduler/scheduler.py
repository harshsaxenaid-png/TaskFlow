import asyncio
import logging
import os
import signal
import socket
import time

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.db.session import engine
from monitoring.telemetry import record_service_heartbeat, remove_service_heartbeat
from scheduler.reconciliation import Reconciler
from scheduler.scheduling_queue import LagUnavailableError, SchedulingQueue
from task_queue.redis_client import create_redis_client, ensure_consumer_group

settings = get_settings()

logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("taskflow.scheduler")


class Scheduler:
    """Asynchronous priority/delayed job scheduler with periodic reconciliation."""

    def __init__(
        self,
        redis_client: Redis,
        queue: SchedulingQueue | None = None,
        reconciler: Reconciler | None = None,
        stream_name: str | None = None,
        group_name: str | None = None,
        poll_interval_ms: int | None = None,
        batch_size: int | None = None,
        max_stream_backlog: int | None = None,
        reconciliation_interval_seconds: float | None = None,
        lag_warn_interval_seconds: float = 5.0,
    ) -> None:
        self.redis = redis_client
        self.stream_name = stream_name or settings.redis_stream_name
        self.group_name = group_name or settings.redis_consumer_group
        self.queue = queue or SchedulingQueue(
            redis_client=redis_client,
            stream_name=self.stream_name,
            group_name=self.group_name,
        )
        self.reconciler = reconciler or Reconciler(
            redis_client=redis_client,
            scheduling_queue=self.queue,
        )
        self.poll_interval_ms = (
            poll_interval_ms if poll_interval_ms is not None else settings.scheduler_poll_interval_ms
        )
        self.batch_size = batch_size if batch_size is not None else settings.scheduler_batch_size
        self.max_stream_backlog = (
            max_stream_backlog
            if max_stream_backlog is not None
            else settings.scheduler_max_stream_backlog
        )
        self.reconciliation_interval_seconds = (
            reconciliation_interval_seconds
            if reconciliation_interval_seconds is not None
            else settings.reconciliation_interval_seconds
        )
        self.lag_warn_interval_seconds = lag_warn_interval_seconds

        self._lag_unavailable_since: float | None = None
        self._last_lag_warn_at: float = 0.0
        self._last_reconciliation_at: float = 0.0

    def _handle_lag_unavailable(self, reason: str) -> None:
        now = time.monotonic()
        if self._lag_unavailable_since is None:
            self._lag_unavailable_since = now

        if now - self._last_lag_warn_at >= self.lag_warn_interval_seconds:
            self._last_lag_warn_at = now
            elapsed = now - self._lag_unavailable_since
            if elapsed >= 15.0:
                logger.error(
                    "Persistent consumer-group lag unavailability (%.1fs) on stream='%s' group='%s' reason='%s'. "
                    "Dispatch suspended; operator investigation recommended (XINFO GROUPS / XINFO STREAM).",
                    elapsed,
                    self.stream_name,
                    self.group_name,
                    reason,
                )
            else:
                logger.warning(
                    "Consumer-group lag unavailable on stream='%s' group='%s' reason='%s'; "
                    "suspending stream dispatch while continuing delayed-job promotion.",
                    self.stream_name,
                    self.group_name,
                    reason,
                )

    def _clear_lag_unavailable(self) -> None:
        if self._lag_unavailable_since is not None:
            elapsed = time.monotonic() - self._lag_unavailable_since
            logger.info(
                "Consumer-group lag recovered on stream='%s' group='%s' after %.2fs; resuming dispatch.",
                self.stream_name,
                self.group_name,
                elapsed,
            )
            self._lag_unavailable_since = None
            self._last_lag_warn_at = 0.0

    async def run_cycle(self) -> tuple[int, int]:
        """Execute one promote + dispatch cycle. Returns (promoted, dispatched)."""
        promoted = await self.queue.promote_due_jobs(batch_size=self.batch_size)
        try:
            dispatched = await self.queue.dispatch_ready_jobs(
                batch_size=self.batch_size,
                max_backlog=self.max_stream_backlog,
            )
            self._clear_lag_unavailable()
            return promoted, dispatched
        except LagUnavailableError as exc:
            self._handle_lag_unavailable(str(exc))
            return promoted, 0

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run scheduling and periodic reconciliation cycles until stop_event is set."""
        event = stop_event or asyncio.Event()

        while not event.is_set():
            try:
                await ensure_consumer_group(self.redis, self.stream_name, self.group_name)
                break
            except (RedisError, OSError) as exc:
                logger.warning("Waiting for Redis during scheduler startup: %s", exc)
                try:
                    await asyncio.wait_for(event.wait(), timeout=1.0)
                except TimeoutError:
                    continue

        if event.is_set():
            return

        logger.info(
            "Scheduler listening (stream='%s', group='%s', poll_ms=%d, batch=%d, max_backlog=%d, reconcile_s=%.1f)",
            self.stream_name,
            self.group_name,
            self.poll_interval_ms,
            self.batch_size,
            self.max_stream_backlog,
            self.reconciliation_interval_seconds,
        )

        poll_seconds = self.poll_interval_ms / 1000.0
        self._last_reconciliation_at = time.monotonic()
        scheduler_id = f"{socket.gethostname()}-{os.getpid()}"
        last_hb_at = 0.0
        hb_interval = settings.monitoring_heartbeat_interval_seconds
        hb_ttl = settings.monitoring_heartbeat_ttl_seconds

        try:
            while not event.is_set():
                try:
                    now_hb = time.monotonic()
                    if now_hb - last_hb_at >= hb_interval:
                        last_hb_at = now_hb
                        await record_service_heartbeat(
                            redis_client=self.redis,
                            service_type="scheduler",
                            instance_id=scheduler_id,
                            ttl_seconds=hb_ttl,
                        )
                    await self.run_cycle()
                    now_mono = time.monotonic()
                    if now_mono - self._last_reconciliation_at >= self.reconciliation_interval_seconds:
                        self._last_reconciliation_at = now_mono
                        await self.reconciler.reconcile_once()
                except asyncio.CancelledError:
                    logger.info("Scheduler cancelled; shutting down")
                    break
                except (RedisError, OSError) as exc:
                    logger.warning("Redis error in scheduler cycle: %s; retrying", exc)
                    try:
                        await asyncio.wait_for(event.wait(), timeout=1.0)
                    except TimeoutError:
                        continue
                    continue
                except Exception:
                    logger.exception("Unexpected error in scheduler cycle; retrying")

                try:
                    await asyncio.wait_for(event.wait(), timeout=poll_seconds)
                except TimeoutError:
                    continue
        finally:
            await remove_service_heartbeat(self.redis, "scheduler", scheduler_id)


async def run_scheduler() -> None:
    """Entrypoint for running the standalone scheduler process."""
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    redis_client = create_redis_client()
    scheduler = Scheduler(redis_client=redis_client)

    try:
        await scheduler.run_forever(stop_event=stop_event)
    finally:
        await redis_client.aclose()
        await engine.dispose()
        logger.info("Scheduler stopped cleanly")


if __name__ == "__main__":
    asyncio.run(run_scheduler())
