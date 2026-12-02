import asyncio
import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from workers.retry_policy import (
    InvalidPayloadError,
    PermanentTaskError,
    TransientTaskError,
)

TaskHandler = Callable[..., Awaitable[dict[str, Any]]]


class UnsupportedTaskError(ValueError):
    """Raised when a job specifies an unregistered task_type."""


async def generate_report(payload: dict[str, Any]) -> dict[str, Any]:
    """Simulate asynchronous report generation."""
    raw_duration = payload.get("duration", 0.5)
    try:
        duration = float(raw_duration)
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError("duration must be numeric") from exc
    if duration < 0:
        raise InvalidPayloadError("duration must be non-negative")

    await asyncio.sleep(duration)
    report_id = payload.get("report_id")
    return {
        "report_id": report_id,
        "status": "generated",
        "summary": f"Report {report_id} generated successfully",
    }


async def echo(payload: dict[str, Any]) -> dict[str, Any]:
    """Return the supplied payload as the job result."""
    return dict(payload)


async def fail_task(payload: dict[str, Any]) -> dict[str, Any]:
    """Intentionally raise a permanent exception for testing failed-job handling."""
    message = payload.get("message", "Intentional task failure")
    raise PermanentTaskError(str(message))


async def flaky_task(payload: dict[str, Any], attempt_count: int = 1) -> dict[str, Any]:
    """Fail transiently until attempt_count exceeds fail_until_attempt, then succeed."""
    try:
        fail_until = int(payload.get("fail_until_attempt", 1))
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError("fail_until_attempt must be an integer") from exc

    if attempt_count <= fail_until:
        raise TransientTaskError(
            f"Transient failure on attempt {attempt_count} (fail_until={fail_until})"
        )
    return {
        "status": "recovered",
        "attempt_count": attempt_count,
        "message": payload.get("message", "Succeeded after transient failure"),
    }


async def slow_task(payload: dict[str, Any]) -> dict[str, Any]:
    """Sleep for the requested duration to test cooperative execution timeouts."""
    try:
        duration = float(payload.get("duration", 5.0))
    except (TypeError, ValueError) as exc:
        raise InvalidPayloadError("duration must be numeric") from exc
    await asyncio.sleep(max(0.0, duration))
    return {"slept_seconds": duration}


TASK_REGISTRY: dict[str, TaskHandler] = {
    "generate_report": generate_report,
    "echo": echo,
    "fail_task": fail_task,
    "flaky_task": flaky_task,
    "slow_task": slow_task,
}


async def execute_task(
    task_type: str,
    payload: dict[str, Any],
    attempt_count: int = 1,
) -> dict[str, Any]:
    """Execute a registered task handler by task_type."""
    handler = TASK_REGISTRY.get(task_type)
    if handler is None:
        raise UnsupportedTaskError(f"Unsupported task_type: {task_type}")

    sig = inspect.signature(handler)
    if "attempt_count" in sig.parameters:
        return await handler(payload, attempt_count=attempt_count)
    return await handler(payload)
