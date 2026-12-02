import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

TaskHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class UnsupportedTaskError(ValueError):
    """Raised when a job specifies an unregistered task_type."""


async def generate_report(payload: dict[str, Any]) -> dict[str, Any]:
    """Simulate asynchronous report generation."""
    duration = float(payload.get("duration", 0.5))
    await asyncio.sleep(max(0.0, duration))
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
    """Intentionally raise an exception for testing failed-job handling."""
    message = payload.get("message", "Intentional task failure")
    raise RuntimeError(str(message))


TASK_REGISTRY: dict[str, TaskHandler] = {
    "generate_report": generate_report,
    "echo": echo,
    "fail_task": fail_task,
}


async def execute_task(task_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Execute a registered task handler by task_type."""
    handler = TASK_REGISTRY.get(task_type)
    if handler is None:
        raise UnsupportedTaskError(f"Unsupported task_type: {task_type}")
    return await handler(payload)

