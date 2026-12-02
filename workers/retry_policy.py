import random
from collections.abc import Callable


class PermanentTaskError(Exception):
    """Non-retryable task execution failure."""


class InvalidPayloadError(PermanentTaskError):
    """Raised when task payload fails task-specific validation."""


class TransientTaskError(Exception):
    """Retryable transient task failure."""


class ExecutionTimeoutError(TransientTaskError):
    """Raised when a task exceeds its cooperative execution timeout."""


def classify_error(exc: BaseException, unsupported_types: tuple[type[BaseException], ...] = ()) -> tuple[bool, str]:
    """Classify an exception into (is_retryable, failure_category)."""
    if unsupported_types and isinstance(exc, unsupported_types):
        return False, "unsupported_task"
    if isinstance(exc, InvalidPayloadError):
        return False, "invalid_payload"
    if isinstance(exc, PermanentTaskError):
        return False, "permanent"
    if isinstance(exc, ExecutionTimeoutError):
        return True, "timeout"
    if isinstance(exc, TransientTaskError):
        return True, "transient"
    return True, "transient"


def calculate_backoff_delay(
    attempt_number: int,
    base_delay: float,
    max_delay: float,
    rng: Callable[[float, float], float] = random.uniform,
) -> float:
    """Compute capped exponential backoff with Full Jitter in seconds."""
    if attempt_number < 1:
        raise ValueError("attempt_number must be >= 1")
    if base_delay <= 0 or max_delay <= 0:
        raise ValueError("base_delay and max_delay must be positive")

    exponent = min(attempt_number - 1, 60)
    maximum_delay = min(max_delay, base_delay * (2**exponent))
    return float(rng(0.0, maximum_delay))

