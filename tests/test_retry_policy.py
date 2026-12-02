import pytest

from workers.retry_policy import (
    ExecutionTimeoutError,
    InvalidPayloadError,
    PermanentTaskError,
    TransientTaskError,
    calculate_backoff_delay,
    classify_error,
)
from workers.tasks import UnsupportedTaskError


@pytest.mark.parametrize(
    ("attempt", "base", "cap", "expected_max"),
    [
        (1, 2.0, 60.0, 2.0),
        (2, 2.0, 60.0, 4.0),
        (3, 2.0, 60.0, 8.0),
        (6, 2.0, 60.0, 60.0),
        (50, 2.0, 60.0, 60.0),
        (200, 2.0, 60.0, 60.0),
    ],
)
def test_full_jitter_bounds_and_cap(
    attempt: int, base: float, cap: float, expected_max: float
) -> None:
    low = calculate_backoff_delay(attempt, base, cap, rng=lambda a, b: a)
    high = calculate_backoff_delay(attempt, base, cap, rng=lambda a, b: b)
    mid = calculate_backoff_delay(attempt, base, cap, rng=lambda a, b: (a + b) / 2.0)

    assert low == 0.0
    assert high == expected_max
    assert 0.0 <= mid <= expected_max


def test_backoff_validation() -> None:
    with pytest.raises(ValueError):
        calculate_backoff_delay(0, 2.0, 60.0)
    with pytest.raises(ValueError):
        calculate_backoff_delay(1, 0.0, 60.0)


@pytest.mark.parametrize(
    ("exc", "expected_retryable", "expected_category"),
    [
        (TransientTaskError("temp"), True, "transient"),
        (ExecutionTimeoutError("timed out"), True, "timeout"),
        (RuntimeError("unexpected"), True, "transient"),
        (PermanentTaskError("perm"), False, "permanent"),
        (InvalidPayloadError("bad payload"), False, "invalid_payload"),
        (UnsupportedTaskError("unknown"), False, "unsupported_task"),
    ],
)
def test_error_classification(
    exc: Exception, expected_retryable: bool, expected_category: str
) -> None:
    retryable, category = classify_error(exc, unsupported_types=(UnsupportedTaskError,))
    assert retryable is expected_retryable
    assert category == expected_category

