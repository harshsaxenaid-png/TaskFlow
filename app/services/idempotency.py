import hashlib
import json
import math
from datetime import datetime, timezone
from typing import Any


class InvalidIdempotencyKeyError(ValueError):
    """Raised when an Idempotency-Key HTTP header is invalid or ambiguous."""


def validate_idempotency_key(raw_values: list[str]) -> str | None:
    """Validate optional Idempotency-Key header values."""
    if not raw_values:
        return None
    if len(raw_values) > 1:
        raise InvalidIdempotencyKeyError("Duplicate Idempotency-Key headers are not allowed")

    key = raw_values[0]
    if not key or not key.strip():
        raise InvalidIdempotencyKeyError("Idempotency-Key must not be empty")
    if len(key) > 255:
        raise InvalidIdempotencyKeyError("Idempotency-Key must not exceed 255 characters")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in key):
        raise InvalidIdempotencyKeyError(
            "Idempotency-Key must not contain whitespace or control characters"
        )
    return key


def compute_request_fingerprint(
    *,
    task_type: str,
    payload: dict[str, Any],
    priority: int,
    scheduled_at: datetime | None,
    max_attempts: int,
    execution_timeout_seconds: float,
) -> str:
    """Compute a deterministic SHA-256 fingerprint over canonical job submission fields."""
    timeout_val = float(execution_timeout_seconds)
    if not math.isfinite(timeout_val):
        raise ValueError("execution_timeout_seconds must be finite")

    scheduled_iso: str | None = None
    if scheduled_at is not None:
        utc_dt = (
            scheduled_at.astimezone(timezone.utc)
            if scheduled_at.tzinfo is not None
            else scheduled_at.replace(tzinfo=timezone.utc)
        )
        scheduled_iso = utc_dt.isoformat()

    canonical = {
        "task_type": task_type,
        "payload": payload,
        "priority": int(priority),
        "scheduled_at": scheduled_iso,
        "max_attempts": int(max_attempts),
        "execution_timeout_seconds": timeout_val,
    }
    serialized = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

