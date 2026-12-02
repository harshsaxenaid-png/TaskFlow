import hashlib
import json
from dataclasses import dataclass
from typing import Any, Literal

AlgorithmType = Literal["token_bucket", "sliding_window"]

MAX_API_KEY_LENGTH = 255
MAX_CONFIGURED_KEYS = 1000
MAX_BUCKET_CAPACITY = 1_000_000
MAX_REFILL_PER_SECOND = 100_000
MAX_WINDOW_LIMIT = 100_000
MAX_WINDOW_SECONDS = 86_400
ANONYMOUS_IDENTITY = "anonymous"


class InvalidApiKeyError(ValueError):
    """Raised when X-API-Key header is malformed, oversized, or duplicated."""


class UnknownApiKeyError(ValueError):
    """Raised when a supplied X-API-Key is not configured."""


@dataclass(frozen=True)
class RateLimitPolicy:
    """Validated rate-limiting policy for a client identity."""

    algorithm: AlgorithmType
    capacity: int = 30
    refill_per_second: int = 10
    window_limit: int = 100
    window_seconds: int = 60

    @property
    def limit(self) -> int:
        return self.capacity if self.algorithm == "token_bucket" else self.window_limit


def _validate_positive_bounded_int(name: str, value: Any, upper: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < 1 or value > upper:
        raise ValueError(f"{name} must be between 1 and {upper}")
    return value


def validate_api_key_string(key: str) -> str:
    """Validate an API key string without logging its value."""
    if not key or not key.strip():
        raise InvalidApiKeyError("X-API-Key must not be empty")
    if len(key) > MAX_API_KEY_LENGTH:
        raise InvalidApiKeyError(f"X-API-Key must not exceed {MAX_API_KEY_LENGTH} characters")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in key):
        raise InvalidApiKeyError("X-API-Key must not contain whitespace or control characters")
    return key


def extract_api_key(raw_headers: list[str]) -> str | None:
    """Extract and validate optional X-API-Key header values."""
    if not raw_headers:
        return None
    if len(raw_headers) > 1:
        raise InvalidApiKeyError("Duplicate X-API-Key headers are not allowed")
    return validate_api_key_string(raw_headers[0])


def hash_api_key(api_key: str) -> str:
    """Return SHA-256 hex digest used as internal Redis identity."""
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def parse_api_key_policies(
    raw_json: str,
    default_policy: RateLimitPolicy,
) -> dict[str, RateLimitPolicy]:
    """Parse and validate per-API-key policy overrides, keyed by SHA-256 digest."""
    try:
        parsed = json.loads(raw_json or "{}")
    except json.JSONDecodeError as exc:
        raise ValueError("rate_limit_api_keys_json must be valid JSON") from exc

    if not isinstance(parsed, dict):
        raise ValueError("rate_limit_api_keys_json must be a JSON object")
    if len(parsed) > MAX_CONFIGURED_KEYS:
        raise ValueError(f"Configured API keys must not exceed {MAX_CONFIGURED_KEYS}")

    policies_by_digest: dict[str, RateLimitPolicy] = {}
    for raw_key, override in parsed.items():
        if not isinstance(raw_key, str):
            raise ValueError("API key names must be strings")
        validate_api_key_string(raw_key)
        if not isinstance(override, dict):
            raise ValueError("Each API key policy override must be a JSON object")

        algorithm = override.get("algorithm", default_policy.algorithm)
        if algorithm not in ("token_bucket", "sliding_window"):
            raise ValueError(f"Unsupported rate-limit algorithm: {algorithm}")

        capacity = _validate_positive_bounded_int(
            "capacity",
            override.get("capacity", default_policy.capacity),
            MAX_BUCKET_CAPACITY,
        )
        refill = _validate_positive_bounded_int(
            "refill_per_second",
            override.get("refill_per_second", default_policy.refill_per_second),
            MAX_REFILL_PER_SECOND,
        )
        window_limit = _validate_positive_bounded_int(
            "window_limit",
            override.get("window_limit", default_policy.window_limit),
            MAX_WINDOW_LIMIT,
        )
        window_seconds = _validate_positive_bounded_int(
            "window_seconds",
            override.get("window_seconds", default_policy.window_seconds),
            MAX_WINDOW_SECONDS,
        )

        policies_by_digest[hash_api_key(raw_key)] = RateLimitPolicy(
            algorithm=algorithm,
            capacity=capacity,
            refill_per_second=refill,
            window_limit=window_limit,
            window_seconds=window_seconds,
        )
    return policies_by_digest


class PolicyRegistry:
    """Resolves client identities and validated rate-limit policies."""

    def __init__(
        self,
        default_policy: RateLimitPolicy,
        policies_by_digest: dict[str, RateLimitPolicy] | None = None,
    ) -> None:
        self.default_policy = default_policy
        self._policies_by_digest = policies_by_digest or {}

    @classmethod
    def from_settings(cls, settings: Any) -> "PolicyRegistry":
        default_policy = RateLimitPolicy(
            algorithm=settings.rate_limit_default_algorithm,
            capacity=settings.rate_limit_bucket_capacity,
            refill_per_second=settings.rate_limit_refill_per_second,
            window_limit=settings.rate_limit_window_limit,
            window_seconds=settings.rate_limit_window_seconds,
        )
        by_digest = parse_api_key_policies(
            settings.rate_limit_api_keys_json,
            default_policy,
        )
        return cls(default_policy=default_policy, policies_by_digest=by_digest)

    def resolve(self, api_key: str | None) -> tuple[str, RateLimitPolicy]:
        """Return (internal_identity, RateLimitPolicy) for a request."""
        if api_key is None:
            return ANONYMOUS_IDENTITY, self.default_policy
        digest = hash_api_key(api_key)
        policy = self._policies_by_digest.get(digest)
        if policy is None:
            raise UnknownApiKeyError("Unknown X-API-Key")
        return f"key:{digest}", policy

