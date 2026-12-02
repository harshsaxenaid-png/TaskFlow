import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path

from redis.asyncio import Redis
from redis.exceptions import RedisError

from rate_limiter.policies import RateLimitPolicy

logger = logging.getLogger("taskflow.rate_limiter")

_SCRIPTS_DIR = Path(__file__).resolve().parent / "scripts"
TOKEN_BUCKET_LUA = (_SCRIPTS_DIR / "token_bucket.lua").read_text(encoding="utf-8")
SLIDING_WINDOW_LUA = (_SCRIPTS_DIR / "sliding_window.lua").read_text(encoding="utf-8")

METRICS_KEY = "taskflow:ratelimit:metrics"


class RateLimiterError(Exception):
    """Raised when Redis rate limiting fails or times out."""


@dataclass(frozen=True)
class RateLimitDecision:
    """Result of an atomic rate-limit evaluation."""

    allowed: bool
    algorithm: str
    remaining: int
    retry_after: int
    limit: int


class RateLimiter:
    """Distributed Redis Lua rate limiter supporting Token Bucket and Sliding Window Log."""

    def __init__(
        self,
        redis_timeout_ms: int = 500,
        key_prefix: str = "taskflow:ratelimit",
        metrics_key: str = METRICS_KEY,
    ) -> None:
        self.redis_timeout_ms = redis_timeout_ms
        self.key_prefix = key_prefix
        self.metrics_key = metrics_key
        self._tb_scripts: dict[int, object] = {}
        self._sw_scripts: dict[int, object] = {}

    def _get_tb_script(self, redis_client: Redis):
        cid = id(redis_client)
        script = self._tb_scripts.get(cid)
        if script is None:
            script = redis_client.register_script(TOKEN_BUCKET_LUA)
            self._tb_scripts[cid] = script
        return script

    def _get_sw_script(self, redis_client: Redis):
        cid = id(redis_client)
        script = self._sw_scripts.get(cid)
        if script is None:
            script = redis_client.register_script(SLIDING_WINDOW_LUA)
            self._sw_scripts[cid] = script
        return script

    def bucket_key(self, identity: str) -> str:
        return f"{self.key_prefix}:tb:v1:{identity}"

    def window_key(self, identity: str) -> str:
        return f"{self.key_prefix}:sw:v1:{identity}"

    def window_seq_key(self, identity: str) -> str:
        return f"{self.key_prefix}:sw:v1:seq:{identity}"

    async def check(
        self,
        redis_client: Redis,
        identity: str,
        policy: RateLimitPolicy,
    ) -> RateLimitDecision:
        """Atomically evaluate and update quota in Redis for (identity, policy)."""
        timeout_seconds = self.redis_timeout_ms / 1000.0
        try:
            async with asyncio.timeout(timeout_seconds):
                if policy.algorithm == "token_bucket":
                    script = self._get_tb_script(redis_client)
                    res = await script(
                        keys=[self.bucket_key(identity), self.metrics_key],
                        args=[str(policy.capacity), str(policy.refill_per_second)],
                    )
                elif policy.algorithm == "sliding_window":
                    script = self._get_sw_script(redis_client)
                    res = await script(
                        keys=[
                            self.window_key(identity),
                            self.window_seq_key(identity),
                            self.metrics_key,
                        ],
                        args=[str(policy.window_limit), str(policy.window_seconds)],
                    )
                else:
                    raise ValueError(f"Unsupported algorithm: {policy.algorithm}")
        except (TimeoutError, RedisError, OSError) as exc:
            logger.error(
                "Rate-limiter Redis failure for identity=%s algorithm=%s: %s",
                identity,
                policy.algorithm,
                exc,
            )
            raise RateLimiterError("Rate limiter backend unavailable") from exc

        return RateLimitDecision(
            allowed=bool(int(res[0])),
            algorithm=policy.algorithm,
            remaining=int(res[1]),
            retry_after=int(res[2]),
            limit=policy.limit,
        )

