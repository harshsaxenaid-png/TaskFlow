from functools import lru_cache
from typing import Literal
from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from rate_limiter.policies import (
    MAX_BUCKET_CAPACITY,
    MAX_REFILL_PER_SECOND,
    MAX_WINDOW_LIMIT,
    MAX_WINDOW_SECONDS,
    RateLimitPolicy,
    parse_api_key_policies,
)


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    app_name: str = "TaskFlow"
    app_env: str = "development"
    debug: bool = False
    log_level: str = "INFO"

    database_url: str = (
        "postgresql+asyncpg://taskflow:taskflow_password@localhost:5432/taskflow"
    )
    test_database_url: str = (
        "postgresql+asyncpg://taskflow:taskflow_password@localhost:5432/taskflow_test"
    )

    redis_url: str = "redis://localhost:6379/0"
    test_redis_url: str = "redis://localhost:6379/1"
    redis_stream_name: str = "taskflow:jobs"
    redis_consumer_group: str = "taskflow:workers"
    redis_consumer_name: str = ""
    worker_block_ms: int = Field(default=5000, ge=1)
    worker_concurrency: int = Field(default=3, ge=1)
    worker_shutdown_grace_seconds: float = Field(default=10.0, gt=0)
    worker_lease_seconds: float = Field(default=15.0, gt=0)
    worker_heartbeat_seconds: float = Field(default=5.0, gt=0)
    worker_recovery_interval_seconds: float = Field(default=2.0, gt=0)
    worker_recovery_min_idle_ms: int = Field(default=15000, ge=1)
    worker_recovery_batch_size: int = Field(default=20, ge=1)

    redis_scheduler_ready_key: str = "taskflow:scheduler:ready"
    redis_scheduler_delayed_key: str = "taskflow:scheduler:delayed"
    redis_scheduler_sequence_key: str = "taskflow:scheduler:sequence"
    redis_scheduler_membership_key: str = "taskflow:scheduler:membership"
    redis_scheduler_dispatched_key: str = "taskflow:scheduler:dispatched"
    redis_dlq_stream_name: str = "taskflow:jobs:dlq"
    redis_dlq_published_key: str = "taskflow:jobs:dlq:published"
    scheduler_poll_interval_ms: int = Field(default=100, ge=1)
    scheduler_batch_size: int = Field(default=50, ge=1)
    scheduler_max_stream_backlog: int = Field(default=9, ge=1)
    reconciliation_interval_seconds: float = Field(default=5.0, gt=0)
    reconciliation_batch_size: int = Field(default=100, ge=1)

    retry_base_delay_seconds: float = Field(default=2.0, gt=0)
    retry_max_delay_seconds: float = Field(default=60.0, gt=0)
    default_max_attempts: int = Field(default=3, ge=1, le=20)
    default_execution_timeout_seconds: float = Field(default=30.0, gt=0, le=3600)

    rate_limit_enabled: bool = True
    rate_limit_default_algorithm: Literal["token_bucket", "sliding_window"] = "token_bucket"
    rate_limit_bucket_capacity: int = Field(default=30, ge=1, le=MAX_BUCKET_CAPACITY)
    rate_limit_refill_per_second: int = Field(default=10, ge=1, le=MAX_REFILL_PER_SECOND)
    rate_limit_window_limit: int = Field(default=100, ge=1, le=MAX_WINDOW_LIMIT)
    rate_limit_window_seconds: int = Field(default=60, ge=1, le=MAX_WINDOW_SECONDS)
    rate_limit_redis_timeout_ms: int = Field(default=500, ge=10, le=30000)
    rate_limit_api_keys_json: str = "{}"

    max_outstanding_jobs: int = Field(default=1000, ge=1, le=10_000_000)
    queue_full_retry_after_seconds: int = Field(default=2, ge=1, le=3600)
    admission_lock_timeout_ms: int = Field(default=2000, ge=50, le=60_000)

    monitoring_heartbeat_interval_seconds: int = Field(default=5, ge=1, le=60)
    monitoring_heartbeat_ttl_seconds: int = Field(default=15, ge=2, le=300)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @model_validator(mode="after")
    def validate_timing_constraints(self) -> "Settings":
        if self.worker_heartbeat_seconds * 2 > self.worker_lease_seconds:
            raise ValueError(
                "worker_heartbeat_seconds must be at most half of worker_lease_seconds"
            )
        if self.retry_max_delay_seconds < self.retry_base_delay_seconds:
            raise ValueError(
                "retry_max_delay_seconds must be >= retry_base_delay_seconds"
            )
        if self.monitoring_heartbeat_ttl_seconds <= self.monitoring_heartbeat_interval_seconds:
            raise ValueError(
                "monitoring_heartbeat_ttl_seconds must be greater than monitoring_heartbeat_interval_seconds"
            )
        default_policy = RateLimitPolicy(
            algorithm=self.rate_limit_default_algorithm,
            capacity=self.rate_limit_bucket_capacity,
            refill_per_second=self.rate_limit_refill_per_second,
            window_limit=self.rate_limit_window_limit,
            window_seconds=self.rate_limit_window_seconds,
        )
        parse_api_key_policies(self.rate_limit_api_keys_json, default_policy)
        return self


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
