from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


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
    worker_block_ms: int = 5000

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
