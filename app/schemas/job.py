import uuid
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.job import JobStatus


class JobCreate(BaseModel):
    """Request payload for submitting a new job."""

    task_type: str = Field(..., min_length=1, max_length=255, examples=["generate_report"])
    payload: dict[str, Any] = Field(default_factory=dict, examples=[{"report_id": 101}])
    priority: int = Field(default=5, ge=1, le=10, examples=[5])
    scheduled_at: datetime | None = Field(default=None, examples=["2030-01-01T10:00:00Z"])
    max_attempts: int | None = Field(default=None, ge=1, le=20, examples=[3])
    execution_timeout_seconds: float | None = Field(
        default=None, gt=0, le=3600, examples=[30.0]
    )

    @field_validator("task_type")
    @classmethod
    def validate_task_type(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("task_type must not be empty or whitespace")
        return stripped

    @field_validator("scheduled_at")
    @classmethod
    def validate_scheduled_at(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("scheduled_at must be timezone-aware")
        return value.astimezone(timezone.utc)


class JobCreateResponse(BaseModel):
    """Response returned when a job is submitted."""

    id: uuid.UUID
    status: JobStatus
    scheduled_at: datetime | None = None

    model_config = ConfigDict(from_attributes=True)


class JobResponse(BaseModel):
    """Full job representation."""

    id: uuid.UUID
    task_type: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int
    result: dict[str, Any] | None = None
    error: str | None = None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    scheduled_at: datetime | None = None
    attempt_count: int = 0
    max_attempts: int = 3
    execution_timeout_seconds: float = 30.0
    next_attempt_at: datetime | None = None
    last_error: str | None = None
    dead_lettered_at: datetime | None = None

    model_config = ConfigDict(from_attributes=True)


class JobStatusResponse(BaseModel):
    """Lightweight job status response."""

    id: uuid.UUID
    status: JobStatus
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    scheduled_at: datetime | None = None
    attempt_count: int = 0
    max_attempts: int = 3
    execution_timeout_seconds: float = 30.0
    next_attempt_at: datetime | None = None
    last_error: str | None = None
    dead_lettered_at: datetime | None = None

    model_config = ConfigDict(from_attributes=True)


class JobListResponse(BaseModel):
    """Paginated list of jobs."""

    items: list[JobResponse]
    total: int
    limit: int
    offset: int


class DlqJobResponse(BaseModel):
    """Read-only DLQ job summary."""

    id: uuid.UUID
    task_type: str
    status: JobStatus
    attempt_count: int
    max_attempts: int
    error: str | None = None
    last_error: str | None = None
    completed_at: datetime | None = None
    dead_lettered_at: datetime | None = None
    dlq_status: Literal["published", "pending_publication"]


class DlqListResponse(BaseModel):
    """Paginated list of terminally failed / dead-lettered jobs."""

    items: list[DlqJobResponse]
    total: int
    limit: int
    offset: int
