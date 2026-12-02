"""phase 5 execution safety fields

Revision ID: 0003_phase5_execution_safety
Revises: 0002_add_scheduled_at_to_jobs
Create Date: 2026-12-02 18:30:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0003_phase5_execution_safety"
down_revision: Union[str, None] = "0002_add_scheduled_at_to_jobs"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column("attempt_count", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "jobs",
        sa.Column("max_attempts", sa.Integer(), server_default="3", nullable=False),
    )
    op.add_column(
        "jobs",
        sa.Column(
            "execution_timeout_seconds",
            sa.Float(),
            server_default="30",
            nullable=False,
        ),
    )
    op.add_column(
        "jobs",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("lease_owner", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("fencing_token", sa.BigInteger(), server_default="0", nullable=False),
    )
    op.add_column(
        "jobs",
        sa.Column("delivery_generation", sa.BigInteger(), server_default="0", nullable=False),
    )
    op.add_column(
        "jobs",
        sa.Column("idempotency_key", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("request_fingerprint", sa.String(length=255), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("last_error", sa.Text(), nullable=True),
    )
    op.add_column(
        "jobs",
        sa.Column("dead_lettered_at", sa.DateTime(timezone=True), nullable=True),
    )

    op.create_unique_constraint("uq_jobs_idempotency_key", "jobs", ["idempotency_key"])
    op.create_check_constraint(
        "ck_jobs_attempt_count_non_negative",
        "jobs",
        "attempt_count >= 0",
    )
    op.create_check_constraint(
        "ck_jobs_max_attempts_positive",
        "jobs",
        "max_attempts >= 1",
    )
    op.create_check_constraint(
        "ck_jobs_execution_timeout_positive",
        "jobs",
        "execution_timeout_seconds > 0",
    )
    op.create_check_constraint(
        "ck_jobs_fencing_token_non_negative",
        "jobs",
        "fencing_token >= 0",
    )
    op.create_check_constraint(
        "ck_jobs_delivery_generation_non_negative",
        "jobs",
        "delivery_generation >= 0",
    )

    op.create_index("ix_jobs_status_created_at", "jobs", ["status", "created_at"], unique=False)
    op.create_index(
        "ix_jobs_status_lease_expires_at",
        "jobs",
        ["status", "lease_expires_at"],
        unique=False,
    )
    op.create_index(
        "ix_jobs_status_sched_next",
        "jobs",
        ["status", "scheduled_at", "next_attempt_at"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_jobs_status_sched_next", table_name="jobs")
    op.drop_index("ix_jobs_status_lease_expires_at", table_name="jobs")
    op.drop_index("ix_jobs_status_created_at", table_name="jobs")

    op.drop_constraint("ck_jobs_delivery_generation_non_negative", "jobs", type_="check")
    op.drop_constraint("ck_jobs_fencing_token_non_negative", "jobs", type_="check")
    op.drop_constraint("ck_jobs_execution_timeout_positive", "jobs", type_="check")
    op.drop_constraint("ck_jobs_max_attempts_positive", "jobs", type_="check")
    op.drop_constraint("ck_jobs_attempt_count_non_negative", "jobs", type_="check")
    op.drop_constraint("uq_jobs_idempotency_key", "jobs", type_="unique")

    op.drop_column("jobs", "dead_lettered_at")
    op.drop_column("jobs", "last_error")
    op.drop_column("jobs", "request_fingerprint")
    op.drop_column("jobs", "idempotency_key")
    op.drop_column("jobs", "delivery_generation")
    op.drop_column("jobs", "fencing_token")
    op.drop_column("jobs", "lease_expires_at")
    op.drop_column("jobs", "lease_owner")
    op.drop_column("jobs", "next_attempt_at")
    op.drop_column("jobs", "execution_timeout_seconds")
    op.drop_column("jobs", "max_attempts")
    op.drop_column("jobs", "attempt_count")

