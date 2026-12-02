"""add scheduled_at to jobs

Revision ID: 0002_add_scheduled_at_to_jobs
Revises: 0001_create_jobs_table
Create Date: 2026-12-02 18:05:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0002_add_scheduled_at_to_jobs"
down_revision: Union[str, None] = "0001_create_jobs_table"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(op.f("ix_jobs_scheduled_at"), "jobs", ["scheduled_at"], unique=False)


def downgrade() -> None:
    op.drop_index(op.f("ix_jobs_scheduled_at"), table_name="jobs")
    op.drop_column("jobs", "scheduled_at")

