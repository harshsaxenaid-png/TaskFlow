"""add admission_control singleton table

Revision ID: 0004_add_admission_control
Revises: 0003_phase5_execution_safety
Create Date: 2026-12-02 21:55:00.000000

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "0004_add_admission_control"
down_revision: Union[str, None] = "0003_phase5_execution_safety"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "admission_control",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("id = 1", name="ck_admission_control_singleton"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.execute("INSERT INTO admission_control (id) VALUES (1) ON CONFLICT (id) DO NOTHING")


def downgrade() -> None:
    op.drop_table("admission_control")

