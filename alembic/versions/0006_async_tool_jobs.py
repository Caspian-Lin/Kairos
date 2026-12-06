"""Persist background tool jobs and their group-chat delivery receipts."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0006_async_tool_jobs"
down_revision = "0005_group_history_events"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "tool_jobs",
        sa.Column("id", sa.Text(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("group_id", sa.BigInteger(), nullable=False),
        sa.Column("tool_name", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("request_text", sa.Text(), nullable=False),
        sa.Column("requester_qq", sa.BigInteger(), nullable=False),
        sa.Column("requester_alias", sa.Text(), nullable=False),
        sa.Column("origin_msg_id", sa.Text(), nullable=False),
        sa.Column("origin_context_generation", sa.Integer(), nullable=False),
        sa.Column("origin_seq", sa.Integer(), nullable=False),
        sa.Column("workspace_dir", sa.Text(), nullable=False, server_default=""),
        sa.Column("result_summary", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "result_payload",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column("error_type", sa.Text()),
        sa.Column("delivered_msg_id", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("tool_name IN ('web', 'draw')", name="ck_tool_jobs_name"),
        sa.CheckConstraint(
            "status IN ('queued', 'running', 'succeeded', 'failed', 'expired', 'cancelled')",
            name="ck_tool_jobs_status",
        ),
    )
    op.create_index(
        "idx_tool_jobs_group_recent",
        "tool_jobs",
        ["bot_id", "group_id", sa.text("created_at DESC")],
    )
    op.create_index("idx_tool_jobs_status", "tool_jobs", ["bot_id", "status"])


def downgrade() -> None:
    op.drop_table("tool_jobs")
