"""Create the per-bot slow-brain inspiration queue."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0003_m3_inspiration_queue"
down_revision: str = "0002_m2_memory_and_summaries"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.create_table(
        "inspiration_queue",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("external_id", sa.Text(), nullable=False),
        sa.Column("summary", sa.Text(), nullable=False),
        sa.Column("inner_thought", sa.Text(), nullable=False),
        sa.Column("url", sa.Text(), nullable=True),
        sa.Column("media_relpath", sa.Text(), nullable=True),
        sa.Column("score", postgresql.REAL(), nullable=False),
        sa.Column("topics", postgresql.ARRAY(sa.Text()), nullable=False, server_default="{}"),
        sa.Column("status", sa.Text(), nullable=False, server_default="latent"),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("bot_id", "source", "external_id", name="uq_inspiration_source"),
    )
    op.create_index(
        "idx_inspiration_topics", "inspiration_queue", ["topics"], postgresql_using="gin"
    )
    op.create_index(
        "idx_inspiration_bot_status_expiry", "inspiration_queue", ["bot_id", "status", "expires_at"]
    )


def downgrade() -> None:
    op.drop_table("inspiration_queue")
