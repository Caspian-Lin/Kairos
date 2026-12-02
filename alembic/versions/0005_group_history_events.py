"""Store reaction receipts alongside the group's chat history."""

import sqlalchemy as sa

from alembic import op

revision = "0005_group_history_events"
down_revision = "0004_m4_adaptive_memory_emojis"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "group_messages",
        sa.Column("event_kind", sa.Text(), nullable=False, server_default="message"),
    )
    op.create_index(
        "idx_group_messages_bot_group_id", "group_messages", ["bot_id", "group_id", "id"]
    )


def downgrade() -> None:
    op.execute("DELETE FROM group_messages WHERE event_kind = 'reaction'")
    op.drop_index("idx_group_messages_bot_group_id", table_name="group_messages")
    op.drop_column("group_messages", "event_kind")
