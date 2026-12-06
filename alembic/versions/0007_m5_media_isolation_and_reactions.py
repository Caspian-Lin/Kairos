"""Add group reaction statistics, tool attribution, and the media registry."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

# Keep the revision identifier within Alembic's existing VARCHAR(32) version column.
revision = "0007_m5_media_isolation"
down_revision = "0006_async_tool_jobs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "tool_jobs",
        sa.Column("initiator", sa.Text(), nullable=False, server_default="user_request"),
    )
    op.create_check_constraint(
        "ck_tool_jobs_initiator", "tool_jobs", "initiator IN ('user_request', 'bot_autonomous')"
    )
    op.create_table(
        "group_emoji_stats",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("group_id", sa.BigInteger(), primary_key=True),
        sa.Column("emoji_id", sa.Text(), primary_key=True),
        sa.Column("emoji_type", sa.Text(), primary_key=True),
        sa.Column("human_use_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("bot_use_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("positive_feedback_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("negative_feedback_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_used_at", sa.DateTime(timezone=True)),
    )
    op.create_table(
        "media_assets",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("sha256", sa.Text(), nullable=False),
        sa.Column("rel_path", sa.Text(), nullable=False),
        sa.Column("mime_type", sa.Text(), nullable=False, server_default=""),
        sa.Column("size_bytes", sa.Integer(), nullable=False),
        sa.Column("width", sa.Integer()),
        sa.Column("height", sa.Integer()),
        sa.Column("asset_kind", sa.Text(), nullable=False),
        sa.Column("origin_source", sa.Text(), nullable=False),
        sa.Column("origin_group_id", sa.BigInteger()),
        sa.Column("origin_user_qq", sa.BigInteger()),
        sa.Column("origin_url", sa.Text()),
        sa.Column("visibility", sa.Text(), nullable=False, server_default="private_group"),
        sa.Column("caption", sa.Text(), nullable=False, server_default=""),
        sa.Column("usage_hint", sa.Text(), nullable=False, server_default=""),
        sa.Column("tags", postgresql.ARRAY(sa.Text()), nullable=False, server_default="{}"),
        sa.Column("embedding_json", postgresql.JSONB()),
        sa.Column("quality_score", sa.REAL(), nullable=False, server_default="0.0"),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint(
            "asset_kind IN ('artwork', 'web_find', 'sticker')", name="ck_media_assets_kind"
        ),
        sa.CheckConstraint(
            "origin_source IN ('draw_subagent', 'image_gen', 'twitter_rss', 'social_browse', "
            "'group_collect', 'operator')",
            name="ck_media_assets_origin_source",
        ),
        sa.CheckConstraint(
            "visibility IN ('private_group', 'bot_public', 'quarantined')",
            name="ck_media_assets_visibility",
        ),
    )
    op.create_index(
        "uq_media_assets_bot_sha_group",
        "media_assets",
        ["bot_id", "sha256", sa.text("COALESCE(origin_group_id, 0)")],
        unique=True,
    )
    op.create_index(
        "idx_media_assets_group_kind",
        "media_assets",
        ["bot_id", "visibility", "origin_group_id", "asset_kind", sa.text("created_at DESC")],
    )
    op.create_table(
        "media_group_usage",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("group_id", sa.BigInteger(), primary_key=True),
        sa.Column("asset_id", sa.BigInteger(), primary_key=True),
        sa.Column("share_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "last_shared_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )
    op.add_column("inspiration_queue", sa.Column("media_asset_id", sa.BigInteger()))
    op.create_foreign_key(
        "fk_inspiration_queue_media_asset",
        "inspiration_queue",
        "media_assets",
        ["media_asset_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_table(
        "inspiration_group_deliveries",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("group_id", sa.BigInteger(), primary_key=True),
        sa.Column("inspiration_id", sa.BigInteger(), primary_key=True),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column(
            "delivered_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.CheckConstraint(
            "status IN ('shared', 'mentioned')", name="ck_inspiration_group_deliveries_status"
        ),
    )


def downgrade() -> None:
    op.drop_table("inspiration_group_deliveries")
    op.drop_constraint("fk_inspiration_queue_media_asset", "inspiration_queue", type_="foreignkey")
    op.drop_column("inspiration_queue", "media_asset_id")
    op.drop_table("media_group_usage")
    op.drop_table("media_assets")
    op.drop_table("group_emoji_stats")
    op.drop_constraint("ck_tool_jobs_initiator", "tool_jobs", type_="check")
    op.drop_column("tool_jobs", "initiator")
