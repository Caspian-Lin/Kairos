"""Add the M4 scratchpad, memory trees, user identities and reaction catalog."""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0004_m4_adaptive_memory_emojis"
down_revision: str = "0003_m3_inspiration_queue"
branch_labels: str | None = None
depends_on: str | None = None


def _timestamp(name: str, *, with_default: bool = False) -> sa.Column:
    return sa.Column(
        name,
        sa.DateTime(timezone=True),
        nullable=not with_default,
        server_default=sa.func.now() if with_default else None,
    )


def _text_array(name: str) -> sa.Column:
    return sa.Column(name, postgresql.ARRAY(sa.Text()), nullable=False, server_default="{}")


def _entity_qqs() -> sa.Column:
    return sa.Column(
        "entity_qqs", postgresql.ARRAY(sa.BigInteger()), nullable=False, server_default="{}"
    )


def _json_array(name: str) -> sa.Column:
    return sa.Column(name, postgresql.JSONB(), nullable=False, server_default="[]")


def upgrade() -> None:
    op.create_table(
        "reaction_emoji_catalog",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("emoji_id", sa.Text(), primary_key=True),
        sa.Column("emoji_type", sa.Text(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("mood", sa.Text(), nullable=False, server_default=""),
        sa.Column("source", sa.Text(), nullable=False, server_default="qface"),
        sa.Column("verified", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("consecutive_failures", sa.Integer(), nullable=False, server_default="0"),
        _timestamp("cooldown_until"),
        _timestamp("last_seen_at"),
        sa.CheckConstraint(
            "source IN ('qface', 'napcat', 'unicode', 'observed')", name="ck_emoji_catalog_source"
        ),
        sa.CheckConstraint("consecutive_failures >= 0", name="ck_emoji_catalog_failures"),
    )
    op.create_index(
        "idx_reaction_emoji_catalog_candidates",
        "reaction_emoji_catalog",
        ["bot_id", "verified", "cooldown_until"],
    )

    op.create_table(
        "user_global_profiles",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("user_qq", sa.BigInteger(), primary_key=True),
        sa.Column("primary_alias", sa.Text(), nullable=False, server_default=""),
        _json_array("known_aliases"),
        sa.Column("global_traits_summary", sa.Text(), nullable=False, server_default=""),
        sa.Column("affinity_score", postgresql.REAL(), nullable=False, server_default="0.0"),
        sa.Column("evidence_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        _timestamp("updated_at", with_default=True),
        sa.CheckConstraint("jsonb_typeof(known_aliases) = 'array'", name="ck_global_aliases_array"),
        sa.CheckConstraint("evidence_count >= 0 AND version > 0", name="ck_global_profile_version"),
    )
    op.add_column(
        "user_impressions",
        sa.Column("evidence_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "user_impressions", sa.Column("version", sa.Integer(), nullable=False, server_default="1")
    )
    op.add_column("user_impressions", _timestamp("last_consolidated_at"))

    op.create_table(
        "memory_tree_nodes",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("scope_type", sa.Text(), nullable=False),
        sa.Column("scope_group_id", sa.BigInteger()),
        sa.Column("owner_user_qq", sa.BigInteger()),
        sa.Column("node_type", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False, server_default="active"),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("summary_text", sa.Text(), nullable=False, server_default=""),
        _text_array("cue_terms"),
        _entity_qqs(),
        _text_array("source_msg_ids"),
        sa.Column("utility_score", postgresql.REAL(), nullable=False, server_default="0.0"),
        sa.Column("embedding_json", postgresql.JSONB()),
        sa.Column("superseded_by", sa.BigInteger()),
        _timestamp("last_used_at"),
        _timestamp("created_at", with_default=True),
        _timestamp("updated_at", with_default=True),
        sa.UniqueConstraint("bot_id", "id", name="uq_memory_tree_bot_node"),
        sa.CheckConstraint(
            "(scope_type = 'group' AND scope_group_id IS NOT NULL AND owner_user_qq IS NULL) OR "
            "(scope_type = 'user' AND scope_group_id IS NULL AND owner_user_qq IS NOT NULL)",
            name="ck_memory_tree_scope",
        ),
        sa.CheckConstraint(
            "node_type IN ('root', 'topic', 'leaf')", name="ck_memory_tree_node_type"
        ),
        sa.CheckConstraint(
            "status IN ('active', 'hot_shortcut', 'folded_archive', 'superseded')",
            name="ck_memory_tree_status",
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "superseded_by"], ["memory_tree_nodes.bot_id", "memory_tree_nodes.id"]
        ),
    )
    for scope, column in (("group", "scope_group_id"), ("user", "owner_user_qq")):
        op.create_index(
            f"idx_memory_tree_{scope}",
            "memory_tree_nodes",
            ["bot_id", column, "status"],
            postgresql_where=sa.text(f"scope_type = '{scope}'"),
        )
        op.create_index(
            f"uq_memory_tree_{scope}_root",
            "memory_tree_nodes",
            ["bot_id", column],
            unique=True,
            postgresql_where=sa.text(f"scope_type = '{scope}' AND node_type = 'root'"),
        )
    op.create_index(
        "idx_memory_tree_cue_terms", "memory_tree_nodes", ["cue_terms"], postgresql_using="gin"
    )
    op.create_index(
        "idx_memory_tree_summary_trgm",
        "memory_tree_nodes",
        ["summary_text"],
        postgresql_using="gin",
        postgresql_ops={"summary_text": "gin_trgm_ops"},
    )

    op.create_table(
        "memory_tree_edges",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("parent_id", sa.BigInteger(), primary_key=True),
        sa.Column("child_id", sa.BigInteger(), primary_key=True),
        sa.Column("edge_kind", sa.Text(), primary_key=True, server_default="hierarchy"),
        sa.Column("edge_cost", postgresql.REAL(), nullable=False, server_default="2.0"),
        _timestamp("updated_at", with_default=True),
        sa.CheckConstraint("edge_kind IN ('hierarchy', 'shortcut')", name="ck_memory_edge_kind"),
        sa.CheckConstraint("edge_cost BETWEEN 0.4 AND 20.0", name="ck_memory_edge_cost"),
        sa.CheckConstraint("parent_id <> child_id", name="ck_memory_edge_distinct"),
        sa.ForeignKeyConstraint(
            ["bot_id", "parent_id"],
            ["memory_tree_nodes.bot_id", "memory_tree_nodes.id"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "child_id"],
            ["memory_tree_nodes.bot_id", "memory_tree_nodes.id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index("idx_memory_edges_child", "memory_tree_edges", ["bot_id", "child_id"])

    op.create_table(
        "memory_scratchpad",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("scope_group_id", sa.BigInteger(), nullable=False),
        sa.Column("owner_user_qq", sa.BigInteger()),
        sa.Column("origin", sa.Text(), nullable=False),
        sa.Column("source_node_id", sa.BigInteger()),
        _text_array("source_msg_ids"),
        _entity_qqs(),
        sa.Column("summary_text", sa.Text(), nullable=False),
        _text_array("cue_terms"),
        sa.Column("corrected", sa.Boolean(), nullable=False, server_default=sa.false()),
        _timestamp("created_at", with_default=True),
        _timestamp("last_accessed_at"),
        _timestamp("expires_at"),
        _timestamp("consolidated_at"),
        sa.CheckConstraint(
            "origin IN ('l4a_fact', 'm2_recalled', 'l4c_assoc', 'l2_note')",
            name="ck_memory_scratchpad_origin",
        ),
        sa.UniqueConstraint(
            "bot_id", "scope_group_id", "source_node_id", name="uq_memory_scratchpad_source"
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "source_node_id"],
            ["memory_tree_nodes.bot_id", "memory_tree_nodes.id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "idx_memory_scratchpad_group", "memory_scratchpad", ["bot_id", "scope_group_id", "id"]
    )
    op.create_index("idx_memory_scratchpad_expiry", "memory_scratchpad", ["expires_at"])

    op.create_table(
        "memory_attribution_log",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("group_id", sa.BigInteger(), nullable=False),
        sa.Column("source_node_id", sa.BigInteger(), nullable=False),
        sa.Column("reply_msg_id", sa.Text(), nullable=False),
        sa.Column("reply_text", sa.Text(), nullable=False),
        sa.Column("verdict", sa.Text(), nullable=False, server_default="pending"),
        sa.Column("reason", sa.Text(), nullable=False, server_default=""),
        _timestamp("created_at", with_default=True),
        _timestamp("decided_at"),
        _timestamp("applied_at"),
        sa.CheckConstraint(
            "verdict IN ('pending', 'used_positive', 'ignored', 'contradicted')",
            name="ck_memory_attribution_verdict",
        ),
        sa.UniqueConstraint(
            "bot_id",
            "group_id",
            "reply_msg_id",
            "source_node_id",
            name="uq_memory_attribution_reply",
        ),
        sa.ForeignKeyConstraint(
            ["bot_id", "source_node_id"],
            ["memory_tree_nodes.bot_id", "memory_tree_nodes.id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "idx_memory_attribution_pending",
        "memory_attribution_log",
        ["bot_id", "group_id", "created_at"],
        postgresql_where=sa.text("verdict = 'pending'"),
    )
    op.create_index(
        "idx_memory_attribution_node",
        "memory_attribution_log",
        ["bot_id", "source_node_id", "decided_at"],
    )

    op.create_table(
        "memory_dreaming_logs",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("bot_id", sa.Text(), nullable=False),
        sa.Column("local_date", sa.Date(), nullable=False),
        sa.Column("mode", sa.Text(), nullable=False),
        _json_array("changes"),
        _timestamp("created_at", with_default=True),
        sa.CheckConstraint("mode IN ('dry_run', 'active')", name="ck_memory_dreaming_mode"),
        sa.UniqueConstraint("bot_id", "local_date", "mode", name="uq_memory_dreaming_date"),
    )

    op.create_table(
        "memory_extraction_watermarks",
        sa.Column("bot_id", sa.Text(), primary_key=True),
        sa.Column("group_id", sa.BigInteger(), primary_key=True),
        sa.Column("covered_until_msg_id", sa.Text(), nullable=False),
        sa.Column("covered_until_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("receipt_id", sa.BigInteger()),
        _timestamp("updated_at", with_default=True),
    )

    _backfill_existing_memory()


def _backfill_existing_memory() -> None:
    # Historical impressions are group-private. Only their observed names seed the alias history.
    op.execute("""
        INSERT INTO user_global_profiles (bot_id, user_qq, primary_alias, known_aliases, updated_at)
        SELECT bot_id, user_qq,
               (array_agg(nickname ORDER BY updated_at DESC, group_id))[1],
               jsonb_agg(jsonb_build_object(
                   'group_id', group_id, 'alias', nickname,
                   'first_seen_at', updated_at, 'last_seen_at', updated_at
               ) ORDER BY updated_at, group_id),
               max(updated_at)
        FROM user_impressions
        WHERE btrim(nickname) <> ''
        GROUP BY bot_id, user_qq
    """)
    # M3 notes stay in their original groups and the original table is kept for downgrade.
    op.execute("""
        INSERT INTO memory_tree_nodes (bot_id, scope_type, scope_group_id, node_type, title)
        SELECT bot_id, 'group', scope_group_id, 'root', '群记忆'
        FROM memory_notes GROUP BY bot_id, scope_group_id
    """)
    op.execute("""
        INSERT INTO memory_tree_nodes (bot_id, scope_type, scope_group_id, node_type, title)
        SELECT bot_id, 'group', scope_group_id, 'topic', '历史记忆'
        FROM memory_tree_nodes WHERE node_type = 'root'
    """)
    op.execute("""
        INSERT INTO memory_tree_nodes (
            bot_id, scope_type, scope_group_id, node_type, title, summary_text,
            cue_terms, entity_qqs, utility_score, created_at, updated_at
        )
        SELECT bot_id, 'group', scope_group_id, 'leaf', left(summary_text, 80), summary_text,
               keywords, entity_qqs, importance, created_at, created_at
        FROM memory_notes
    """)
    op.execute("""
        INSERT INTO memory_tree_edges (bot_id, parent_id, child_id)
        SELECT parent.bot_id, parent.id, child.id
        FROM memory_tree_nodes AS parent
        JOIN memory_tree_nodes AS child USING (bot_id, scope_group_id)
        WHERE (parent.node_type = 'root' AND child.node_type = 'topic')
           OR (parent.node_type = 'topic' AND child.node_type = 'leaf')
    """)


def downgrade() -> None:
    op.drop_table("memory_extraction_watermarks")
    op.drop_table("memory_dreaming_logs")
    op.drop_table("memory_attribution_log")
    op.drop_table("memory_scratchpad")
    op.drop_table("memory_tree_edges")
    op.drop_table("memory_tree_nodes")
    for column in ("last_consolidated_at", "version", "evidence_count"):
        op.drop_column("user_impressions", column)
    op.drop_table("user_global_profiles")
    op.drop_table("reaction_emoji_catalog")
