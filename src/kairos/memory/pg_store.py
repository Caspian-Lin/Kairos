"""PostgreSQL persistence shared by the bot runtimes."""

import asyncio
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import asyncpg

from kairos.config import MemoryConfig, PostgresConfig
from kairos.harness.compactor import clip_to_tokens
from kairos.memory.provider import bound_scratchpad, is_staged_fact
from kairos.models import (
    AuditRecord,
    ConsolidatedUserImpression,
    ContextSummary,
    DreamingAuditRecord,
    EmojiCatalogEntry,
    GroupEmojiStats,
    InspirationItem,
    InspirationStatus,
    MediaAsset,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryExtractionWatermark,
    MemoryNodeStatus,
    MemoryNote,
    MemoryScope,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    UserAlias,
    UserGlobalProfile,
    UserImpression,
)
from kairos.subagent.types import ToolJobRecord

_INSERT_MESSAGE = """
    INSERT INTO group_messages (
        bot_id, group_id, msg_id, sender_qq, sender_alias, content,
        reply_to_msg_id, is_bot, created_at, event_kind
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
    ON CONFLICT (bot_id, group_id, msg_id) DO NOTHING
    RETURNING id
"""

_SELECT_RECENT_MESSAGES = """
    SELECT bot_id, group_id, msg_id, sender_qq, sender_alias, content,
           reply_to_msg_id, is_bot, created_at, event_kind
    FROM group_messages
    WHERE bot_id = $1 AND group_id = $2
    ORDER BY created_at DESC, id DESC
    LIMIT $3
"""

_SELECT_RECENT_MESSAGES_AFTER_RESET = """
    WITH anchor AS (
        SELECT id FROM group_messages
        WHERE bot_id = $1 AND group_id = $2 AND msg_id = $4
    )
    SELECT bot_id, group_id, msg_id, sender_qq, sender_alias, content,
           reply_to_msg_id, is_bot, created_at, event_kind
    FROM group_messages
    WHERE bot_id = $1 AND group_id = $2
      AND ($5::timestamptz IS NULL OR COALESCE(id > (SELECT id FROM anchor), created_at > $5))
    ORDER BY id DESC
    LIMIT $3
"""

_SELECT_RESET_ANCHOR = """
    SELECT msg_id, (
        SELECT max(created_at) FROM group_messages WHERE bot_id = $1 AND group_id = $2
    ) AS latest_source_at
    FROM group_messages
    WHERE bot_id = $1 AND group_id = $2
    ORDER BY id DESC
    LIMIT 1
"""

_INSERT_AUDIT_LOG = """
    INSERT INTO decision_audit_logs (
        bot_id, group_id, context_snapshot, gate_output, main_vetoed, final_reply,
        stale_action, latency_ms, human_label, created_at, action_type, target_msg_id, emoji_id
    )
    VALUES ($1, $2, $3::jsonb, $4::jsonb, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    RETURNING id
"""

_INSERT_SUMMARY = """
    INSERT INTO context_summaries (
        bot_id, group_id, summary_text, covered_until_msg_id, covered_until_at,
        token_estimate, created_at, uses_receipt_order
    )
    SELECT $1::text, $2::bigint, $3::text, $4::text, $5::timestamptz, $6::integer, $7::timestamptz,
           $8::boolean
    WHERE NOT EXISTS (
        SELECT 1 FROM context_summaries
        WHERE bot_id = $1 AND group_id = $2 AND summary_text = '' AND created_at >= $7
    )
    ON CONFLICT (bot_id, group_id, covered_until_msg_id) DO NOTHING
"""

_INSERT_RESET_SUMMARY = """
    INSERT INTO context_summaries (
        bot_id, group_id, summary_text, covered_until_msg_id, covered_until_at,
        token_estimate, created_at, uses_receipt_order
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (bot_id, group_id, covered_until_msg_id) DO UPDATE
    SET summary_text = '', token_estimate = 0,
        covered_until_at = EXCLUDED.covered_until_at, created_at = EXCLUDED.created_at,
        uses_receipt_order = EXCLUDED.uses_receipt_order
    WHERE EXCLUDED.created_at >= context_summaries.created_at
"""

_SELECT_RECENT_SUMMARIES = """
    WITH latest_reset AS (
        SELECT * FROM context_summaries
        WHERE bot_id = $1 AND group_id = $2 AND summary_text = ''
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    ), recent AS (
        SELECT * FROM context_summaries
        WHERE bot_id = $1 AND group_id = $2 AND summary_text <> ''
          AND created_at > COALESCE((SELECT created_at FROM latest_reset), '-infinity')
        ORDER BY covered_until_at DESC, id DESC
        LIMIT $3
    )
    SELECT bot_id, group_id, summary_text, covered_until_msg_id, covered_until_at,
           token_estimate, created_at, uses_receipt_order
    FROM (
        SELECT * FROM recent
        UNION ALL
        SELECT * FROM latest_reset
    ) AS history
    ORDER BY covered_until_at DESC, id DESC
"""

_UPSERT_IMPRESSION = """
    INSERT INTO user_impressions (
        bot_id, group_id, user_qq, nickname, impression_summary, affinity_score, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (bot_id, group_id, user_qq) DO UPDATE
    SET nickname = EXCLUDED.nickname,
        impression_summary = EXCLUDED.impression_summary,
        affinity_score = EXCLUDED.affinity_score,
        updated_at = EXCLUDED.updated_at
    WHERE user_impressions.updated_at <= EXCLUDED.updated_at
"""

_SELECT_IMPRESSIONS = """
    SELECT bot_id, group_id, user_qq, nickname, impression_summary, affinity_score, updated_at
    FROM user_impressions
    WHERE bot_id = $1 AND group_id = $2 AND user_qq = ANY($3::bigint[])
    ORDER BY user_qq
    LIMIT $4
"""

_INSERT_NOTE = """
    INSERT INTO memory_notes (
        bot_id, scope_group_id, entity_qqs, summary_text, keywords, importance,
        last_recalled_at, created_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
"""

_RECALL_NOTES = """
    SELECT bot_id, scope_group_id, entity_qqs, summary_text, keywords, importance,
           last_recalled_at, created_at
    FROM memory_notes
    WHERE bot_id = $1 AND scope_group_id = $2
      AND (keywords && $3::text[] OR ($4 <> '' AND (summary_text % $4 OR summary_text <% $4)))
    ORDER BY (keywords && $3::text[])::int + CASE WHEN $4::text <> '' THEN GREATEST(
                 similarity(summary_text, $4), word_similarity(summary_text, $4)
             ) ELSE 0 END DESC,
             importance DESC, created_at DESC, id DESC
    LIMIT $5
"""


_USER_PRESENT = """
    EXISTS (SELECT 1 FROM group_messages AS m
            WHERE m.bot_id = n.bot_id AND m.group_id = $2 AND m.sender_qq = n.owner_user_qq)
    OR EXISTS (SELECT 1 FROM user_global_profiles AS p
               WHERE p.bot_id = n.bot_id AND p.user_qq = n.owner_user_qq
                 AND p.known_aliases @> jsonb_build_array(jsonb_build_object('group_id', $2::bigint)))
"""

_STAGED_FACT = "consolidated_at IS NULL AND (origin = 'l4a_fact' OR corrected)"
_PENDING_MESSAGES = """
    WITH watermark AS (
        SELECT receipt_id, covered_until_at
        FROM memory_extraction_watermarks WHERE bot_id = $1 AND group_id = $2
    )
    SELECT m.* FROM group_messages AS m
    WHERE m.bot_id = $1 AND m.group_id = $2
      AND m.id > COALESCE((SELECT receipt_id FROM watermark), 0)
      AND m.created_at > COALESCE(
          (SELECT covered_until_at FROM watermark WHERE receipt_id IS NULL), '-infinity'
      )
"""

_SCRATCHPAD_READ = f"""
    SELECT s.* FROM memory_scratchpad AS s
    LEFT JOIN memory_tree_nodes AS n ON n.id = s.source_node_id AND n.bot_id = s.bot_id
    WHERE s.bot_id = $1 AND s.scope_group_id = $2
      AND (s.expires_at IS NULL OR s.expires_at > statement_timestamp()
           OR (({_STAGED_FACT}) AND s.origin <> 'l2_note'))
      AND (s.source_node_id IS NULL OR (
        (n.status <> 'superseded' OR s.corrected) AND (
          (n.scope_type = 'group' AND n.scope_group_id = $2) OR
          (NOT $3::boolean AND n.scope_type = 'user' AND s.owner_user_qq = n.owner_user_qq AND ({_USER_PRESENT}))
        )
      ))
    ORDER BY s.id
"""

_SOURCE_SCOPE = f"""
    SELECT scope_type, owner_user_qq, status, node_type FROM memory_tree_nodes AS n
    WHERE bot_id = $1 AND id = $3 AND (
        (scope_type = 'group' AND scope_group_id = $2) OR
        (NOT $4::boolean AND scope_type = 'user' AND ({_USER_PRESENT}))
    )
"""

_SCRATCHPAD_INSERT = """
    INSERT INTO memory_scratchpad (
        bot_id, scope_group_id, owner_user_qq, origin, source_node_id, source_msg_ids,
        entity_qqs, summary_text, cue_terms, corrected, created_at, last_accessed_at,
        expires_at, consolidated_at
    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
    ON CONFLICT (bot_id, scope_group_id, source_node_id) DO UPDATE
    SET last_accessed_at = GREATEST(memory_scratchpad.last_accessed_at, EXCLUDED.last_accessed_at),
        corrected = memory_scratchpad.corrected OR EXCLUDED.corrected,
        summary_text = CASE WHEN EXCLUDED.corrected THEN EXCLUDED.summary_text
                       ELSE memory_scratchpad.summary_text END,
        origin = CASE WHEN EXCLUDED.corrected THEN EXCLUDED.origin ELSE memory_scratchpad.origin END,
        cue_terms = CASE WHEN EXCLUDED.corrected THEN EXCLUDED.cue_terms ELSE memory_scratchpad.cue_terms END,
        source_msg_ids = CASE WHEN EXCLUDED.corrected THEN EXCLUDED.source_msg_ids
                         ELSE memory_scratchpad.source_msg_ids END,
        consolidated_at = CASE WHEN EXCLUDED.corrected THEN NULL
                          ELSE memory_scratchpad.consolidated_at END,
        expires_at = CASE WHEN EXCLUDED.corrected THEN EXCLUDED.expires_at
                     ELSE memory_scratchpad.expires_at END
"""

_EXTRACTION_WATERMARK_UPSERT = """
    INSERT INTO memory_extraction_watermarks (
        bot_id, group_id, covered_until_msg_id, covered_until_at, receipt_id, updated_at
    ) VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (bot_id, group_id) DO UPDATE
    SET covered_until_msg_id = EXCLUDED.covered_until_msg_id,
        covered_until_at = EXCLUDED.covered_until_at, receipt_id = EXCLUDED.receipt_id,
        updated_at = EXCLUDED.updated_at
"""

_LOAD_EXTRACTION_WATERMARK = """
    SELECT * FROM memory_extraction_watermarks WHERE bot_id = $1 AND group_id = $2
"""

_TREE_COLUMNS = """
    bot_id, scope_type, scope_group_id, owner_user_qq, node_type, status, title, summary_text,
    cue_terms, entity_qqs, source_msg_ids, utility_score, embedding_json, superseded_by,
    last_used_at, created_at, updated_at
"""

_TREE_INSERT = f"""
    INSERT INTO memory_tree_nodes ({_TREE_COLUMNS})
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb, $14, $15, $16, $17)
    RETURNING *
"""

_TREE_UPDATE = f"""
    UPDATE memory_tree_nodes SET ({_TREE_COLUMNS}) = (
        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb, $14, $15, $16, $17
    ) WHERE id = $18 AND bot_id = $1 AND scope_type = $2
      AND scope_group_id IS NOT DISTINCT FROM $3::bigint
      AND owner_user_qq IS NOT DISTINCT FROM $4::bigint
      AND node_type = $5
    RETURNING *
"""

_TREE_EDGE_UPSERT = """
    INSERT INTO memory_tree_edges (bot_id, parent_id, child_id, edge_cost, edge_kind, updated_at)
    SELECT $1, $2, $3, $4, $5, $6 FROM memory_tree_nodes AS parent
    JOIN memory_tree_nodes AS child ON child.id = $3 AND child.bot_id = parent.bot_id
        AND child.scope_type = parent.scope_type
        AND child.scope_group_id IS NOT DISTINCT FROM parent.scope_group_id
        AND child.owner_user_qq IS NOT DISTINCT FROM parent.owner_user_qq
    WHERE parent.bot_id = $1 AND parent.id = $2 AND parent.node_type <> 'leaf'
      AND child.node_type <> 'root' AND ($5 = 'hierarchy' OR parent.node_type = 'root')
    ON CONFLICT (bot_id, parent_id, child_id, edge_kind) DO UPDATE
    SET edge_cost = EXCLUDED.edge_cost, updated_at = EXCLUDED.updated_at
    RETURNING child_id
"""

_MEMORY_VECTOR_NODES = """
    FROM memory_tree_nodes
    WHERE bot_id = $1 AND scope_type = $2 AND (scope_group_id = $3 OR owner_user_qq = $3)
      AND status <> 'superseded' AND ($4::boolean OR status <> 'folded_archive')
      AND (node_type = 'leaf' OR (node_type = 'topic' AND status = 'active'))
      AND summary_text <> '' AND jsonb_typeof(embedding_json) = 'array'
      AND embedding_json <> '[]'::jsonb
"""
_MEMORY_VECTOR_SIGNATURE = "SELECT count(*), max(updated_at) " + _MEMORY_VECTOR_NODES

_TREE_CANDIDATES = """
    WITH RECURSIVE eligible AS NOT MATERIALIZED (
        SELECT * FROM memory_tree_nodes
        WHERE bot_id = $1 AND scope_type = $2 AND (scope_group_id = $3 OR owner_user_qq = $3)
          AND status <> 'superseded' AND ($7::boolean OR status <> 'folded_archive')
    ), small_tree AS (
        SELECT count(*) <= $9::integer AS fits FROM (
            SELECT id FROM eligible WHERE node_type = 'leaf' LIMIT ($9::bigint + 1)
        ) AS leaves
    ), matching_topics AS (
        SELECT id FROM eligible WHERE node_type = 'topic'
          AND (cue_terms && $4::text[] OR title ILIKE ANY($5::text[]))
    ), matching_summaries AS (
        SELECT id FROM eligible
        WHERE node_type = 'topic' AND status = 'active' AND summary_text <> ''
          AND (id IN (SELECT id FROM matching_topics) OR summary_text ILIKE ANY($5)
               OR summary_text % ANY($4) OR summary_text %> ANY($4))
    ), embedding_leaves AS (
        SELECT id FROM eligible
        WHERE $8::boolean AND NOT (SELECT fits FROM small_tree) AND node_type = 'leaf'
          AND embedding_json IS NOT NULL AND embedding_json <> '[]'::jsonb
        ORDER BY utility_score DESC, updated_at DESC, id DESC LIMIT $9
    ), seeds AS (
        SELECT id FROM eligible WHERE node_type = 'root' OR (SELECT fits FROM small_tree)
        UNION
        SELECT id FROM eligible
        WHERE NOT (SELECT fits FROM small_tree) AND node_type = 'leaf'
          AND (cue_terms && $4 OR entity_qqs && $6::bigint[] OR title ILIKE ANY($5)
               OR summary_text ILIKE ANY($5) OR summary_text % ANY($4)
               OR summary_text %> ANY($4))
        UNION
        SELECT child.id FROM matching_topics AS topic
        JOIN memory_tree_edges AS edge ON edge.bot_id = $1 AND edge.parent_id = topic.id
          AND edge.edge_kind = 'hierarchy'
        JOIN eligible AS child ON child.id = edge.child_id AND child.node_type = 'leaf'
        WHERE NOT (SELECT fits FROM small_tree)
        UNION
        SELECT id FROM embedding_leaves
        UNION
        SELECT id FROM eligible WHERE id = ANY($10::bigint[])
        UNION
        SELECT id FROM matching_summaries
        UNION
        (SELECT id FROM eligible
         WHERE $8::boolean AND NOT (SELECT fits FROM small_tree)
           AND node_type = 'topic' AND status = 'active' AND summary_text <> ''
           AND embedding_json IS NOT NULL AND embedding_json <> '[]'::jsonb
         ORDER BY utility_score DESC, updated_at DESC, id DESC LIMIT $9)
    ), candidates AS (
        SELECT id FROM seeds
        UNION
        SELECT parent.id FROM candidates AS child
        JOIN memory_tree_edges AS edge ON edge.bot_id = $1 AND edge.child_id = child.id
        JOIN eligible AS parent ON parent.id = edge.parent_id AND parent.node_type <> 'leaf'
    )
    SELECT node.* FROM candidates JOIN eligible AS node USING (id) ORDER BY node.id
"""

MAX_ACTIVE_LEAVES_PER_TOPIC = 60
COMPACT_BATCH_MIN = 8
MIN_RETAINED_LEAVES_PER_TOPIC = 45


@dataclass(frozen=True, slots=True)
class MemoryPromotion:
    item_id: int
    origin_group_id: int
    node: MemoryTreeNode
    topic: str
    related_node_id: int | None = None
    supersedes_node_id: int | None = None
    topic_summary: str = ""
    topic_embedding: list[float] | None = None


@dataclass(frozen=True, slots=True)
class TopicCompaction:
    group_id: int
    topic_id: int
    leaves: Sequence[MemoryTreeNode]
    summary_text: str
    cue_terms: Sequence[str] = ()
    embedding: list[float] | None = None
    topic_summary: str = ""
    topic_embedding: list[float] | None = None


_INSERT_INSPIRATION = """
    INSERT INTO inspiration_queue (
        bot_id, source, external_id, summary, inner_thought, url, media_relpath,
        score, topics, status, created_at, expires_at, media_asset_id
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    ON CONFLICT (bot_id, source, external_id) DO NOTHING
"""

_MEDIA_VISIBLE = """
    m.visibility <> 'quarantined'
    AND (m.expires_at IS NULL OR m.expires_at > statement_timestamp())
    AND (m.visibility = 'bot_public' OR m.origin_group_id = {group})
"""

_MEDIA_COLUMNS = tuple(name for name in MediaAsset.model_fields if name != "id")
_MEDIA_IMMUTABLE = {"bot_id", "sha256", "origin_group_id", "created_at"}
_UPSERT_MEDIA = f"""
    INSERT INTO media_assets ({", ".join(_MEDIA_COLUMNS)})
    VALUES ({", ".join(f"${index}" for index in range(1, len(_MEDIA_COLUMNS) + 1))})
    ON CONFLICT (bot_id, sha256, COALESCE(origin_group_id, 0)) DO UPDATE
    SET {", ".join(f"{name} = EXCLUDED.{name}" for name in _MEDIA_COLUMNS if name not in _MEDIA_IMMUTABLE)}
    RETURNING *
"""

_INSPIRATION_DELIVERABLE = f"""
    i.status = 'latent' AND i.expires_at > statement_timestamp()
    AND ({{group}}::bigint IS NULL OR (
        NOT EXISTS (
            SELECT 1 FROM inspiration_group_deliveries AS d
            WHERE d.bot_id = i.bot_id AND d.group_id = {{group}} AND d.inspiration_id = i.id
        )
        AND (i.media_asset_id IS NULL OR EXISTS (
            SELECT 1 FROM media_assets AS m WHERE m.bot_id = i.bot_id AND m.id = i.media_asset_id
              AND {_MEDIA_VISIBLE}
        ))
        AND (i.media_asset_id IS NOT NULL OR i.media_relpath IS NULL OR (
            EXISTS (
                SELECT 1 FROM media_assets AS m
                WHERE m.bot_id = i.bot_id AND m.rel_path = i.media_relpath
            )
            AND NOT EXISTS (
                SELECT 1 FROM media_assets AS m
                WHERE m.bot_id = i.bot_id AND m.rel_path = i.media_relpath AND NOT ({_MEDIA_VISIBLE})
            )
        ))
    ))
"""

_RECALL_INSPIRATIONS = f"""
    SELECT i.* FROM inspiration_queue AS i
    WHERE i.bot_id = $1 AND {_INSPIRATION_DELIVERABLE.format(group="$4")}
      AND i.topics && $2::text[]
    ORDER BY i.score DESC, i.created_at DESC, i.id DESC
    LIMIT $3
"""

_PICK_INSPIRATION = f"""
    SELECT i.* FROM inspiration_queue AS i
    WHERE i.bot_id = $1 AND {_INSPIRATION_DELIVERABLE.format(group="$3")}
      AND i.score >= $2
    ORDER BY i.score DESC, i.created_at DESC, i.id DESC
    LIMIT 1
"""

_MARK_GROUP_INSPIRATION = f"""
    INSERT INTO inspiration_group_deliveries (bot_id, group_id, inspiration_id, status)
    SELECT i.bot_id, $4, i.id, $3 FROM inspiration_queue AS i
    WHERE i.bot_id = $1 AND i.id = $2 AND {_INSPIRATION_DELIVERABLE.format(group="$4")}
    ON CONFLICT DO NOTHING
    RETURNING inspiration_id
"""

_MARK_INSPIRATION = """
    UPDATE inspiration_queue SET status = $3
    WHERE bot_id = $1 AND id = $2 AND status = 'latent'
      AND (
          ($3 IN ('shared', 'mentioned') AND expires_at > statement_timestamp())
          OR ($3 = 'expired' AND expires_at <= statement_timestamp())
      )
    RETURNING id
"""

_EXPIRE_INSPIRATIONS = """
    WITH purged AS (
        DELETE FROM inspiration_queue
        WHERE bot_id = $1 AND expires_at <= statement_timestamp() - INTERVAL '7 days'
        RETURNING id
    ), expired AS (
        UPDATE inspiration_queue SET status = 'expired'
        WHERE bot_id = $1 AND status = 'latent'
          AND expires_at <= statement_timestamp()
          AND expires_at > statement_timestamp() - INTERVAL '7 days'
        RETURNING id
    ), cleared_deliveries AS (
        DELETE FROM inspiration_group_deliveries AS d USING purged AS p
        WHERE d.bot_id = $1 AND d.inspiration_id = p.id
    )
    SELECT (SELECT count(*) FROM expired) + (SELECT count(*) FROM purged)
"""


_LOCK_PROACTIVE_SHARE = "SELECT pg_advisory_xact_lock(hashtextextended($1::text, $2::bigint))"

_COUNT_PROACTIVE_SHARES = """
    SELECT count(*) FILTER (WHERE created_at >= $4) AS daily_count, max(created_at) AS latest
    FROM decision_audit_logs
    WHERE bot_id = $1 AND group_id = $2
      AND stale_action = 'PROACTIVE_SHARE_RESERVATION' AND created_at >= $3
"""


class PgStore:
    """Persist messages, context, group memories, and inspirations with one pool."""

    def __init__(self, config: PostgresConfig) -> None:
        self._config = config
        self._pool: asyncpg.Pool | None = None
        self._lifecycle_lock = asyncio.Lock()

    async def connect(self) -> None:
        async with self._lifecycle_lock:
            if self._pool is None:
                self._pool = await asyncpg.create_pool(
                    dsn=self._config.dsn,
                    min_size=self._config.pool_min_size,
                    max_size=self._config.pool_max_size,
                )

    async def close(self) -> None:
        async with self._lifecycle_lock:
            pool = self._pool
            if pool is not None:
                self._pool = None
                await pool.close()

    def _connected_pool(self) -> asyncpg.Pool:
        pool = self._pool
        if pool is None:
            raise RuntimeError("PgStore has no open connection pool.")
        return pool

    async def create_tool_job(self, job: ToolJobRecord) -> None:
        await self._connected_pool().execute(
            """
            INSERT INTO tool_jobs (
                id, bot_id, group_id, tool_name, status, request_text, requester_qq,
                requester_alias, origin_msg_id, origin_context_generation, origin_seq,
                workspace_dir, created_at, expires_at, initiator
            ) VALUES ($1,$2,$3,$4,'queued',$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
            """,
            job.id,
            job.bot_id,
            job.group_id,
            job.tool_name,
            job.request_text,
            job.requester_qq,
            job.requester_alias,
            job.origin_msg_id,
            job.origin_context_generation,
            job.origin_seq,
            job.workspace_dir,
            job.created_at,
            job.expires_at,
            job.initiator,
        )

    async def mark_tool_job_running(self, job: ToolJobRecord) -> bool:
        return bool(
            await self._connected_pool().fetchval(
                """
            UPDATE tool_jobs SET status = 'running', started_at = $2
            WHERE id = $1 AND status = 'queued' AND expires_at > $2
            RETURNING true
            """,
                job.id,
                job.started_at,
            )
        )

    async def finish_tool_job(self, job: ToolJobRecord) -> bool:
        if job.status in {"queued", "running"}:
            raise ValueError("Expected a terminal job status")
        return bool(
            await self._connected_pool().fetchval(
                """
            UPDATE tool_jobs
            SET status = $2, finished_at = $3, result_summary = $4, result_payload = $5::jsonb,
                error_type = $6
            WHERE id = $1 AND delivered_msg_id IS NULL
                AND (status IN ('queued', 'running')
                    OR ($2 IN ('cancelled', 'expired') AND status IN ('succeeded', 'failed')))
            RETURNING true
            """,
                job.id,
                job.status,
                job.finished_at,
                job.result_summary,
                json.dumps(job.result_payload, ensure_ascii=False),
                job.error_type,
            )
        )

    async def mark_tool_job_delivered(self, job_id: str, msg_id: str) -> bool:
        return bool(
            await self._connected_pool().fetchval(
                """
            UPDATE tool_jobs SET delivered_msg_id = $2
            WHERE id = $1 AND status IN ('succeeded', 'failed')
                AND (delivered_msg_id IS NULL OR delivered_msg_id = $2)
            RETURNING true
            """,
                job_id,
                msg_id,
            )
        )

    async def cancel_stale_tool_jobs(self, bot_id: str) -> int:
        status = await self._connected_pool().execute(
            """
            UPDATE tool_jobs
            SET status = CASE WHEN expires_at <= now() THEN 'expired' ELSE 'cancelled' END,
                finished_at = COALESCE(finished_at, now()), error_type = 'interrupted'
            WHERE bot_id = $1 AND delivered_msg_id IS NULL
                AND status IN ('queued', 'running')
            """,
            bot_id,
        )
        return int(status.rsplit(" ", 1)[-1])

    async def list_recent_tool_jobs(
        self,
        bot_id: str,
        group_id: int,
        *,
        limit: int = 20,
    ) -> list[ToolJobRecord]:
        rows = await self._connected_pool().fetch(
            """
            SELECT * FROM tool_jobs WHERE bot_id = $1 AND group_id = $2
            ORDER BY created_at DESC LIMIT $3
            """,
            bot_id,
            group_id,
            _query_limit(limit),
        )
        return [ToolJobRecord.model_validate(_json_row(row, "result_payload")) for row in rows]

    async def save_message(self, msg: NormalizedMessage) -> int | Literal[False]:
        row = await self._connected_pool().fetchrow(
            _INSERT_MESSAGE,
            msg.bot_id,
            msg.group_id,
            msg.msg_id,
            msg.sender_qq,
            msg.sender_alias,
            msg.content,
            msg.reply_to_msg_id,
            msg.is_bot,
            msg.created_at,
            msg.event_kind,
        )
        return int(row["id"]) if row is not None else False

    async def load_recent_messages(
        self, bot_id: str, group_id: int, limit: int = 40
    ) -> list[NormalizedMessage]:
        """Restore individual arrivals in chronological order for session warmup."""
        rows = await self._connected_pool().fetch(_SELECT_RECENT_MESSAGES, bot_id, group_id, limit)
        return _restored_messages(rows)

    async def list_history_groups(
        self, bot_id: str, allowed_groups: Sequence[int], limit: int | None = None
    ) -> list[int]:
        rows = await self._connected_pool().fetch(
            """
            SELECT DISTINCT group_id FROM group_messages
            WHERE bot_id = $1 AND ($2::bigint[] IS NULL OR group_id = ANY($2))
            ORDER BY group_id LIMIT $3
            """,
            bot_id,
            list(allowed_groups) if allowed_groups else None,
            limit,
        )
        return [row["group_id"] for row in rows]

    async def load_group_history(
        self, bot_id: str, group_id: int, *, before: int | None, limit: int
    ) -> list[tuple[int, NormalizedMessage]]:
        rows = await self._connected_pool().fetch(
            """
            SELECT id, bot_id, group_id, msg_id, sender_qq, sender_alias, content,
                   reply_to_msg_id, is_bot, created_at, event_kind
            FROM group_messages
            WHERE bot_id = $1 AND group_id = $2 AND ($3::bigint IS NULL OR id < $3)
            ORDER BY id DESC LIMIT $4
            """,
            bot_id,
            group_id,
            before,
            limit,
        )
        return [(row["id"], _normalized_message(row)) for row in rows]

    async def search_group_messages(
        self,
        bot_id: str,
        group_id: int,
        terms: Sequence[str],
        *,
        exclude_msg_ids: Sequence[str] = (),
        limit: int = 4,
    ) -> list[NormalizedMessage]:
        """Fallback search over persisted verbatim group chat archive."""
        cleaned = list(dict.fromkeys(term.strip() for term in terms if len(term.strip()) >= 2))[:12]
        if not cleaned or limit <= 0:
            return []
        patterns = [_search_pattern(term) for term in cleaned]
        rows = await self._connected_pool().fetch(
            """
            SELECT id, bot_id, group_id, msg_id, sender_qq, sender_alias, content,
                   reply_to_msg_id, is_bot, created_at, event_kind
            FROM group_messages
            WHERE bot_id = $1 AND group_id = $2 AND event_kind = 'message'
              AND NOT (msg_id = ANY($3::text[]))
              AND (content ILIKE ANY($4::text[]) OR content % ANY($5::text[]))
            ORDER BY (
                SELECT count(*) FROM unnest($4::text[]) AS pat WHERE content ILIKE pat
            ) DESC, created_at DESC, id DESC
            LIMIT $6
            """,
            bot_id,
            group_id,
            list(exclude_msg_ids),
            patterns,
            cleaned,
            _query_limit(limit),
        )
        return [_normalized_message(row) for row in rows]

    async def resolve_reset_watermark(self, watermark: ContextSummary) -> ContextSummary:
        """Anchor on the last saved receipt after the caller has paused this group's writes."""
        if watermark.summary_text:
            raise ValueError("Only an empty reset marker can be resolved")
        anchor = await self._connected_pool().fetchrow(
            _SELECT_RESET_ANCHOR, watermark.bot_id, watermark.group_id
        )
        if anchor is None:
            return watermark.model_copy(update={"uses_receipt_order": False})
        return watermark.model_copy(
            update={
                "covered_until_msg_id": anchor["msg_id"],
                "covered_until_at": max(watermark.covered_until_at, anchor["latest_source_at"]),
                "uses_receipt_order": True,
            }
        )

    async def load_recent_messages_after_reset(
        self, bot_id: str, group_id: int, watermark: ContextSummary | None = None, limit: int = 40
    ) -> list[NormalizedMessage]:
        """Restore receipt order, applying a persisted reset boundary when supplied."""
        if watermark is not None and (
            watermark.bot_id != bot_id or watermark.group_id != group_id or watermark.summary_text
        ):
            raise ValueError("A reset marker for the requested group is required")
        if limit <= 0:
            return []
        rows = await self._connected_pool().fetch(
            _SELECT_RECENT_MESSAGES_AFTER_RESET,
            bot_id,
            group_id,
            limit,
            (
                watermark.covered_until_msg_id
                if watermark is not None and watermark.uses_receipt_order
                else None
            ),
            watermark.covered_until_at if watermark is not None else None,
        )
        return _restored_messages(rows)

    async def save_audit_log(self, record: AuditRecord) -> int:
        row_id = await self._connected_pool().fetchval(
            _INSERT_AUDIT_LOG,
            record.bot_id,
            record.group_id,
            json.dumps(record.context_snapshot, ensure_ascii=False, allow_nan=False),
            json.dumps(record.gate_output, ensure_ascii=False, allow_nan=False),
            record.main_vetoed,
            record.final_reply,
            record.stale_action,
            record.latency_ms,
            record.human_label,
            record.created_at,
            record.action_type,
            record.target_msg_id,
            record.emoji_id,
        )
        return int(row_id)

    async def save_summary(self, summary: ContextSummary) -> None:
        await self._connected_pool().execute(
            _INSERT_SUMMARY if summary.summary_text else _INSERT_RESET_SUMMARY,
            summary.bot_id,
            summary.group_id,
            summary.summary_text,
            summary.covered_until_msg_id,
            summary.covered_until_at,
            summary.token_estimate,
            summary.created_at,
            summary.uses_receipt_order,
        )

    async def load_recent_summaries(
        self, bot_id: str, group_id: int, limit: int = 3
    ) -> list[ContextSummary]:
        if limit <= 0:
            return []
        rows = await self._connected_pool().fetch(_SELECT_RECENT_SUMMARIES, bot_id, group_id, limit)
        return [ContextSummary.model_validate(dict(row)) for row in reversed(rows)]

    async def upsert_user_impression(self, impression: UserImpression) -> None:
        await self._connected_pool().execute(
            _UPSERT_IMPRESSION,
            impression.bot_id,
            impression.group_id,
            impression.user_qq,
            impression.nickname,
            impression.impression_summary,
            impression.affinity_score,
            impression.updated_at,
        )

    async def load_user_impressions(
        self, bot_id: str, group_id: int, user_qqs: Sequence[int]
    ) -> list[UserImpression]:
        ids = list(dict.fromkeys(user_qqs))
        if not ids:
            return []
        rows = await self._connected_pool().fetch(
            _SELECT_IMPRESSIONS, bot_id, group_id, ids, len(ids)
        )
        return [UserImpression.model_validate(dict(row)) for row in rows]

    async def save_memory_note(self, note: MemoryNote) -> None:
        await self._connected_pool().execute(
            _INSERT_NOTE,
            note.bot_id,
            note.scope_group_id,
            note.entity_qqs,
            note.summary_text,
            note.keywords,
            note.importance,
            note.last_recalled_at,
            note.created_at,
        )

    async def recall_memory_notes(
        self,
        bot_id: str,
        group_id: int,
        keywords: Sequence[str],
        query_text: str = "",
        limit: int = 5,
    ) -> list[MemoryNote]:
        query_text = query_text.strip()
        if limit <= 0 or (not keywords and not query_text):
            return []
        rows = await self._connected_pool().fetch(
            _RECALL_NOTES, bot_id, group_id, list(keywords), query_text, limit
        )
        return [MemoryNote.model_validate(dict(row)) for row in rows]

    async def load_emoji_catalog(self, bot_id: str) -> list[EmojiCatalogEntry]:
        rows = await self._connected_pool().fetch(
            "SELECT * FROM reaction_emoji_catalog WHERE bot_id = $1 ORDER BY emoji_id, emoji_type",
            bot_id,
        )
        return [EmojiCatalogEntry.model_validate(dict(row)) for row in rows]

    async def load_group_emoji_stats(self, bot_id: str) -> list[GroupEmojiStats]:
        rows = await self._connected_pool().fetch(
            "SELECT * FROM group_emoji_stats WHERE bot_id = $1", bot_id
        )
        return [GroupEmojiStats.model_validate(dict(row)) for row in rows]

    async def increment_group_emoji_stats(self, bot_id: str, delta: GroupEmojiStats) -> None:
        await self._connected_pool().execute(
            """
            INSERT INTO group_emoji_stats (
                bot_id, group_id, emoji_id, emoji_type, human_use_count, bot_use_count,
                positive_feedback_count, negative_feedback_count, last_used_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (bot_id, group_id, emoji_id, emoji_type) DO UPDATE SET
                human_use_count = group_emoji_stats.human_use_count + EXCLUDED.human_use_count,
                bot_use_count = group_emoji_stats.bot_use_count + EXCLUDED.bot_use_count,
                positive_feedback_count = group_emoji_stats.positive_feedback_count + EXCLUDED.positive_feedback_count,
                negative_feedback_count = group_emoji_stats.negative_feedback_count + EXCLUDED.negative_feedback_count,
                last_used_at = GREATEST(group_emoji_stats.last_used_at, EXCLUDED.last_used_at)
            """,
            bot_id,
            delta.group_id,
            delta.emoji_id,
            delta.emoji_type,
            delta.human_use_count,
            delta.bot_use_count,
            delta.positive_feedback_count,
            delta.negative_feedback_count,
            delta.last_used_at,
        )

    async def save_emoji_catalog_entry(self, bot_id: str, entry: EmojiCatalogEntry) -> None:
        await self._connected_pool().execute(
            """
            INSERT INTO reaction_emoji_catalog (
                bot_id, emoji_id, emoji_type, name, mood, source, verified,
                consecutive_failures, cooldown_until, last_seen_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (bot_id, emoji_id, emoji_type) DO UPDATE
            SET name = EXCLUDED.name, mood = EXCLUDED.mood, source = EXCLUDED.source,
                verified = EXCLUDED.verified, consecutive_failures = EXCLUDED.consecutive_failures,
                cooldown_until = EXCLUDED.cooldown_until, last_seen_at = EXCLUDED.last_seen_at
            """,
            bot_id,
            entry.emoji_id,
            entry.emoji_type,
            entry.name,
            entry.mood,
            entry.source,
            entry.verified,
            entry.consecutive_failures,
            entry.cooldown_until,
            entry.last_seen_at,
        )

    async def record_user_alias(
        self, bot_id: str, group_id: int, user_qq: int, alias: str, seen_at: datetime
    ) -> UserGlobalProfile:
        alias = alias.strip()[:80]
        if not alias:
            raise ValueError("An observed display name is required")
        async with self._connected_pool().acquire() as conn, conn.transaction():
            await conn.execute(
                "INSERT INTO user_global_profiles (bot_id, user_qq) VALUES ($1, $2) "
                "ON CONFLICT (bot_id, user_qq) DO NOTHING",
                bot_id,
                user_qq,
            )
            row = await conn.fetchrow(
                "SELECT * FROM user_global_profiles WHERE bot_id = $1 AND user_qq = $2 FOR UPDATE",
                bot_id,
                user_qq,
            )
            profile = _profile_row(row)
            known = list(profile.known_aliases)
            for index, seen in enumerate(known):
                if seen.group_id == group_id and seen.alias == alias:
                    known[index] = seen.model_copy(
                        update={
                            "first_seen_at": min(seen.first_seen_at, seen_at),
                            "last_seen_at": max(seen.last_seen_at, seen_at),
                        }
                    )
                    break
            else:
                known.append(
                    UserAlias(
                        group_id=group_id, alias=alias, first_seen_at=seen_at, last_seen_at=seen_at
                    )
                )
            latest = max(known, key=lambda item: item.last_seen_at)
            primary = alias if seen_at >= latest.last_seen_at else latest.alias
            if known == profile.known_aliases and primary == profile.primary_alias:
                return profile
            row = await conn.fetchrow(
                """
                UPDATE user_global_profiles SET primary_alias = $3, known_aliases = $4::jsonb,
                       updated_at = GREATEST(updated_at, $5), version = version + 1
                WHERE bot_id = $1 AND user_qq = $2 RETURNING *
                """,
                bot_id,
                user_qq,
                primary,
                json.dumps([item.model_dump(mode="json") for item in known], ensure_ascii=False),
                seen_at,
            )
            return _profile_row(row)

    async def load_global_profiles(
        self, bot_id: str, user_qqs: Sequence[int]
    ) -> list[UserGlobalProfile]:
        if not user_qqs:
            return []
        rows = await self._connected_pool().fetch(
            "SELECT * FROM user_global_profiles WHERE bot_id = $1 AND user_qq = ANY($2::bigint[]) "
            "ORDER BY user_qq",
            bot_id,
            list(dict.fromkeys(user_qqs)),
        )
        return [_profile_row(row) for row in rows]

    async def load_group_impressions(
        self, bot_id: str, user_qq: int
    ) -> list[ConsolidatedUserImpression]:
        rows = await self._connected_pool().fetch(
            "SELECT * FROM user_impressions WHERE bot_id = $1 AND user_qq = $2 ORDER BY group_id",
            bot_id,
            user_qq,
        )
        return [ConsolidatedUserImpression.model_validate(dict(row)) for row in rows]

    async def load_scratchpad(
        self, bot_id: str, group_id: int, *, strict_group: bool = False
    ) -> list[MemoryScratchpadItem]:
        rows = await self._connected_pool().fetch(_SCRATCHPAD_READ, bot_id, group_id, strict_group)
        return [MemoryScratchpadItem.model_validate(dict(row)) for row in rows]

    async def append_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: Sequence[MemoryScratchpadItem],
        config: MemoryConfig,
        *,
        watermark: MemoryExtractionWatermark | None = None,
        strict_group: bool | None = None,
    ) -> list[MemoryScratchpadItem]:
        return await self._write_scratchpad(
            bot_id, group_id, items, config, watermark=watermark, strict_group=strict_group
        )

    async def replace_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: Sequence[MemoryScratchpadItem],
        config: MemoryConfig,
        *,
        watermark: MemoryExtractionWatermark | None = None,
        replace_ids: Sequence[int] | None = None,
    ) -> list[MemoryScratchpadItem]:
        return await self._write_scratchpad(
            bot_id,
            group_id,
            items,
            config,
            replacing=True,
            replace_ids=replace_ids,
            watermark=watermark,
        )

    async def _write_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: Sequence[MemoryScratchpadItem],
        config: MemoryConfig,
        *,
        replacing: bool = False,
        replace_ids: Sequence[int] | None = None,
        watermark: MemoryExtractionWatermark | None = None,
        strict_group: bool | None = None,
    ) -> list[MemoryScratchpadItem]:
        if strict_group is None:
            strict_group = config.isolation_mode == "strict_group"
        if any((item.bot_id, item.scope_group_id) != (bot_id, group_id) for item in items):
            raise ValueError("Scratchpad items must belong to the requested bot and group")
        if watermark is not None and (watermark.bot_id, watermark.group_id) != (bot_id, group_id):
            raise ValueError("Extraction watermark belongs to a different group")
        async with self._connected_pool().acquire() as conn, conn.transaction():
            await _lock_memory(conn, bot_id, "scratchpad", group_id)
            if watermark is not None:
                row = await conn.fetchrow(_LOAD_EXTRACTION_WATERMARK, bot_id, group_id)
                if row is not None and not _watermark_follows(watermark, dict(row)):
                    rows = await conn.fetch(_SCRATCHPAD_READ, bot_id, group_id, strict_group)
                    return [MemoryScratchpadItem.model_validate(dict(row)) for row in rows]
            now = datetime.now(UTC)
            await conn.execute(
                "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND scope_group_id = $2 "
                f"AND expires_at <= $3 AND (origin = 'l2_note' OR NOT ({_STAGED_FACT}))",
                bot_id,
                group_id,
                now,
            )
            if replacing:
                kept = [item.id for item in items if item.id is not None]
                await conn.execute(
                    "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND scope_group_id = $2 "
                    "AND NOT (id = ANY($3::bigint[])) "
                    "AND ($4::bigint[] IS NULL OR id = ANY($4::bigint[])) "
                    f"AND NOT ({_STAGED_FACT})",
                    bot_id,
                    group_id,
                    kept,
                    list(replace_ids) if replace_ids is not None else None,
                )
            for item in items:
                if not await _scratchpad_source_is_valid(conn, item, strict_group=strict_group):
                    raise ValueError("Scratchpad source is outside this group's memory scope")
                text = item.summary_text.strip()
                expiry = item.expires_at
                if is_staged_fact(item) and item.origin != "l2_note":
                    expiry = None
                else:
                    text = clip_to_tokens(text, config.memory_snapshot_max_tokens)
                if item.origin == "l2_note":
                    text = text[: config.note_max_chars]
                    maximum = item.created_at + timedelta(hours=config.m1_note_ttl_hours)
                    expiry = min(expiry, maximum) if expiry is not None else maximum
                elif item.origin == "l4c_assoc":
                    maximum = item.created_at + timedelta(minutes=15)
                    expiry = min(expiry, maximum) if expiry is not None else maximum
                if not text or (expiry is not None and expiry <= now):
                    continue
                if item.id is not None:
                    # Snapshot rows may have been evicted while L4-a was extracting.
                    await conn.execute(
                        "UPDATE memory_scratchpad SET summary_text = $4, expires_at = $5 "
                        "WHERE bot_id = $1 AND scope_group_id = $2 AND id = $3",
                        bot_id,
                        group_id,
                        item.id,
                        text,
                        expiry,
                    )
                    continue
                await conn.execute(
                    _SCRATCHPAD_INSERT,
                    bot_id,
                    group_id,
                    item.owner_user_qq,
                    item.origin,
                    item.source_node_id,
                    item.source_msg_ids,
                    item.entity_qqs,
                    text,
                    item.cue_terms,
                    item.corrected,
                    item.created_at,
                    item.last_accessed_at or now,
                    expiry,
                    item.consolidated_at,
                )
            rows = await conn.fetch(_SCRATCHPAD_READ, bot_id, group_id, strict_group)
            trimmed = bound_scratchpad(
                [MemoryScratchpadItem.model_validate(dict(row)) for row in rows], config
            )
            await conn.execute(
                "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND scope_group_id = $2 "
                "AND NOT (id = ANY($3::bigint[])) AND (NOT $4::boolean OR NOT EXISTS ("
                "SELECT 1 FROM memory_tree_nodes AS n WHERE n.id = memory_scratchpad.source_node_id "
                "AND n.bot_id = $1 AND n.scope_type = 'user'))",
                bot_id,
                group_id,
                [item.id for item in trimmed],
                strict_group,
            )
            if watermark is not None:
                await conn.execute(_EXTRACTION_WATERMARK_UPSERT, *watermark.model_dump().values())
            return trimmed

    async def prune_expired_scratchpad(self, bot_id: str) -> int:
        status = await self._connected_pool().execute(
            "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND expires_at <= statement_timestamp() "
            f"AND (origin = 'l2_note' OR NOT ({_STAGED_FACT}))",
            bot_id,
        )
        return int(status.split()[-1])

    async def load_extraction_watermark(
        self, bot_id: str, group_id: int
    ) -> MemoryExtractionWatermark | None:
        row = await self._connected_pool().fetchrow(_LOAD_EXTRACTION_WATERMARK, bot_id, group_id)
        return MemoryExtractionWatermark.model_validate(dict(row)) if row else None

    async def prepare_extraction(
        self,
        bot_id: str,
        group_id: int,
        messages: Sequence[NormalizedMessage],
    ) -> tuple[list[NormalizedMessage], MemoryExtractionWatermark | None]:
        scoped = [msg for msg in messages if msg.bot_id == bot_id and msg.group_id == group_id]
        if not scoped:
            return [], None
        async with (
            self._connected_pool().acquire() as conn,
            conn.transaction(readonly=True, isolation="repeatable_read"),
        ):
            through_id = await conn.fetchval(
                "SELECT max(id) FROM group_messages WHERE bot_id = $1 AND group_id = $2 "
                "AND msg_id = ANY($3::text[])",
                bot_id,
                group_id,
                [msg.last_msg_id for msg in scoped],
            )
            if through_id is not None:
                # Eviction batches can begin after a failed earlier extraction. Cover
                # the persisted prefix before advancing past any of those receipts.
                rows = await conn.fetch(
                    _PENDING_MESSAGES + "AND m.id <= $3 ORDER BY m.id ASC LIMIT 60",
                    bot_id,
                    group_id,
                    through_id,
                )
                if rows:
                    marker = rows[-1]
                    return [_normalized_message(row) for row in rows], MemoryExtractionWatermark(
                        bot_id=bot_id,
                        group_id=group_id,
                        covered_until_msg_id=marker["msg_id"],
                        covered_until_at=marker["created_at"],
                        receipt_id=marker["id"],
                    )
                return [], None
            previous = await conn.fetchrow(_LOAD_EXTRACTION_WATERMARK, bot_id, group_id)
        tail = []
        for message in scoped:
            next_marker = MemoryExtractionWatermark(
                bot_id=bot_id,
                group_id=group_id,
                covered_until_msg_id=message.last_msg_id,
                covered_until_at=message.latest_at,
            )
            if previous is None or _watermark_follows(next_marker, dict(previous)):
                tail.append((message, next_marker))
        if not tail:
            return [], None
        marker = max(tail, key=lambda pair: pair[1].covered_until_at)[1]
        return [msg for msg, _ in tail], marker

    async def load_unextracted_messages(
        self, bot_id: str, group_id: int, limit: int
    ) -> list[NormalizedMessage]:
        return await self.load_unextracted_messages_page(bot_id, group_id, limit)

    async def load_unextracted_messages_page(
        self, bot_id: str, group_id: int, limit: int
    ) -> list[NormalizedMessage]:
        rows = await self._connected_pool().fetch(
            _PENDING_MESSAGES + "ORDER BY m.id ASC LIMIT $3",
            bot_id,
            group_id,
            limit,
        )
        return [_normalized_message(row) for row in rows]

    async def list_live_memory_groups(
        self, bot_id: str, allowed_groups: Sequence[int]
    ) -> list[int]:
        rows = await self._connected_pool().fetch(
            """
            SELECT group_id FROM group_messages WHERE bot_id = $1 AND created_at >= now() - INTERVAL '2 days'
              AND (cardinality($2::bigint[]) = 0 OR group_id = ANY($2::bigint[]))
            UNION
            SELECT scope_group_id AS group_id FROM memory_scratchpad
            WHERE bot_id = $1 AND consolidated_at IS NULL
              AND (expires_at IS NULL OR expires_at > statement_timestamp())
              AND (cardinality($2::bigint[]) = 0 OR scope_group_id = ANY($2::bigint[]))
            UNION
            SELECT n.scope_group_id AS group_id
            FROM memory_tree_nodes AS n
            JOIN memory_tree_edges AS e ON e.bot_id = n.bot_id AND e.child_id = n.id
                AND e.edge_kind = 'hierarchy'
            JOIN memory_tree_nodes AS topic ON topic.id = e.parent_id
                AND topic.node_type = 'topic' AND topic.status = 'active'
            WHERE n.bot_id = $1 AND n.scope_type = 'group'
              AND n.node_type = 'leaf' AND n.status = 'active'
              AND (cardinality($2::bigint[]) = 0 OR n.scope_group_id = ANY($2::bigint[]))
            GROUP BY n.scope_group_id, e.parent_id HAVING count(*) > $3
            ORDER BY group_id
            """,
            bot_id,
            list(allowed_groups),
            MAX_ACTIVE_LEAVES_PER_TOPIC,
        )
        return [row["group_id"] for row in rows]

    async def save_memory_node(self, node: MemoryTreeNode) -> MemoryTreeNode:
        async with self._connected_pool().acquire() as conn, conn.transaction():
            await _lock_memory(conn, node.bot_id, node.scope_type, _node_scope_id(node))
            return await _save_memory_node(conn, node)

    async def save_memory_edge(self, edge: MemoryTreeEdge) -> None:
        await _save_memory_edge(self._connected_pool(), edge)

    async def load_memory_tree(
        self, bot_id: str, scope_type: MemoryScope, scope_id: int
    ) -> tuple[list[MemoryTreeNode], list[MemoryTreeEdge]]:
        async with (
            self._connected_pool().acquire() as conn,
            conn.transaction(readonly=True, isolation="repeatable_read"),
        ):
            rows = await conn.fetch(
                "SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = $2 AND "
                "(scope_group_id = $3 OR owner_user_qq = $3) ORDER BY id",
                bot_id,
                scope_type,
                scope_id,
            )
            ids = [row["id"] for row in rows]
            edges = (
                await conn.fetch(
                    "SELECT * FROM memory_tree_edges WHERE bot_id = $1 AND parent_id = ANY($2::bigint[]) "
                    "AND child_id = ANY($2::bigint[]) ORDER BY parent_id, child_id, edge_kind",
                    bot_id,
                    ids,
                )
                if ids
                else []
            )
        return (
            [_tree_row(row) for row in rows],
            [MemoryTreeEdge.model_validate(dict(row)) for row in edges],
        )

    async def load_user_memory_roots(
        self, bot_id: str, user_qqs: Sequence[int]
    ) -> list[MemoryTreeNode]:
        rows = await self._connected_pool().fetch(
            """
            SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = 'user'
              AND node_type = 'root' AND status = 'active' AND summary_text <> ''
              AND owner_user_qq = ANY($2::bigint[])
            """,
            bot_id,
            list(user_qqs),
        )
        return [_tree_row(row) for row in rows]

    async def load_memory_tree_vector_signature(
        self, bot_id: str, scope_type: MemoryScope, scope_id: int, *, deep_recall: bool = False
    ) -> tuple[int, datetime | None]:
        count, updated_at = await self._connected_pool().fetchrow(
            _MEMORY_VECTOR_SIGNATURE, bot_id, scope_type, scope_id, deep_recall
        )
        return count, updated_at

    async def load_memory_tree_vectors(
        self, bot_id: str, scope_type: MemoryScope, scope_id: int, *, deep_recall: bool = False
    ) -> tuple[tuple[int, datetime | None], list[tuple[int, list[float]]]]:
        async with (
            self._connected_pool().acquire() as conn,
            conn.transaction(readonly=True, isolation="repeatable_read"),
        ):
            args = (bot_id, scope_type, scope_id, deep_recall)
            count, updated_at = await conn.fetchrow(_MEMORY_VECTOR_SIGNATURE, *args)
            rows = await conn.fetch("SELECT id, embedding_json " + _MEMORY_VECTOR_NODES, *args)
        return (count, updated_at), [
            (row["id"], _json_row(row, "embedding_json")["embedding_json"]) for row in rows
        ]

    async def load_memory_tree_candidates(
        self,
        bot_id: str,
        scope_type: MemoryScope,
        scope_id: int,
        *,
        terms: Sequence[str] = (),
        entity_qqs: Sequence[int] = (),
        deep_recall: bool = False,
        has_embedding_query: bool = False,
        max_leaves: int = 128,
        vector_seed_ids: Sequence[int] = (),
    ) -> tuple[list[MemoryTreeNode], list[MemoryTreeEdge]]:
        """Load recall candidates and all traversable paths to those candidates."""
        terms = list(dict.fromkeys(term.strip() for term in terms if term.strip()))
        async with (
            self._connected_pool().acquire() as conn,
            conn.transaction(readonly=True, isolation="repeatable_read"),
        ):
            rows = await conn.fetch(
                _TREE_CANDIDATES,
                bot_id,
                scope_type,
                scope_id,
                terms,
                [_search_pattern(term) for term in terms],
                list(entity_qqs),
                deep_recall,
                has_embedding_query,
                max(0, max_leaves),
                list(vector_seed_ids),
            )
            ids = [row["id"] for row in rows]
            edges = (
                await conn.fetch(
                    "SELECT * FROM memory_tree_edges WHERE bot_id = $1 AND parent_id = ANY($2::bigint[]) "
                    "AND child_id = ANY($2::bigint[]) ORDER BY parent_id, child_id, edge_kind",
                    bot_id,
                    ids,
                )
                if ids
                else []
            )
        return (
            [_tree_row(row) for row in rows],
            [MemoryTreeEdge.model_validate(dict(row)) for row in edges],
        )

    async def search_global_profiles(
        self, bot_id: str, query: str, limit: int = 50
    ) -> list[UserGlobalProfile]:
        rows = await self._connected_pool().fetch(
            """
            SELECT * FROM user_global_profiles AS p WHERE p.bot_id = $1 AND (
                $2 = '' OR p.user_qq::text = $2 OR p.primary_alias ILIKE $3
                OR p.global_traits_summary ILIKE $3 OR EXISTS (
                    SELECT 1 FROM jsonb_array_elements(p.known_aliases) AS a WHERE a->>'alias' ILIKE $3
                )
            ) ORDER BY p.updated_at DESC, p.user_qq LIMIT $4
            """,
            bot_id,
            query.strip(),
            _search_pattern(query),
            _query_limit(limit),
        )
        return [_profile_row(row) for row in rows]

    async def search_memory(
        self,
        bot_id: str,
        query: str,
        *,
        group_id: int | None = None,
        user_qq: int | None = None,
        status: MemoryNodeStatus | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        limit = _query_limit(limit)
        profiles = await self.search_global_profiles(bot_id, query, limit)
        if user_qq is not None:
            profiles = [profile for profile in profiles if profile.user_qq == user_qq]
        aliases = [profile.user_qq for profile in profiles] if query.strip() else []
        pattern = _search_pattern(query)
        pool = self._connected_pool()
        scratchpad, nodes = await asyncio.gather(
            pool.fetch(
                """
                SELECT s.* FROM memory_scratchpad AS s
                LEFT JOIN memory_tree_nodes AS n ON n.bot_id = s.bot_id AND n.id = s.source_node_id
                WHERE s.bot_id = $1 AND ($2::bigint IS NULL OR s.scope_group_id = $2)
                  AND ($3::bigint IS NULL OR s.owner_user_qq = $3 OR $3 = ANY(s.entity_qqs))
                  AND ($4::text IS NULL OR n.status = $4)
                  AND (s.expires_at IS NULL OR s.expires_at > statement_timestamp())
                  AND (s.summary_text ILIKE $5 OR s.owner_user_qq = ANY($6::bigint[])
                       OR s.entity_qqs && $6::bigint[]
                       OR EXISTS (SELECT 1 FROM unnest(s.cue_terms) AS term WHERE term ILIKE $5))
                ORDER BY s.created_at DESC, s.id DESC LIMIT $7
                """,
                bot_id,
                group_id,
                user_qq,
                status,
                pattern,
                aliases,
                limit,
            ),
            pool.fetch(
                """
                SELECT n.* FROM memory_tree_nodes AS n WHERE n.bot_id = $1
                  AND ($2::bigint IS NULL OR (n.scope_type = 'group' AND n.scope_group_id = $2))
                  AND ($3::bigint IS NULL OR n.owner_user_qq = $3 OR $3 = ANY(n.entity_qqs))
                  AND ($4::text IS NULL OR n.status = $4)
                  AND (n.summary_text ILIKE $5 OR n.title ILIKE $5 OR n.owner_user_qq = ANY($6::bigint[])
                       OR n.entity_qqs && $6::bigint[]
                       OR EXISTS (SELECT 1 FROM unnest(n.cue_terms) AS term WHERE term ILIKE $5))
                ORDER BY n.updated_at DESC, n.id DESC LIMIT $7
                """,
                bot_id,
                group_id,
                user_qq,
                status,
                pattern,
                aliases,
                limit,
            ),
        )
        return {
            "scratchpad": [
                MemoryScratchpadItem.model_validate(dict(row)).model_dump(mode="json")
                for row in scratchpad
            ],
            "nodes": [_tree_row(row).model_dump(mode="json") for row in nodes],
            "users": [profile.model_dump(mode="json") for profile in profiles],
        }

    async def save_memory_attributions(
        self, records: Sequence[MemoryAttributionRecord], *, strict_group: bool = False
    ) -> None:
        if not records:
            return
        async with self._connected_pool().acquire() as conn, conn.transaction():
            for record in records:
                permitted = await conn.fetchrow(
                    _SOURCE_SCOPE,
                    record.bot_id,
                    record.group_id,
                    record.source_node_id,
                    strict_group,
                )
                if permitted is None:
                    raise ValueError("Attribution source is outside this group's memory scope")
                # Attribution can retire a leaf. Topic summaries share IDs with
                # the hierarchy nodes that keep those leaves reachable.
                if permitted["status"] == "superseded" or permitted["node_type"] != "leaf":
                    continue
                await conn.execute(
                    """
                    INSERT INTO memory_attribution_log (
                        bot_id, group_id, source_node_id, reply_msg_id, reply_text, created_at
                    ) VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (bot_id, group_id, reply_msg_id, source_node_id) DO NOTHING
                    """,
                    record.bot_id,
                    record.group_id,
                    record.source_node_id,
                    record.reply_msg_id,
                    record.reply_text,
                    record.created_at,
                )

    async def load_memory_attributions(
        self,
        bot_id: str,
        *,
        group_id: int | None = None,
        source_node_id: int | None = None,
        verdict: MemoryAttributionVerdict | None = None,
        limit: int = 50,
    ) -> list[MemoryAttributionRecord]:
        rows = await self._connected_pool().fetch(
            """
            SELECT * FROM memory_attribution_log WHERE bot_id = $1
              AND ($2::bigint IS NULL OR group_id = $2)
              AND ($3::bigint IS NULL OR source_node_id = $3)
              AND ($4::text IS NULL OR verdict = $4)
            ORDER BY created_at DESC, id DESC LIMIT $5
            """,
            bot_id,
            group_id,
            source_node_id,
            verdict,
            _query_limit(limit),
        )
        return [MemoryAttributionRecord.model_validate(dict(row)) for row in rows]

    async def load_ready_attributions(
        self,
        bot_id: str,
        at: datetime,
        allowed_groups: Sequence[int],
        *,
        limit: int = 30,
        strict_group: bool = False,
    ) -> list[MemoryAttributionRecord]:
        rows = await self._connected_pool().fetch(
            """
            SELECT a.* FROM memory_attribution_log AS a
            LEFT JOIN group_messages AS reply ON reply.bot_id = a.bot_id AND reply.group_id = a.group_id
                AND reply.msg_id = a.reply_msg_id
            WHERE a.bot_id = $1 AND a.verdict = 'pending'
              AND (cardinality($3::bigint[]) = 0 OR a.group_id = ANY($3::bigint[]))
              AND (NOT $5::boolean OR EXISTS (
                  SELECT 1 FROM memory_tree_nodes AS n WHERE n.id = a.source_node_id
                    AND n.bot_id = a.bot_id AND n.scope_type = 'group'
                    AND n.scope_group_id = a.group_id
              ))
              AND (a.created_at <= $2::timestamptz - INTERVAL '90 seconds' OR EXISTS (
                   SELECT 1 FROM group_messages AS later
                   WHERE later.bot_id = a.bot_id AND later.group_id = a.group_id AND NOT later.is_bot
                     AND COALESCE(later.id > reply.id, later.created_at > a.created_at)
              ))
            ORDER BY a.created_at, a.id LIMIT $4
            """,
            bot_id,
            at,
            list(allowed_groups),
            _query_limit(limit),
            strict_group,
        )
        return [MemoryAttributionRecord.model_validate(dict(row)) for row in rows]

    async def load_attribution_replies(
        self, record: MemoryAttributionRecord
    ) -> list[NormalizedMessage]:
        rows = await self._connected_pool().fetch(
            """
            SELECT * FROM group_messages
            WHERE bot_id = $1 AND group_id = $2 AND NOT is_bot AND COALESCE(id > (
                SELECT id FROM group_messages WHERE bot_id = $1 AND group_id = $2 AND msg_id = $3
            ), created_at > $4)
            ORDER BY id LIMIT 3
            """,
            record.bot_id,
            record.group_id,
            record.reply_msg_id,
            record.created_at,
        )
        return list(reversed(_restored_messages(rows)))

    async def load_attribution_source(self, record: MemoryAttributionRecord) -> str:
        value = await self._connected_pool().fetchval(
            f"""
            SELECT summary_text FROM memory_tree_nodes AS n WHERE bot_id = $1 AND id = $3 AND (
                (scope_type = 'group' AND scope_group_id = $2) OR
                (scope_type = 'user' AND ({_USER_PRESENT}))
            )
            """,
            record.bot_id,
            record.group_id,
            record.source_node_id,
        )
        return value or ""

    async def load_memory_evidence(
        self,
        bot_id: str,
        group_id: int,
        ids: Sequence[str],
    ) -> list[NormalizedMessage]:
        if not ids:
            return []
        rows = await self._connected_pool().fetch(
            "SELECT * FROM group_messages WHERE bot_id = $1 AND group_id = $2 AND msg_id = ANY($3::text[]) "
            "ORDER BY id DESC",
            bot_id,
            group_id,
            list(ids),
        )
        return _restored_messages(rows)

    async def decide_memory_attribution(
        self,
        bot_id: str,
        attribution_id: int,
        verdict: MemoryAttributionVerdict,
        reason: str,
    ) -> bool:
        if verdict == MemoryAttributionVerdict.PENDING:
            raise ValueError("The attribution verdict must be final")
        async with self._connected_pool().acquire() as conn, conn.transaction():
            await _lock_memory(conn, bot_id, "dreaming", 0)
            node_id = await conn.fetchval(
                """
                UPDATE memory_attribution_log SET verdict = $3, reason = $4, decided_at = now()
                WHERE bot_id = $1 AND id = $2 AND verdict = 'pending' RETURNING source_node_id
                """,
                bot_id,
                attribution_id,
                verdict,
                reason[:240],
            )
            if node_id is None:
                return False
            if verdict == MemoryAttributionVerdict.CONTRADICTED:
                await conn.execute(
                    "UPDATE memory_tree_nodes SET status = 'superseded', utility_score = 0, updated_at = now() "
                    "WHERE bot_id = $1 AND id = $2",
                    bot_id,
                    node_id,
                )
                await conn.execute(
                    "UPDATE memory_tree_edges SET edge_cost = 20, updated_at = now() "
                    "WHERE bot_id = $1 AND child_id = $2",
                    bot_id,
                    node_id,
                )
                await conn.execute(
                    "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND source_node_id = $2 AND NOT corrected",
                    bot_id,
                    node_id,
                )
            return True

    async def save_dreaming_log(self, record: DreamingAuditRecord) -> bool:
        return await _save_dreaming_log(self._connected_pool(), record) is not None

    async def load_dreaming_logs(
        self,
        bot_id: str,
        *,
        local_date: date | None = None,
        limit: int = 50,
    ) -> list[DreamingAuditRecord]:
        rows = await self._connected_pool().fetch(
            "SELECT * FROM memory_dreaming_logs WHERE bot_id = $1 AND ($2::date IS NULL OR local_date = $2) "
            "ORDER BY created_at DESC, id DESC LIMIT $3",
            bot_id,
            local_date,
            _query_limit(limit),
        )
        return [DreamingAuditRecord.model_validate(_json_row(row, "changes")) for row in rows]

    async def apply_dreaming(
        self,
        record: DreamingAuditRecord,
        promotions: Sequence[MemoryPromotion],
        *,
        dropped_scratchpad_ids: Sequence[tuple[int, int]] = (),
        topic_compactions: Sequence[TopicCompaction] = (),
        user_root_impressions: Mapping[int, str] | None = None,
    ) -> DreamingAuditRecord | None:
        """Commit a day's mutations and audit once, after the slow model call has completed."""
        async with self._connected_pool().acquire() as conn, conn.transaction():
            await _lock_memory(conn, record.bot_id, "dreaming", 0)
            log_id = await _save_dreaming_log(conn, record)
            if log_id is None:
                return None
            changes = list(record.changes)
            changes.extend(await _age_memory_tree(conn, record))
            skipped_users = set()
            for promotion in promotions:
                change = await _promote_memory(conn, record, promotion)
                if change is not None:
                    changes.append(change)
                elif promotion.node.scope_type == "user":
                    skipped_users.add(promotion.node.owner_user_qq)
            promoted_items = {
                (promotion.origin_group_id, promotion.item_id) for promotion in promotions
            }
            for group_id, item_id in dict.fromkeys(dropped_scratchpad_ids):
                if (group_id, item_id) in promoted_items:
                    continue
                if await _drop_low_salience(conn, record, group_id, item_id):
                    changes.append(
                        {
                            "action": "drop_low_salience",
                            "scratchpad_id": item_id,
                            "group_id": group_id,
                        }
                    )
            for compaction in topic_compactions:
                change = await _compact_topic(conn, record, compaction)
                if change is not None:
                    changes.append(change)
            for qq, text in (user_root_impressions or {}).items():
                text = text.strip()[:180]
                if qq not in skipped_users and text:
                    change = await _update_user_root_impression(conn, record, qq, text)
                    if change is not None:
                        changes.append(change)
            await conn.execute(
                "UPDATE memory_dreaming_logs SET changes = $2::jsonb WHERE id = $1",
                log_id,
                json.dumps(changes, ensure_ascii=False, allow_nan=False),
            )
            return record.model_copy(update={"id": log_id, "changes": changes})

    async def upsert_media_asset(self, asset: MediaAsset) -> MediaAsset:
        values = asset.model_dump(exclude={"id"})
        if asset.embedding_json is not None:
            values["embedding_json"] = json.dumps(asset.embedding_json, allow_nan=False)
        row = await self._connected_pool().fetchrow(
            _UPSERT_MEDIA, *(values[column] for column in _MEDIA_COLUMNS)
        )
        return _media_row(row)

    async def get_media_asset(
        self, bot_id: str, asset_id: int, *, group_id: int | None = None
    ) -> MediaAsset | None:
        return await self._get_media_asset(bot_id, "id", asset_id, group_id)

    async def get_media_asset_by_path(
        self, bot_id: str, rel_path: str, *, group_id: int | None = None
    ) -> MediaAsset | None:
        return await self._get_media_asset(bot_id, "rel_path", rel_path, group_id)

    async def _get_media_asset(
        self,
        bot_id: str,
        column: Literal["id", "rel_path"],
        value: int | str,
        group_id: int | None,
    ) -> MediaAsset | None:
        row = await self._connected_pool().fetchrow(
            f"""
            SELECT m.* FROM media_assets AS m WHERE m.bot_id = $1 AND m.{column} = $2
              AND ($3::bigint IS NULL OR ({_MEDIA_VISIBLE.format(group="$3")}))
            ORDER BY (m.origin_group_id = $3) DESC NULLS LAST, m.id DESC LIMIT 1
            """,
            bot_id,
            value,
            group_id,
        )
        return _media_row(row) if row is not None else None

    async def get_media_asset_by_sha(
        self,
        bot_id: str,
        sha256: str,
        *,
        origin_group_id: int | None = None,
        any_group: bool = False,
    ) -> MediaAsset | None:
        row = await self._connected_pool().fetchrow(
            """
            SELECT * FROM media_assets WHERE bot_id = $1 AND sha256 = $2
              AND ($4::boolean OR origin_group_id IS NOT DISTINCT FROM $3::bigint)
            ORDER BY id DESC LIMIT 1
            """,
            bot_id,
            sha256,
            origin_group_id,
            any_group,
        )
        return _media_row(row) if row is not None else None

    async def list_visible_media_assets(
        self,
        bot_id: str,
        group_id: int,
        *,
        asset_kinds: Sequence[str] | None = None,
        limit: int = 200,
    ) -> list[tuple[MediaAsset, int, datetime | None]]:
        rows = await self._connected_pool().fetch(
            f"""
            SELECT m.*, COALESCE(u.share_count, 0) AS share_count, u.last_shared_at
            FROM media_assets AS m LEFT JOIN media_group_usage AS u
              ON u.bot_id = m.bot_id AND u.group_id = $2 AND u.asset_id = m.id
            WHERE m.bot_id = $1 AND {_MEDIA_VISIBLE.format(group="$2")}
              AND ($3::text[] IS NULL OR m.asset_kind = ANY($3))
            ORDER BY m.created_at DESC, m.id DESC LIMIT $4
            """,
            bot_id,
            group_id,
            asset_kinds,
            _query_limit(limit),
        )
        return [(_media_row(row), row["share_count"], row["last_shared_at"]) for row in rows]

    async def record_media_group_usage(
        self, bot_id: str, group_id: int, asset_id: int, *, at: datetime | None = None
    ) -> None:
        await self._connected_pool().execute(
            f"""
            INSERT INTO media_group_usage (bot_id, group_id, asset_id, share_count, last_shared_at)
            SELECT m.bot_id, $2, m.id, 1, COALESCE($4, statement_timestamp()) FROM media_assets AS m
            WHERE m.bot_id = $1 AND m.id = $3 AND {_MEDIA_VISIBLE.format(group="$2")}
            ON CONFLICT (bot_id, group_id, asset_id) DO UPDATE
            SET share_count = media_group_usage.share_count + 1,
                last_shared_at = GREATEST(media_group_usage.last_shared_at, EXCLUDED.last_shared_at)
            """,
            bot_id,
            group_id,
            asset_id,
            at,
        )

    async def prune_expired_media_assets(self, bot_id: str) -> list[str]:
        # Keep rows as provenance for legacy paths and inspirations that reference expired media.
        rows = await self._connected_pool().fetch(
            """
            WITH expired AS (
                UPDATE media_assets SET visibility = 'quarantined'
                WHERE bot_id = $1 AND visibility <> 'quarantined'
                    AND expires_at <= statement_timestamp()
                RETURNING id
            ), cleared_usage AS (
                DELETE FROM media_group_usage AS u USING expired AS e
                WHERE u.bot_id = $1 AND u.asset_id = e.id
            )
            SELECT DISTINCT candidate.rel_path FROM media_assets AS candidate
            WHERE candidate.bot_id = $1 AND candidate.rel_path LIKE 'media/%'
              AND candidate.expires_at <= statement_timestamp()
              AND NOT EXISTS (
                  SELECT 1 FROM media_assets AS live
                  WHERE live.bot_id = $1 AND live.rel_path = candidate.rel_path
                      AND (live.expires_at IS NULL OR live.expires_at > statement_timestamp())
              )
            """,
            bot_id,
        )
        return [row["rel_path"] for row in rows]

    async def save_inspirations(self, items: Sequence[InspirationItem]) -> None:
        if not items:
            return
        await self._connected_pool().executemany(
            _INSERT_INSPIRATION,
            [
                (
                    item.bot_id,
                    item.source,
                    item.external_id,
                    item.summary,
                    item.inner_thought,
                    item.url,
                    item.media_relpath,
                    item.score,
                    list(
                        dict.fromkeys(
                            topic.strip().casefold() for topic in item.topics if topic.strip()
                        )
                    ),
                    item.status.value,
                    item.created_at,
                    item.expires_at,
                    item.media_asset_id,
                )
                for item in items
            ],
        )

    async def recall_latent_inspirations(
        self, bot_id: str, topics: Sequence[str], limit: int = 5, *, group_id: int | None = None
    ) -> list[InspirationItem]:
        normalized = list(
            dict.fromkeys(topic.strip().casefold() for topic in topics if topic.strip())
        )
        if limit <= 0 or not normalized:
            return []
        rows = await self._connected_pool().fetch(
            _RECALL_INSPIRATIONS, bot_id, normalized, limit, group_id
        )
        return [InspirationItem.model_validate(dict(row)) for row in rows]

    async def pick_shareable_inspiration(
        self, bot_id: str, min_score: float = 8.5, *, group_id: int | None = None
    ) -> InspirationItem | None:
        row = await self._connected_pool().fetchrow(_PICK_INSPIRATION, bot_id, min_score, group_id)
        return InspirationItem.model_validate(dict(row)) if row is not None else None

    async def mark_inspiration_status(
        self,
        bot_id: str,
        inspiration_id: int,
        status: InspirationStatus,
        *,
        group_id: int | None = None,
    ) -> bool:
        if group_id is None:
            updated = await self._connected_pool().fetchval(
                _MARK_INSPIRATION, bot_id, inspiration_id, status.value
            )
        elif status in {InspirationStatus.SHARED, InspirationStatus.MENTIONED}:
            updated = await self._connected_pool().fetchval(
                _MARK_GROUP_INSPIRATION, bot_id, inspiration_id, status.value, group_id
            )
        else:
            return False
        return updated is not None

    async def expire_inspirations(self, bot_id: str) -> int:
        return int(await self._connected_pool().fetchval(_EXPIRE_INSPIRATIONS, bot_id))

    async def reserve_proactive_share(
        self,
        bot_id: str,
        group_id: int,
        *,
        day_start: datetime,
        at: datetime,
        daily_limit: int,
        min_gap: timedelta,
    ) -> bool:
        if daily_limit <= 0:
            return False
        gap_start = at - min_gap
        async with self._connected_pool().acquire() as connection, connection.transaction():
            await connection.execute(_LOCK_PROACTIVE_SHARE, bot_id, group_id)
            counts = await connection.fetchrow(
                _COUNT_PROACTIVE_SHARES, bot_id, group_id, min(day_start, gap_start), day_start
            )
            latest = counts["latest"]
            if counts["daily_count"] >= daily_limit or (latest is not None and latest >= gap_start):
                return False
            await connection.execute(
                _INSERT_AUDIT_LOG,
                bot_id,
                group_id,
                "[]",
                "{}",
                False,
                None,
                "PROACTIVE_SHARE_RESERVATION",
                0,
                None,
                at,
                None,
                None,
                None,
            )
            return True

    async def health_check(self) -> bool:
        pool = self._pool
        if pool is None:
            return False
        try:
            result: object = await pool.fetchval("SELECT 1")
            return result == 1
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            return False


def _restored_messages(rows: Sequence[asyncpg.Record]) -> list[NormalizedMessage]:
    return [_normalized_message(row) for row in reversed(rows)]


def _normalized_message(row: asyncpg.Record) -> NormalizedMessage:
    return NormalizedMessage(
        bot_id=row["bot_id"],
        group_id=row["group_id"],
        msg_id=row["msg_id"],
        last_msg_id=row["msg_id"],
        sender_qq=row["sender_qq"],
        sender_alias=row["sender_alias"],
        content=row["content"],
        reply_to_msg_id=row["reply_to_msg_id"],
        is_bot=row["is_bot"],
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=row["created_at"],
        latest_at=row["created_at"],
        event_kind=row["event_kind"],
    )


def _json_row(row: asyncpg.Record, field: str) -> dict[str, Any]:
    data = dict(row)
    if isinstance(data[field], str):
        data[field] = json.loads(data[field])
    return data


def _media_row(row: asyncpg.Record) -> MediaAsset:
    return MediaAsset.model_validate(_json_row(row, "embedding_json"))


def _profile_row(row: asyncpg.Record) -> UserGlobalProfile:
    return UserGlobalProfile.model_validate(_json_row(row, "known_aliases"))


def _tree_row(row: asyncpg.Record) -> MemoryTreeNode:
    return MemoryTreeNode.model_validate(_json_row(row, "embedding_json"))


def _query_limit(limit: int) -> int:
    return max(0, min(limit, 250))


def _search_pattern(query: str) -> str:
    escaped = query.strip().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


async def _lock_memory(conn: asyncpg.Connection, bot_id: str, scope: str, scope_id: int) -> None:
    await conn.execute(_LOCK_PROACTIVE_SHARE, f"memory/{scope}/{bot_id}", scope_id)


def _watermark_follows(candidate: MemoryExtractionWatermark, previous: dict[str, Any]) -> bool:
    if previous["receipt_id"] is not None:
        return candidate.receipt_id is not None and candidate.receipt_id > previous["receipt_id"]
    return (
        candidate.covered_until_msg_id != previous["covered_until_msg_id"]
        and candidate.covered_until_at >= previous["covered_until_at"]
    )


async def _scratchpad_source_is_valid(
    conn: asyncpg.Connection, item: MemoryScratchpadItem, *, strict_group: bool
) -> bool:
    if item.source_node_id is None:
        return item.origin not in {"m2_recalled", "l4c_assoc"}
    source = await conn.fetchrow(
        _SOURCE_SCOPE, item.bot_id, item.scope_group_id, item.source_node_id, strict_group
    )
    return (
        source is not None
        and (source["status"] != "superseded" or item.corrected)
        and (source["scope_type"] == "group" or source["owner_user_qq"] == item.owner_user_qq)
    )


def _node_scope_id(node: MemoryTreeNode) -> int:
    scope_id = node.scope_group_id if node.scope_type == "group" else node.owner_user_qq
    if scope_id is None:
        raise ValueError("Memory tree node has no scope identity")
    return scope_id


async def _save_memory_node(conn: asyncpg.Connection, node: MemoryTreeNode) -> MemoryTreeNode:
    if node.scope_type == "user" and (
        node.source_msg_ids or any(qq != node.owner_user_qq for qq in node.entity_qqs)
    ):
        raise ValueError("A personal memory cannot carry group message or other user identities")
    if node.superseded_by is not None:
        superseder = await conn.fetchval(
            "SELECT id FROM memory_tree_nodes WHERE bot_id = $1 AND id = $2 AND scope_type = $3 "
            "AND (scope_group_id = $4 OR owner_user_qq = $4)",
            node.bot_id,
            node.superseded_by,
            node.scope_type,
            _node_scope_id(node),
        )
        if superseder is None or superseder == node.id:
            raise ValueError("Replacement node must belong to the same memory tree")
    if node.id is None and node.node_type == "root":
        root = await conn.fetchrow(
            "SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = $2 "
            "AND node_type = 'root' AND (scope_group_id = $3 OR owner_user_qq = $3)",
            node.bot_id,
            node.scope_type,
            _node_scope_id(node),
        )
        if root is not None:
            return _tree_row(root)
    fields = (
        node.bot_id,
        node.scope_type,
        node.scope_group_id,
        node.owner_user_qq,
        node.node_type,
        node.status,
        node.title,
        node.summary_text,
        node.cue_terms,
        node.entity_qqs,
        node.source_msg_ids,
        node.utility_score,
        json.dumps(node.embedding_json, allow_nan=False)
        if node.embedding_json is not None
        else None,
        node.superseded_by,
        node.last_used_at,
        node.created_at,
        node.updated_at,
    )
    if node.id is None:
        row = await conn.fetchrow(_TREE_INSERT, *fields)
    else:
        row = await conn.fetchrow(_TREE_UPDATE, *fields, node.id)
    if row is None:
        raise ValueError("Memory tree node is outside the requested scope")
    return _tree_row(row)


async def _save_memory_edge(conn: asyncpg.Pool | asyncpg.Connection, edge: MemoryTreeEdge) -> None:
    child_id = await conn.fetchval(
        _TREE_EDGE_UPSERT,
        edge.bot_id,
        edge.parent_id,
        edge.child_id,
        edge.edge_cost,
        edge.edge_kind,
        edge.updated_at,
    )
    if child_id is None:
        raise ValueError("Memory tree edges must connect nodes in the same scope")


async def _save_dreaming_log(
    conn: asyncpg.Pool | asyncpg.Connection, record: DreamingAuditRecord
) -> int | None:
    return await conn.fetchval(
        """
        INSERT INTO memory_dreaming_logs (bot_id, local_date, mode, changes, created_at)
        VALUES ($1, $2, $3, $4::jsonb, $5)
        ON CONFLICT (bot_id, local_date, mode) DO NOTHING RETURNING id
        """,
        record.bot_id,
        record.local_date,
        record.mode,
        json.dumps(record.changes, ensure_ascii=False, allow_nan=False),
        record.created_at,
    )


async def _age_memory_tree(
    conn: asyncpg.Connection, record: DreamingAuditRecord
) -> list[dict[str, Any]]:
    bot_id, now = record.bot_id, record.created_at
    rows = await conn.fetch(
        """
        SELECT e.parent_id, e.child_id, e.edge_cost, n.status, n.created_at, n.last_used_at,
               n.utility_score, root.id AS root_id,
               EXISTS (SELECT 1 FROM memory_tree_edges AS shortcut
                       WHERE shortcut.bot_id = e.bot_id AND shortcut.child_id = e.child_id
                         AND shortcut.edge_kind = 'shortcut') AS has_shortcut
        FROM memory_tree_edges AS e
        JOIN memory_tree_nodes AS n ON n.bot_id = e.bot_id AND n.id = e.child_id
        JOIN memory_tree_nodes AS root ON root.bot_id = n.bot_id AND root.node_type = 'root'
          AND root.scope_type = n.scope_type AND root.scope_group_id IS NOT DISTINCT FROM n.scope_group_id
          AND root.owner_user_qq IS NOT DISTINCT FROM n.owner_user_qq
        WHERE e.bot_id = $1 AND e.edge_kind = 'hierarchy' AND n.node_type = 'leaf' AND n.status <> 'superseded'
        """,
        bot_id,
    )
    cutoff = now - timedelta(days=30)
    ledger = await conn.fetch(
        """
        SELECT id, source_node_id, verdict, decided_at, applied_at FROM memory_attribution_log
        WHERE bot_id = $1 AND verdict <> 'pending' AND decided_at <= $2
          AND (decided_at >= $3 OR applied_at IS NULL) ORDER BY decided_at, id
        """,
        bot_id,
        now,
        cutoff,
    )
    events: dict[int, list[asyncpg.Record]] = {}
    for event in ledger:
        events.setdefault(event["source_node_id"], []).append(event)
    changes = []
    for row in rows:
        use_events = events.get(row["child_id"], [])
        cost = float(row["edge_cost"])
        utility = float(row["utility_score"])
        last_used = row["last_used_at"]
        previous = None
        for event in use_events:
            verdict = event["verdict"]
            if event["applied_at"] is None:
                if verdict == MemoryAttributionVerdict.USED_POSITIVE:
                    cost = max(0.4, cost * 0.78)
                    utility = min(10.0, utility + 1.0)
                    last_used = max(last_used or event["decided_at"], event["decided_at"])
                elif verdict == MemoryAttributionVerdict.IGNORED and previous == verdict:
                    cost = min(18.0, cost + 0.6)
                    utility = max(0.0, utility - 0.2)
            previous = verdict
        idle_days = (now - (last_used or row["created_at"])).days
        if idle_days >= 14:
            cost = min(18.0, cost + 0.2)
        recent = [event["verdict"] for event in use_events if event["decided_at"] >= cutoff]
        hot = (
            recent.count(MemoryAttributionVerdict.USED_POSITIVE) >= 3
            and MemoryAttributionVerdict.CONTRADICTED not in recent
        )
        status = (
            "hot_shortcut"
            if hot
            else "folded_archive"
            if cost >= 9.5 and (idle_days >= 30 or row["status"] == "folded_archive")
            else "active"
        )
        if (
            round(float(row["edge_cost"]), 5),
            row["status"],
            row["last_used_at"],
            row["has_shortcut"],
            float(row["utility_score"]),
        ) == (round(cost, 5), status, last_used, hot, utility):
            continue
        changes.append(
            {
                "action": "adjust_edge",
                "node_id": row["child_id"],
                "from_cost": row["edge_cost"],
                "edge_cost": round(cost, 5),
                "status": status,
                "hot_shortcut": hot,
                "utility_score": utility,
            }
        )
        if record.mode == "dry_run":
            continue
        await conn.execute(
            "UPDATE memory_tree_edges SET edge_cost = $4, updated_at = $5 "
            "WHERE bot_id = $1 AND parent_id = $2 AND child_id = $3 AND edge_kind = 'hierarchy'",
            bot_id,
            row["parent_id"],
            row["child_id"],
            cost,
            now,
        )
        await conn.execute(
            "UPDATE memory_tree_nodes SET status = $3, last_used_at = $4, updated_at = $5, "
            "utility_score = $6 "
            "WHERE bot_id = $1 AND id = $2",
            bot_id,
            row["child_id"],
            status,
            last_used,
            now,
            utility,
        )
        if hot:
            await _save_memory_edge(
                conn,
                MemoryTreeEdge(
                    bot_id=bot_id,
                    parent_id=row["root_id"],
                    child_id=row["child_id"],
                    edge_cost=0.8,
                    edge_kind="shortcut",
                    updated_at=now,
                ),
            )
        elif row["has_shortcut"]:
            await conn.execute(
                "DELETE FROM memory_tree_edges WHERE bot_id = $1 AND child_id = $2 AND edge_kind = 'shortcut'",
                bot_id,
                row["child_id"],
            )
    if record.mode == "active":
        await conn.execute(
            "UPDATE memory_attribution_log SET applied_at = $2 WHERE bot_id = $1 "
            "AND decided_at <= $2 AND verdict <> 'pending' AND applied_at IS NULL",
            bot_id,
            now,
        )
    return changes


async def _promote_memory(
    conn: asyncpg.Connection,
    record: DreamingAuditRecord,
    promotion: MemoryPromotion,
) -> dict[str, Any] | None:
    node = promotion.node
    bot_id, now = record.bot_id, record.created_at
    if node.bot_id != bot_id or (
        node.scope_type == "group" and node.scope_group_id != promotion.origin_group_id
    ):
        raise ValueError("Dreaming attempted to move group memory outside its original scope")
    await _lock_memory(conn, bot_id, "scratchpad", promotion.origin_group_id)
    source = await conn.fetchrow(
        "SELECT * FROM memory_scratchpad WHERE bot_id = $1 AND scope_group_id = $2 AND id = $3 "
        "AND consolidated_at IS NULL AND (expires_at IS NULL OR expires_at > $4) FOR UPDATE",
        bot_id,
        promotion.origin_group_id,
        promotion.item_id,
        now,
    )
    if source is None or (
        not source["corrected"] and source["origin"] not in {"l4a_fact", "l2_note"}
    ):
        return None
    if node.scope_type == "user" and (
        node.owner_user_qq not in source["entity_qqs"] or source["origin"] == "l2_note"
    ):
        raise ValueError("Personal memory requires evidence of its owner")
    change = {
        "action": "promote",
        "scratchpad_id": promotion.item_id,
        "scope_type": node.scope_type,
        "scope_id": _node_scope_id(node),
        "title": node.title,
    }
    if record.mode == "dry_run":
        return change
    await _lock_memory(conn, bot_id, node.scope_type, _node_scope_id(node))
    root = await _save_memory_node(
        conn,
        node.model_copy(
            update={
                "id": None,
                "node_type": "root",
                "title": "群记忆" if node.scope_type == "group" else "个人记忆",
                "summary_text": "",
                "cue_terms": [],
                "source_msg_ids": [],
                "entity_qqs": [],
                "embedding_json": None,
            }
        ),
    )
    branch = await conn.fetchrow(
        "SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = $2 "
        "AND (scope_group_id = $3 OR owner_user_qq = $3) AND node_type = 'topic' AND title = $4 "
        "AND status <> 'superseded' ORDER BY id LIMIT 1",
        bot_id,
        node.scope_type,
        _node_scope_id(node),
        promotion.topic,
    )
    topic = (
        _tree_row(branch)
        if branch is not None
        else await _save_memory_node(
            conn,
            node.model_copy(
                update={
                    "id": None,
                    "node_type": "topic",
                    "title": promotion.topic,
                    "summary_text": "",
                    "cue_terms": list(dict.fromkeys(node.cue_terms))[:32],
                    "source_msg_ids": [],
                    "entity_qqs": [],
                    "embedding_json": None,
                }
            ),
        )
    )
    correction_id = source["source_node_id"] if source["corrected"] else None
    supersedes_id = correction_id or promotion.supersedes_node_id
    related_id = supersedes_id or promotion.related_node_id
    related = await conn.fetchrow(
        """
        SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = $2
          AND (scope_group_id = $3 OR owner_user_qq = $3) AND node_type = 'leaf'
          AND ((status <> 'superseded' AND (id = $4 OR summary_text = $5))
               OR (id = $6 AND superseded_by IS NULL))
        ORDER BY (id = $4) DESC NULLS LAST, id LIMIT 1
        """,
        bot_id,
        node.scope_type,
        _node_scope_id(node),
        related_id,
        node.summary_text,
        correction_id,
    )
    replaced_id = supersedes_id if related is not None and related["id"] == supersedes_id else None
    if replaced_id is not None:
        leaf = await _save_memory_node(conn, node.model_copy(update={"id": None}))
    elif related is None:
        leaf = await _save_memory_node(conn, node)
    else:
        previous = _tree_row(related)
        leaf = await _save_memory_node(
            conn,
            previous.model_copy(
                update={
                    "summary_text": node.summary_text,
                    "cue_terms": list(dict.fromkeys([*node.cue_terms, *previous.cue_terms]))[:24],
                    "embedding_json": (
                        previous.embedding_json
                        if node.embedding_json is None
                        and node.summary_text == previous.summary_text
                        else node.embedding_json
                    ),
                    "source_msg_ids": list(
                        dict.fromkeys([*related["source_msg_ids"], *node.source_msg_ids])
                    )[-40:],
                    "updated_at": now,
                }
            ),
        )
    assert root.id is not None and topic.id is not None and leaf.id is not None
    await _update_topic(conn, topic, leaf, promotion.topic_summary, promotion.topic_embedding, now)
    for parent_id, child_id in [(root.id, topic.id), (topic.id, leaf.id)]:
        await conn.execute(
            "INSERT INTO memory_tree_edges (bot_id,parent_id,child_id) VALUES ($1,$2,$3) "
            "ON CONFLICT DO NOTHING",
            bot_id,
            parent_id,
            child_id,
        )
    if replaced_id is not None:
        await conn.execute(
            "UPDATE memory_tree_nodes SET status = 'superseded', superseded_by = $3, updated_at = $4 "
            "WHERE bot_id = $1 AND id = $2",
            bot_id,
            replaced_id,
            leaf.id,
            now,
        )
        await conn.execute(
            "UPDATE memory_tree_edges SET edge_cost = 20, updated_at = $3 WHERE bot_id = $1 AND child_id = $2",
            bot_id,
            replaced_id,
            now,
        )
    await conn.execute(
        "UPDATE memory_scratchpad SET consolidated_at = $2 WHERE id = $1",
        promotion.item_id,
        now,
    )
    await _fuse_impressions(conn, node, promotion.origin_group_id, now)
    return {
        **change,
        "node_id": leaf.id,
        "superseded_node_id": replaced_id,
    }


async def _drop_low_salience(
    conn: asyncpg.Connection, record: DreamingAuditRecord, group_id: int, item_id: int
) -> bool:
    await _lock_memory(conn, record.bot_id, "scratchpad", group_id)
    where = """
        WHERE bot_id = $1 AND scope_group_id = $2 AND id = $3 AND consolidated_at IS NULL
          AND (expires_at IS NULL OR expires_at > $4)
          AND NOT corrected AND origin IN ('l4a_fact', 'l2_note')
    """
    statement = (
        "UPDATE memory_scratchpad SET consolidated_at = $4 " + where + " RETURNING id"
        if record.mode == "active"
        else "SELECT id FROM memory_scratchpad " + where
    )
    return (
        await conn.fetchval(statement, record.bot_id, group_id, item_id, record.created_at)
        is not None
    )


async def _update_topic(
    conn: asyncpg.Connection,
    topic: MemoryTreeNode,
    leaf: MemoryTreeNode,
    summary: str,
    embedding: list[float] | None,
    now: datetime,
) -> None:
    cues = list(dict.fromkeys([*leaf.cue_terms, *topic.cue_terms]))[:32]
    updates: dict[str, Any] = {}
    if cues != topic.cue_terms:
        updates["cue_terms"] = cues
    if summary.strip():
        updates["summary_text"] = summary.strip()
        if embedding is not None:
            updates["embedding_json"] = embedding
        elif summary.strip() != topic.summary_text:
            updates["embedding_json"] = None
    if updates:
        await _save_memory_node(conn, topic.model_copy(update={**updates, "updated_at": now}))
    if "summary_text" in updates and updates["summary_text"] != topic.summary_text:
        await conn.execute(
            "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND source_node_id = $2 AND NOT corrected",
            topic.bot_id,
            topic.id,
        )


async def _compact_topic(
    conn: asyncpg.Connection, record: DreamingAuditRecord, plan: TopicCompaction
) -> dict[str, Any] | None:
    bot_id, now = record.bot_id, record.created_at
    snapshots = {leaf.id: leaf.summary_text for leaf in plan.leaves if leaf.id is not None}
    if len(snapshots) < COMPACT_BATCH_MIN or not plan.summary_text.strip():
        return None
    await _lock_memory(conn, bot_id, "scratchpad", plan.group_id)
    await _lock_memory(conn, bot_id, "group", plan.group_id)
    topic = await conn.fetchrow(
        """
        SELECT * FROM memory_tree_nodes WHERE bot_id = $1 AND scope_type = 'group'
          AND scope_group_id = $2 AND id = $3 AND node_type = 'topic' AND status = 'active'
        """,
        bot_id,
        plan.group_id,
        plan.topic_id,
    )
    if topic is None:
        return None
    rows = await conn.fetch(
        """
        SELECT leaf.*, EXISTS (
            SELECT 1 FROM memory_tree_edges AS other
            WHERE other.bot_id = leaf.bot_id AND other.child_id = leaf.id AND other.parent_id <> $3
        ) AS has_other_parent
        FROM memory_tree_nodes AS leaf
        JOIN memory_tree_edges AS edge ON edge.bot_id = leaf.bot_id AND edge.child_id = leaf.id
            AND edge.parent_id = $3 AND edge.edge_kind = 'hierarchy'
        WHERE leaf.bot_id = $1 AND leaf.scope_type = 'group' AND leaf.scope_group_id = $2
          AND leaf.node_type = 'leaf' AND leaf.status = 'active'
          AND NOT EXISTS (
              SELECT 1 FROM memory_tree_edges AS shortcut
              WHERE shortcut.bot_id = leaf.bot_id AND shortcut.child_id = leaf.id
                AND shortcut.edge_kind = 'shortcut'
          )
        ORDER BY leaf.created_at, leaf.id FOR NO KEY UPDATE OF leaf
        """,
        bot_id,
        plan.group_id,
        plan.topic_id,
    )
    leaves = [row for row in rows if row["id"] in snapshots]
    if (
        len(rows) <= MAX_ACTIVE_LEAVES_PER_TOPIC
        or len(rows) - len(snapshots) < MIN_RETAINED_LEAVES_PER_TOPIC
        or len(leaves) != len(snapshots)
        or any(
            row["has_other_parent"] or row["summary_text"] != snapshots[row["id"]] for row in leaves
        )
    ):
        return None
    leaf_ids = [row["id"] for row in leaves]
    change = {
        "action": "compact_topic",
        "group_id": plan.group_id,
        "topic_id": plan.topic_id,
        "compacted_leaf_ids": leaf_ids,
        "new_leaf_id": None,
    }
    if record.mode == "dry_run":
        return change

    source_ids = list(dict.fromkeys(msg_id for row in leaves for msg_id in row["source_msg_ids"]))
    newest = await conn.fetch(
        """
        SELECT msg_id FROM group_messages
        WHERE bot_id = $1 AND group_id = $2 AND msg_id = ANY($3::text[])
        ORDER BY id DESC LIMIT 40
        """,
        bot_id,
        plan.group_id,
        source_ids,
    )
    recent_ids = [row["msg_id"] for row in reversed(newest)]
    recent = set(recent_ids)
    provenance = [msg_id for msg_id in source_ids if msg_id not in recent] + recent_ids
    leaf = await _save_memory_node(
        conn,
        MemoryTreeNode(
            bot_id=bot_id,
            scope_type="group",
            scope_group_id=plan.group_id,
            node_type="leaf",
            title=f"{topic['title']}历史概要"[:48],
            summary_text=plan.summary_text.strip(),
            cue_terms=list(
                dict.fromkeys(
                    [*plan.cue_terms, *(cue for row in leaves for cue in row["cue_terms"])]
                )
            ),
            entity_qqs=list(dict.fromkeys(qq for row in leaves for qq in row["entity_qqs"])),
            source_msg_ids=provenance[-40:],
            embedding_json=plan.embedding,
            created_at=now,
            updated_at=now,
        ),
    )
    assert leaf.id is not None
    await _save_memory_edge(
        conn,
        MemoryTreeEdge(bot_id=bot_id, parent_id=plan.topic_id, child_id=leaf.id, updated_at=now),
    )
    await conn.execute(
        "UPDATE memory_tree_nodes SET status = 'folded_archive', superseded_by = NULL, updated_at = $3 "
        "WHERE bot_id = $1 AND id = ANY($2::bigint[])",
        bot_id,
        leaf_ids,
        now,
    )
    await conn.execute(
        "UPDATE memory_tree_edges SET edge_cost = 12, updated_at = $3 "
        "WHERE bot_id = $1 AND child_id = ANY($2::bigint[])",
        bot_id,
        leaf_ids,
        now,
    )
    await conn.execute(
        "DELETE FROM memory_scratchpad WHERE bot_id = $1 AND source_node_id = ANY($2::bigint[]) "
        "AND NOT corrected AND origin IN ('m2_recalled', 'l4c_assoc')",
        bot_id,
        leaf_ids,
    )
    await _update_topic(conn, _tree_row(topic), leaf, plan.topic_summary, plan.topic_embedding, now)
    return {**change, "new_leaf_id": leaf.id}


async def _update_user_root_impression(
    conn: asyncpg.Connection, record: DreamingAuditRecord, qq: int, text: str
) -> dict[str, Any] | None:
    change = {"action": "update_user_root_impression", "owner_user_qq": qq, "summary_text": text}
    if record.mode == "dry_run":
        return change
    bot_id, now = record.bot_id, record.created_at
    await _lock_memory(conn, bot_id, "user", qq)
    root_id = await conn.fetchval(
        """
        UPDATE memory_tree_nodes SET summary_text = $3, updated_at = $4
        WHERE bot_id = $1 AND scope_type = 'user' AND owner_user_qq = $2
          AND node_type = 'root' AND status = 'active'
        RETURNING id
        """,
        bot_id,
        qq,
        text,
        now,
    )
    if root_id is None:
        return None
    await conn.execute(
        """
        INSERT INTO user_global_profiles (bot_id, user_qq, global_traits_summary, updated_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (bot_id, user_qq) DO UPDATE SET
            global_traits_summary = EXCLUDED.global_traits_summary,
            updated_at = GREATEST(user_global_profiles.updated_at, EXCLUDED.updated_at)
        """,
        bot_id,
        qq,
        text,
        now,
    )
    return {**change, "node_id": root_id}


async def _fuse_impressions(
    conn: asyncpg.Connection,
    node: MemoryTreeNode,
    group_id: int,
    now: datetime,
) -> None:
    if node.scope_type == "user":
        await conn.execute(
            """
            INSERT INTO user_global_profiles (bot_id,user_qq,global_traits_summary,evidence_count,updated_at)
            VALUES ($1,$2,$3,1,$4)
            ON CONFLICT (bot_id,user_qq) DO UPDATE
            SET global_traits_summary = CASE WHEN strpos(user_global_profiles.global_traits_summary, $3) > 0
                THEN user_global_profiles.global_traits_summary
                ELSE right(concat_ws('；', nullif(user_global_profiles.global_traits_summary, ''), $3), 240) END,
                evidence_count = user_global_profiles.evidence_count + 1,
                version = user_global_profiles.version + 1, updated_at = GREATEST(user_global_profiles.updated_at, $4)
            """,
            node.bot_id,
            node.owner_user_qq,
            node.summary_text,
            now,
        )
    for qq in node.entity_qqs:
        nickname = await conn.fetchval(
            "SELECT sender_alias FROM group_messages WHERE bot_id = $1 AND group_id = $2 "
            "AND sender_qq = $3 AND NOT is_bot ORDER BY id DESC LIMIT 1",
            node.bot_id,
            group_id,
            qq,
        )
        if not nickname:
            continue
        await conn.execute(
            """
            INSERT INTO user_impressions (
                bot_id,group_id,user_qq,nickname,impression_summary,evidence_count,last_consolidated_at,updated_at
            ) VALUES ($1,$2,$3,$4,$5,1,$6,$6)
            ON CONFLICT (bot_id,group_id,user_qq) DO UPDATE
            SET nickname = EXCLUDED.nickname,
                impression_summary = CASE WHEN strpos(user_impressions.impression_summary, $5) > 0
                    THEN user_impressions.impression_summary
                    ELSE right(concat_ws('；', nullif(user_impressions.impression_summary, ''), $5), 160) END,
                evidence_count = user_impressions.evidence_count + 1,
                version = user_impressions.version + 1, last_consolidated_at = $6,
                updated_at = GREATEST(user_impressions.updated_at, $6)
            """,
            node.bot_id,
            group_id,
            qq,
            nickname.split(":", 1)[-1],
            node.summary_text,
            now,
        )
