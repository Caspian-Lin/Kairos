"""PostgreSQL persistence shared by the bot runtimes."""

import asyncio
import json
from collections.abc import Sequence
from datetime import datetime, timedelta

import asyncpg

from kairos.config import PostgresConfig
from kairos.models import (
    AuditRecord,
    ContextSummary,
    InspirationItem,
    InspirationStatus,
    MemoryNote,
    NormalizedMessage,
    UserImpression,
)

_INSERT_MESSAGE = """
    INSERT INTO group_messages (
        bot_id, group_id, msg_id, sender_qq, sender_alias, content,
        reply_to_msg_id, is_bot, created_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (bot_id, group_id, msg_id) DO NOTHING
"""

_SELECT_RECENT_MESSAGES = """
    SELECT bot_id, group_id, msg_id, sender_qq, sender_alias, content,
           reply_to_msg_id, is_bot, created_at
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
           reply_to_msg_id, is_bot, created_at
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
    WITH matches AS (
        SELECT id, (keywords && $3::text[])::int
                   + CASE
                         WHEN $4::text <> '' THEN GREATEST(
                             similarity(summary_text, $4),
                             word_similarity(summary_text, $4)
                         )
                         ELSE 0
                     END AS score
        FROM memory_notes
        WHERE bot_id = $1 AND scope_group_id = $2
          AND (
              keywords && $3::text[]
              OR ($4 <> '' AND (summary_text % $4 OR summary_text <% $4))
          )
        ORDER BY score DESC, importance DESC, created_at DESC, id DESC
        LIMIT $5
    ), recalled AS (
        UPDATE memory_notes AS note
        SET last_recalled_at = GREATEST(note.last_recalled_at, statement_timestamp())
        FROM matches
        WHERE note.id = matches.id AND note.bot_id = $1 AND note.scope_group_id = $2
        RETURNING note.*, matches.score
    )
    SELECT bot_id, scope_group_id, entity_qqs, summary_text, keywords, importance,
           last_recalled_at, created_at
    FROM recalled
    ORDER BY score DESC, importance DESC, created_at DESC, id DESC
"""


_INSERT_INSPIRATION = """
    INSERT INTO inspiration_queue (
        bot_id, source, external_id, summary, inner_thought, url, media_relpath,
        score, topics, status, created_at, expires_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
    ON CONFLICT (bot_id, source, external_id) DO NOTHING
"""

_RECALL_INSPIRATIONS = """
    SELECT * FROM inspiration_queue
    WHERE bot_id = $1 AND status = 'latent' AND expires_at > statement_timestamp()
      AND topics && $2::text[]
    ORDER BY score DESC, created_at DESC, id DESC
    LIMIT $3
"""

_PICK_INSPIRATION = """
    SELECT * FROM inspiration_queue
    WHERE bot_id = $1 AND status = 'latent' AND expires_at > statement_timestamp()
      AND score >= $2
    ORDER BY score DESC, created_at DESC, id DESC
    LIMIT 1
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

    async def save_message(self, msg: NormalizedMessage) -> None:
        await self._connected_pool().execute(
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
        )

    async def load_recent_messages(
        self, bot_id: str, group_id: int, limit: int = 40
    ) -> list[NormalizedMessage]:
        """Restore individual arrivals in chronological order for session warmup."""
        rows = await self._connected_pool().fetch(_SELECT_RECENT_MESSAGES, bot_id, group_id, limit)
        return _restored_messages(rows)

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

    async def save_audit_log(self, record: AuditRecord) -> None:
        await self._connected_pool().execute(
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
                )
                for item in items
            ],
        )

    async def recall_latent_inspirations(
        self, bot_id: str, topics: Sequence[str], limit: int = 5
    ) -> list[InspirationItem]:
        normalized = list(
            dict.fromkeys(topic.strip().casefold() for topic in topics if topic.strip())
        )
        if limit <= 0 or not normalized:
            return []
        rows = await self._connected_pool().fetch(_RECALL_INSPIRATIONS, bot_id, normalized, limit)
        return [InspirationItem.model_validate(dict(row)) for row in rows]

    async def pick_shareable_inspiration(
        self, bot_id: str, min_score: float = 8.5
    ) -> InspirationItem | None:
        row = await self._connected_pool().fetchrow(_PICK_INSPIRATION, bot_id, min_score)
        return InspirationItem.model_validate(dict(row)) if row is not None else None

    async def mark_inspiration_status(
        self, bot_id: str, inspiration_id: int, status: InspirationStatus
    ) -> bool:
        updated = await self._connected_pool().fetchval(
            _MARK_INSPIRATION, bot_id, inspiration_id, status.value
        )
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
    return [
        NormalizedMessage(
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
        )
        for row in reversed(rows)
    ]
