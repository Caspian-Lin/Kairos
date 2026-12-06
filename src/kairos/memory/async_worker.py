"""Refresh the hot context and write derived memory outside the chat path."""

import asyncio
import json
import re
from collections import OrderedDict, defaultdict
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from math import isfinite
from time import monotonic
from typing import Any, TypedDict
from zoneinfo import ZoneInfo

import structlog

from kairos.config import BotProfile, MemoryConfig
from kairos.harness.compactor import clip_to_tokens
from kairos.harness.prompt_sections import format_system_rules
from kairos.memory.embedding import cosine_similarity
from kairos.memory.lexical import IndexedNodeInput, LexicalIndex
from kairos.memory.pg_store import (
    COMPACT_BATCH_MIN,
    MAX_ACTIVE_LEAVES_PER_TOPIC,
    MIN_RETAINED_LEAVES_PER_TOPIC,
    MemoryPromotion,
    PgStore,
    TopicCompaction,
)
from kairos.memory.provider import (
    _keywords,
    current_speaker_names,
    extract_keywords,
    recall_items,
    render_scratchpad,
    request_embeddings,
)
from kairos.models import (
    ChatMessage,
    CompactionOutcome,
    ContextSummary,
    DreamingAuditRecord,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryNote,
    MemoryRecallHit,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    UserImpression,
    WarmMemory,
    WorkspaceFileEntry,
)
from kairos.protocols import (
    AdaptiveMemoryProvider,
    ContextCompactor,
    EmbeddingClient,
    InspirationStore,
    LLMClient,
    MemoryProvider,
    MemoryStore,
    SummaryStore,
)
from kairos.telemetry.trace_store import PipelineEvent, PipelineTraceStore

_log = structlog.get_logger()
_DREAMING_BACKOFF_SECONDS = (0.5, 1.5)
_DREAMING_PROMOTION_BATCH_SIZE = 16
_DREAMING_EXTRACTION_MAX_PAGES = 20
_DREAMING_COMPACTION_BATCH_SIZE = 48
type _GroupKey = tuple[str, int]


class _DreamingTopic(TypedDict):
    title: str
    summary_text: str
    leaf_count: int


class HotContextCache:
    def __init__(self, max_groups: int = 64) -> None:
        if max_groups < 1:
            raise ValueError("max_groups must be positive")
        self._max_groups = max_groups
        self._entries: OrderedDict[_GroupKey, WarmMemory] = OrderedDict()
        self._superseded: OrderedDict[tuple[str, int], None] = OrderedDict()

    def get_warm_memory(self, bot_id: str, group_id: int) -> WarmMemory:
        key = (bot_id, group_id)
        memory = self._entries.get(key)
        if memory is None:
            return WarmMemory()
        self._entries.move_to_end(key)
        return memory

    def put(self, bot_id: str, group_id: int, memory: WarmMemory) -> None:
        key = (bot_id, group_id)
        live = [
            item
            for item in memory.scratchpad
            if item.source_node_id is None
            or item.corrected
            or (bot_id, item.source_node_id) not in self._superseded
        ]
        if len(live) != len(memory.scratchpad):
            memory = memory.model_copy(update={"scratchpad": live})
        self._entries[key] = memory
        self._entries.move_to_end(key)
        if len(self._entries) > self._max_groups:
            self._entries.popitem(last=False)

    def seed_summaries(
        self, bot_id: str, group_id: int, summaries: Sequence[ContextSummary]
    ) -> None:
        current = self.get_warm_memory(bot_id, group_id)
        self.put(bot_id, group_id, current.model_copy(update={"summaries": list(summaries)}))

    def clear_group(self, bot_id: str, group_id: int) -> None:
        self._entries.pop((bot_id, group_id), None)

    def forget_memory_source(self, bot_id: str, node_id: int, *, superseded: bool = True) -> None:
        if superseded:
            self._superseded[(bot_id, node_id)] = None
            self._superseded.move_to_end((bot_id, node_id))
            if len(self._superseded) > self._max_groups * 12:
                self._superseded.popitem(last=False)
        for (owner, group_id), memory in self._entries.items():
            if owner != bot_id:
                continue
            retained = [
                item
                for item in memory.scratchpad
                if item.source_node_id != node_id or item.corrected
            ]
            if len(retained) != len(memory.scratchpad):
                self._entries[(owner, group_id)] = memory.model_copy(
                    update={"scratchpad": retained}
                )

    def forget_inspiration(
        self, bot_id: str, inspiration_id: int, *, group_id: int | None = None
    ) -> None:
        for (owner, group), memory in self._entries.items():
            if (
                owner == bot_id
                and (group_id is None or group == group_id)
                and any(item.id == inspiration_id for item in memory.inspirations)
            ):
                self._entries[(owner, group)] = memory.model_copy(
                    update={
                        "inspirations": [
                            item for item in memory.inspirations if item.id != inspiration_id
                        ]
                    }
                )


@dataclass(slots=True)
class _GroupWork:
    last_msg_id: str | None = None
    warm_arrivals: int = 0
    note_arrivals: int = 0
    startup_scheduled: bool = False
    startup_pending: bool = False
    pending: tuple[NormalizedMessage, ...] | None = None
    task: asyncio.Task[None] | None = None
    idle_task: asyncio.Task[None] | None = None
    reset_at: datetime | None = None
    generation: int = 0
    inspiration_revision: int = 0
    last_association_at: float | None = None


class AsyncMemoryWorker:
    def __init__(
        self,
        provider: MemoryProvider | None = None,
        memory_store: MemoryStore | None = None,
        summary_store: SummaryStore | None = None,
        compactor: ContextCompactor | None = None,
        llm: LLMClient | None = None,
        *,
        max_groups: int = 64,
        inspiration_store: InspirationStore | None = None,
        adaptive_store: PgStore | None = None,
        adaptive_providers: Mapping[str, AdaptiveMemoryProvider] | None = None,
        embedding_clients: Mapping[str, EmbeddingClient] | None = None,
        trace_store: PipelineTraceStore | None = None,
        on_context_reset: Callable[[str, int, Sequence[NormalizedMessage]], ContextSummary | None]
        | None = None,
    ) -> None:
        self._provider = provider
        self._memory_store = memory_store
        self._summary_store = summary_store
        self._compactor = compactor
        self._llm = llm
        self._trace_store = trace_store
        self._cache = HotContextCache(max_groups)
        self._max_groups = max_groups
        self._groups: OrderedDict[_GroupKey, _GroupWork] = OrderedDict()
        self._closed = False
        self._on_context_reset = on_context_reset
        self._inspiration_store = inspiration_store
        self._workspace_files: OrderedDict[tuple[str, int], list[WorkspaceFileEntry]] = (
            OrderedDict()
        )
        self._write_lock = asyncio.Lock()
        self._manual_compactions: dict[_GroupKey, object] = {}
        self._adaptive_store = adaptive_store
        self._adaptive_providers = dict(adaptive_providers or {})
        self._embedding_clients = dict(embedding_clients or {})
        self._memory_configs: dict[str, MemoryConfig] = {}
        self._adaptive_tasks: set[asyncio.Task[None]] = set()
        self._observed_aliases: OrderedDict[tuple[str, int, int], tuple[str, object]] = (
            OrderedDict()
        )
        self._attribution_tasks: dict[str, asyncio.Task[None]] = {}
        self._attribution_events: dict[str, asyncio.Event] = {}
        self._scratchpad_locks = [asyncio.Lock() for _ in range(max_groups)]
        self._extraction_locks = [asyncio.Lock() for _ in range(max_groups)]
        self._dreaming_locks: dict[str, asyncio.Lock] = {}

    def get_warm_memory(
        self,
        bot_id: str,
        group_id: int,
        *,
        recent_messages: Sequence[NormalizedMessage] | None = None,
        render: bool = True,
    ) -> WarmMemory:
        current = self._cache.get_warm_memory(bot_id, group_id)
        files = self._workspace_files.get((bot_id, group_id))
        if render and bot_id in self._memory_configs:
            scoped_messages = (
                [
                    msg
                    for msg in recent_messages
                    if msg.bot_id == bot_id and msg.group_id == group_id
                ]
                if recent_messages is not None
                else None
            )
            current = current.model_copy(
                update={
                    "scratchpad": render_scratchpad(
                        current.scratchpad, scoped_messages, self._memory_configs[bot_id]
                    )
                }
            )
        if not current.inspirations and not files:
            return current
        now = datetime.now(UTC)
        return current.model_copy(
            update={
                "inspirations": [item for item in current.inspirations if item.expires_at > now],
                "workspace_files": files or [],
            }
        )

    def seed_workspace_files(
        self, bot_id: str, files: Sequence[WorkspaceFileEntry], *, group_id: int
    ) -> None:
        summary: list[WorkspaceFileEntry] = []
        recent = sorted(files, key=lambda item: item.created_at, reverse=True)
        for category in ("artworks", "stickers"):
            summary.extend([item for item in recent if item.category == category][:6])
        key = (bot_id, group_id)
        self._workspace_files[key] = summary
        self._workspace_files.move_to_end(key)
        if len(self._workspace_files) > self._max_groups:
            self._workspace_files.popitem(last=False)

    def forget_inspiration(
        self, bot_id: str, inspiration_id: int, *, group_id: int | None = None
    ) -> None:
        if group_id is None:
            for (owner, _), work in self._groups.items():
                if owner == bot_id:
                    work.inspiration_revision += 1
        elif (state := self._groups.get((bot_id, group_id))) is not None:
            state.inspiration_revision += 1
        self._cache.forget_inspiration(bot_id, inspiration_id, group_id=group_id)

    def _inspirations_enabled(self, profile: BotProfile) -> bool:
        return self._inspiration_store is not None and (
            profile.activity.enabled or profile.image_gen.enabled
        )

    def _has_jobs(self, profile: BotProfile) -> bool:
        return (
            profile.memory.enabled
            or profile.compaction.enabled
            or self._inspirations_enabled(profile)
        )

    def seed_summaries(
        self, bot_id: str, group_id: int, summaries: Sequence[ContextSummary]
    ) -> None:
        self._cache.seed_summaries(bot_id, group_id, summaries)

    def schedule_warmup(
        self, profile: BotProfile, group_id: int, messages: Sequence[NormalizedMessage]
    ) -> None:
        if self._closed or not self._has_jobs(profile):
            return
        self.start_adaptive_jobs(profile)
        state = self._state((profile.bot_id, group_id))
        if state is None or state.startup_scheduled:
            return
        state.startup_scheduled = state.startup_pending = True
        if messages and state.last_msg_id is None:
            state.last_msg_id = messages[-1].last_msg_id
        self._dispatch(profile, group_id, messages, state)

    def on_messages_updated(
        self, profile: BotProfile, group_id: int, messages: Sequence[NormalizedMessage]
    ) -> None:
        if self._closed or not messages or not self._has_jobs(profile):
            return
        self.start_adaptive_jobs(profile)
        event = self._attribution_events.get(profile.bot_id)
        if event is not None and not (messages[-1].is_bot or messages[-1].is_peer_bot):
            event.set()
        state = self._state((profile.bot_id, group_id))
        if state is None or state.last_msg_id == messages[-1].last_msg_id:
            return
        arrivals = self._new_arrivals(messages, state.last_msg_id)
        state.last_msg_id = messages[-1].last_msg_id
        state.warm_arrivals += arrivals
        state.note_arrivals += arrivals
        if any(not (msg.is_bot or msg.is_peer_bot) for msg in messages[-arrivals:]):
            self._schedule_idle_extraction(profile, group_id, state)
        if (
            self._adaptive_store is not None
            and profile.memory.associative_auto_enabled
            and not (messages[-1].is_bot or messages[-1].is_peer_bot)
        ):
            now = monotonic()
            if (
                state.last_association_at is None
                or now - state.last_association_at >= profile.memory.associative_cooldown_seconds
            ):
                state.last_association_at = now
                self.schedule_association(profile, group_id, messages[-1].content[:120], messages)
        if (
            state.task is not None
            or self._warm_due(profile, state)
            or self._notes_due(profile, state)
            or self._inspirations_enabled(profile)
            or self._compaction_due(profile, messages)
        ):
            self._dispatch(profile, group_id, messages, state)

    @staticmethod
    def _new_arrivals(messages: Sequence[NormalizedMessage], last_msg_id: str | None) -> int:
        if last_msg_id is None:
            return len(messages)
        # An evicted or coalesced tail still represents at least one new arrival.
        for count, message in enumerate(reversed(messages)):
            if message.last_msg_id == last_msg_id:
                return count
        return 1

    def _state(self, key: _GroupKey) -> _GroupWork | None:
        if key not in self._groups:
            if len(self._groups) == self._max_groups:
                evict = next(
                    (key for key, state in self._groups.items() if state.task is None), None
                )
                if evict is None:
                    return None
                idle = self._groups[evict].idle_task
                if idle is not None:
                    idle.cancel()
                del self._groups[evict]
            self._groups[key] = _GroupWork()
        self._groups.move_to_end(key)
        return self._groups[key]

    def _dispatch(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        state: _GroupWork,
    ) -> None:
        state.pending = tuple(messages)
        if state.task is None:
            state.task = asyncio.create_task(self._run(profile, group_id, state))

    def _warm_due(self, profile: BotProfile, state: _GroupWork) -> bool:
        return state.startup_pending or (
            profile.memory.enabled
            and (self._provider is not None or profile.bot_id in self._adaptive_providers)
            and profile.memory.warm_trigger_messages > 0
            and state.warm_arrivals >= profile.memory.warm_trigger_messages
        )

    def _notes_due(self, profile: BotProfile, state: _GroupWork) -> bool:
        return (
            profile.memory.enabled
            and self._adaptive_store is None
            and self._llm is not None
            and self._memory_store is not None
            and profile.worker_model_key is not None
            and state.note_arrivals >= profile.memory.note_extract_interval_messages
        )

    def _compaction_due(self, profile: BotProfile, messages: Sequence[NormalizedMessage]) -> bool:
        return (
            profile.compaction.enabled
            and self._adaptive_store is None
            and self._compactor is not None
            and len(messages) > profile.compaction.keep_recent_messages
        )

    async def _run(self, profile: BotProfile, group_id: int, state: _GroupWork) -> None:
        try:
            while state.pending is not None:
                messages, state.pending = state.pending, None
                generation = state.generation
                warm_due = self._warm_due(profile, state)
                notes_due = self._notes_due(profile, state)
                if warm_due:
                    state.startup_pending = False
                    state.warm_arrivals = 0
                if notes_due:
                    state.note_arrivals = 0

                key = (profile.bot_id, group_id)
                if warm_due:
                    await _run_job(
                        "warmup", self._refresh(profile, group_id, messages, state, generation), key
                    )
                if generation != state.generation:
                    continue
                if self._inspirations_enabled(profile):
                    await _run_job(
                        "inspiration_recall",
                        self._refresh_inspirations(profile, group_id, messages, state, generation),
                        key,
                    )
                if generation != state.generation:
                    continue
                if key not in self._manual_compactions and self._compaction_due(profile, messages):
                    await _run_job(
                        "compaction",
                        self._compact(profile, group_id, messages, state, generation),
                        key,
                    )
                if notes_due and generation == state.generation:
                    await _run_job(
                        "extraction",
                        self._extract(profile, group_id, messages, state, generation),
                        key,
                    )
        finally:
            state.task = None
            state.pending = None

    async def _refresh(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        state: _GroupWork,
        generation: int,
    ) -> None:
        bot_id = profile.bot_id
        active_users = list(
            dict.fromkeys(
                message.sender_qq
                for message in reversed(messages)
                if not (message.is_bot or message.is_peer_bot)
            )
        )
        adaptive = self._adaptive_providers.get(bot_id)
        if profile.memory.enabled and adaptive is not None:
            async with self._scratchpad_lock(bot_id, group_id):
                recalled = await adaptive.recall(bot_id, group_id, active_users, messages)
                self._put_recalled(profile, group_id, recalled, state, generation)
            return
        if profile.memory.enabled and self._provider is not None:
            recalled = await self._provider.recall(bot_id, group_id, active_users, messages)
        elif profile.compaction.enabled and self._summary_store is not None:
            summaries = await self._summary_store.load_recent_summaries(
                bot_id, group_id, profile.compaction.max_persisted_summaries
            )
            recalled = WarmMemory(summaries=summaries)
        else:
            return
        self._put_recalled(profile, group_id, recalled, state, generation)

    def _put_recalled(
        self,
        profile: BotProfile,
        group_id: int,
        recalled: WarmMemory,
        state: _GroupWork,
        generation: int,
    ) -> None:
        if generation != state.generation:
            return
        bot_id = profile.bot_id
        current = self._cache.get_warm_memory(bot_id, group_id)
        restored = [*current.summaries, *recalled.summaries]
        resets = [item.created_at for item in restored if not item.summary_text]
        if resets:
            state.reset_at = max([*resets, *([state.reset_at] if state.reset_at else [])])
        summaries = _recent_summaries(
            [
                item
                for item in restored
                if item.summary_text
                and (state.reset_at is None or item.created_at > state.reset_at)
            ],
            profile.compaction.max_persisted_summaries,
        )
        self._cache.put(
            bot_id,
            group_id,
            recalled.model_copy(
                update={"summaries": summaries, "inspirations": current.inspirations}
            ),
        )

    async def _refresh_inspirations(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        state: _GroupWork,
        generation: int,
    ) -> None:
        store = self._inspiration_store
        if store is None:
            return
        revision = state.inspiration_revision
        topics = extract_keywords(
            [message for message in messages[-16:] if not (message.is_bot or message.is_peer_bot)]
        )
        items = (
            await store.recall_latent_inspirations(
                profile.bot_id, topics, limit=4, group_id=group_id
            )
            if topics
            else []
        )
        if generation == state.generation and revision == state.inspiration_revision:
            current = self._cache.get_warm_memory(profile.bot_id, group_id)
            self._cache.put(
                profile.bot_id, group_id, current.model_copy(update={"inspirations": items[:4]})
            )

    def _invalidate_group(
        self,
        bot_id: str,
        group_id: int,
        reset_at: datetime,
        *,
        clear_hot_memory: bool,
    ) -> None:
        key = (bot_id, group_id)
        if (state := self._groups.get(key)) is not None:
            if state.idle_task is not None:
                state.idle_task.cancel()
                state.idle_task = None
            state.generation += 1
            state.reset_at = max(state.reset_at or reset_at, reset_at)
            state.pending = None
            state.startup_pending = False
            state.last_msg_id = None
            state.warm_arrivals = state.note_arrivals = 0
        self._manual_compactions.pop(key, None)
        if clear_hot_memory:
            self._cache.clear_group(bot_id, group_id)
        else:
            self.seed_summaries(bot_id, group_id, ())

    async def reset_group(
        self,
        bot_id: str,
        group_id: int,
        watermark: ContextSummary,
        *,
        clear_hot_memory: bool = False,
    ) -> None:
        if watermark.bot_id != bot_id or watermark.group_id != group_id or watermark.summary_text:
            raise ValueError("The reset marker must match the group and contain an empty summary")
        async with self._write_lock:
            if self._summary_store is not None:
                await self._summary_store.save_summary(watermark)
            self._invalidate_group(
                bot_id, group_id, watermark.created_at, clear_hot_memory=clear_hot_memory
            )

    async def _save_compaction(
        self, profile: BotProfile, group_id: int, summary: ContextSummary
    ) -> None:
        if self._summary_store is not None:
            await self._summary_store.save_summary(summary)
        current = self._cache.get_warm_memory(profile.bot_id, group_id)
        summaries = _recent_summaries(
            [*current.summaries, summary], profile.compaction.max_persisted_summaries
        )
        self.seed_summaries(profile.bot_id, group_id, summaries)

    async def compact_now(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
    ) -> CompactionOutcome:
        compactor = self._compactor
        if self._closed or compactor is None:
            return CompactionOutcome(status="skipped", reason="compactor_unavailable")
        key = (profile.bot_id, group_id)
        token = object()
        async with self._write_lock:
            if key in self._manual_compactions:
                return CompactionOutcome(status="skipped", reason="compaction_in_progress")
            self._manual_compactions[key] = token
            if (state := self._groups.get(key)) is not None:
                state.generation += 1
            current = self._cache.get_warm_memory(profile.bot_id, group_id)
            summaries = _recent_summaries(
                [*existing_summaries, *current.summaries],
                profile.compaction.max_persisted_summaries,
            )
        try:
            outcome = await compactor.compact_with_outcome(profile, group_id, messages, summaries)
            async with self._write_lock:
                if self._manual_compactions.get(key) is not token:
                    return CompactionOutcome(
                        status="skipped", attempts=outcome.attempts, reason="context_reset"
                    )
                if outcome.status == "succeeded" and outcome.summary is not None:
                    await self._save_compaction(profile, group_id, outcome.summary)
            return outcome
        finally:
            if self._manual_compactions.get(key) is token:
                self._manual_compactions.pop(key)

    async def _compact(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        state: _GroupWork,
        generation: int,
    ) -> None:
        compactor = self._compactor
        current = self._cache.get_warm_memory(profile.bot_id, group_id)
        if compactor is None or not compactor.should_compact(profile, messages, current.summaries):
            return
        outcome = await compactor.compact_with_outcome(
            profile, group_id, messages, current.summaries
        )
        async with self._write_lock:
            if (
                generation != state.generation
                or (profile.bot_id, group_id) in self._manual_compactions
            ):
                return
            if outcome.status == "reset_required":
                marker = (
                    self._on_context_reset(profile.bot_id, group_id, messages)
                    if self._on_context_reset is not None
                    else None
                )
                if marker is not None and self._summary_store is not None:
                    await self._summary_store.save_summary(marker)
                self._invalidate_group(
                    profile.bot_id,
                    group_id,
                    marker.created_at if marker else datetime.now(UTC),
                    clear_hot_memory=False,
                )
                _log.warning(
                    "context_compaction_reset",
                    bot_id=profile.bot_id,
                    group_id=group_id,
                    attempts=outcome.attempts,
                    reason=outcome.reason,
                )
            elif outcome.summary is not None:
                await self._save_compaction(profile, group_id, outcome.summary)

    async def _extract(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        state: _GroupWork,
        generation: int,
    ) -> None:
        if self._llm is None or self._memory_store is None or profile.worker_model_key is None:
            return
        recent = [
            message for message in messages[-16:] if not (message.is_bot or message.is_peer_bot)
        ]
        if not recent:
            return
        nicknames = {
            message.sender_qq: message.sender_alias.split(":", 1)[-1] for message in recent
        }
        dialogue = "\n".join(
            f"{message.sender_qq} {message.sender_alias}: {message.content[:240]}"
            for message in recent
        )
        instruction = (
            "从群聊提取短期印象与最多两条事件。只输出 JSON。"
            '格式为 {"impressions":[{"user_qq":123,"impression_summary":"简短印象"}],'
            '"notes":[{"summary_text":"简短事件","entity_qqs":[123],"keywords":["关键词"]}]}。'
            "无内容时输出空数组。"
        )
        prompt = [
            ChatMessage(
                role="system",
                content="\n\n".join(
                    filter(None, (format_system_rules(profile.system_rules.l4a), instruction))
                ),
            ),
            ChatMessage(role="user", content=dialogue),
        ]
        result = await self._llm.chat_completion(
            profile.worker_model_key,
            prompt,
            session_id=f"{profile.bot_id}:{group_id}:memory",
            max_tokens=500,
            response_format={"type": "json_object"},
        )
        payload = _parse_json_object(result.content[:8192])
        async with self._write_lock:
            if generation != state.generation:
                return
            now = datetime.now(UTC)
            for row in _rows(payload.get("impressions"), len(nicknames)):
                try:
                    impression = UserImpression.model_validate(
                        {
                            **row,
                            "bot_id": profile.bot_id,
                            "group_id": group_id,
                            "nickname": "",
                            "updated_at": now,
                        }
                    )
                except ValueError:
                    continue
                text = impression.impression_summary.strip()[:80]
                if text and impression.user_qq in nicknames and isfinite(impression.affinity_score):
                    impression.nickname = nicknames[impression.user_qq]
                    impression.impression_summary = text
                    await self._memory_store.upsert_user_impression(impression)
            for row in _rows(payload.get("notes"), 2):
                try:
                    note = MemoryNote.model_validate(
                        {
                            **row,
                            "bot_id": profile.bot_id,
                            "scope_group_id": group_id,
                            "created_at": now,
                            "last_recalled_at": None,
                        }
                    )
                except ValueError:
                    continue
                note.summary_text = note.summary_text.strip()[:160]
                if note.summary_text:
                    note.entity_qqs = list(
                        dict.fromkeys(qq for qq in note.entity_qqs if qq in nicknames)
                    )
                    note.keywords = list(
                        dict.fromkeys(
                            key.strip().casefold()[:32] for key in note.keywords if key.strip()
                        )
                    )[:8]
                    note.importance = max(1, min(note.importance, 32767))
                    await self._memory_store.save_memory_note(note)

    def _adaptive_allowed(self, profile: BotProfile, group_id: int | None = None) -> bool:
        return (
            not self._closed
            and self._adaptive_store is not None
            and profile.memory.enabled
            and (
                group_id is None or not profile.allowed_groups or group_id in profile.allowed_groups
            )
        )

    def _scratchpad_lock(self, bot_id: str, group_id: int) -> asyncio.Lock:
        return self._scratchpad_locks[hash((bot_id, group_id)) % len(self._scratchpad_locks)]

    def _put_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: list[MemoryScratchpadItem],
    ) -> None:
        current = self._cache.get_warm_memory(bot_id, group_id)
        self._cache.put(bot_id, group_id, current.model_copy(update={"scratchpad": items}))

    def _schedule_adaptive(
        self,
        name: str,
        profile: BotProfile,
        group_id: int,
        operation: Callable[[PgStore], Awaitable[None]],
    ) -> asyncio.Task[None] | None:
        store = self._adaptive_store
        if store is None or not self._adaptive_allowed(profile, group_id):
            return None
        self._memory_configs[profile.bot_id] = profile.memory

        async def run() -> None:
            await _run_job(name, operation(store), (profile.bot_id, group_id))

        task = asyncio.create_task(run())
        self._adaptive_tasks.add(task)
        task.add_done_callback(self._adaptive_tasks.discard)
        return task

    def schedule_alias(
        self,
        profile: BotProfile,
        group_id: int,
        user_qq: int,
        alias: str,
        seen_at: datetime,
    ) -> asyncio.Task[None] | None:
        alias = alias.strip()[:80]
        if (
            not alias
            or profile.memory.isolation_mode == "strict_group"
            or not self._adaptive_allowed(profile, group_id)
        ):
            return None
        key = (profile.bot_id, group_id, user_qq)
        previous = self._observed_aliases.get(key)
        if previous is not None and previous[0] == alias:
            self._observed_aliases.move_to_end(key)
            return None
        token = object()
        self._observed_aliases[key] = (alias, token)
        self._observed_aliases.move_to_end(key)
        if len(self._observed_aliases) > self._max_groups * 32:
            self._observed_aliases.popitem(last=False)

        async def save(store: PgStore) -> None:
            try:
                async with self._scratchpad_lock(profile.bot_id, group_id):
                    await store.record_user_alias(profile.bot_id, group_id, user_qq, alias, seen_at)
            except Exception:
                if self._observed_aliases.get(key) == (alias, token):
                    self._observed_aliases.pop(key)
                raise

        return self._schedule_adaptive("user_alias", profile, group_id, save)

    def schedule_note(
        self, profile: BotProfile, group_id: int, text: str
    ) -> asyncio.Task[None] | None:
        note = text.strip()[: profile.memory.note_max_chars].rstrip()
        if not note or not profile.memory.m1_max_notes:
            return None

        async def save(store: PgStore) -> None:
            item = MemoryScratchpadItem(
                bot_id=profile.bot_id,
                scope_group_id=group_id,
                origin="l2_note",
                summary_text=note,
            )
            event = PipelineEvent(
                self._trace_store, profile.bot_id, group_id, "note", "L2 便签写入 M1"
            )
            with event.run(), event.step("note_commit"):
                async with self._scratchpad_lock(profile.bot_id, group_id):
                    updated = await store.append_scratchpad(
                        profile.bot_id, group_id, [item], profile.memory
                    )
                    self._put_scratchpad(profile.bot_id, group_id, updated)

        return self._schedule_adaptive("l2_note", profile, group_id, save)

    def schedule_extraction(
        self,
        profile: BotProfile,
        group_id: int,
        evicted: Sequence[NormalizedMessage],
    ) -> asyncio.Task[None] | None:
        batch = tuple(evicted)

        async def extract(_store: PgStore) -> None:
            await self.extract_epoch(profile, group_id, batch)

        return (
            self._schedule_adaptive("l4a_extraction", profile, group_id, extract) if batch else None
        )

    def _schedule_idle_extraction(
        self, profile: BotProfile, group_id: int, state: _GroupWork
    ) -> None:
        if state.idle_task is not None:
            state.idle_task.cancel()
            state.idle_task = None
        delay = profile.memory.idle_extract_seconds
        if delay <= 0 or not profile.worker_model_key:
            return
        minimum = profile.memory.idle_extract_min_messages

        async def extract_when_idle(store: PgStore) -> None:
            try:
                await asyncio.sleep(delay)
                batch = await store.load_unextracted_messages(
                    profile.bot_id,
                    group_id,
                    max(minimum, profile.compaction.epoch_trigger_messages),
                )
                if len(batch) >= minimum:
                    await self.extract_epoch(profile, group_id, batch)
            finally:
                if state.idle_task is asyncio.current_task():
                    state.idle_task = None

        state.idle_task = self._schedule_adaptive("l4a_idle", profile, group_id, extract_when_idle)

    async def extract_epoch(
        self,
        profile: BotProfile,
        group_id: int,
        evicted: Sequence[NormalizedMessage],
    ) -> bool:
        store = self._adaptive_store
        if not self._adaptive_allowed(profile, group_id) or store is None:
            return False
        self._memory_configs[profile.bot_id] = profile.memory
        lock = self._extraction_locks[
            hash((profile.bot_id, group_id)) % len(self._extraction_locks)
        ]
        event = PipelineEvent(
            self._trace_store,
            profile.bot_id,
            group_id,
            "l4a",
            "L4-a 提取事实，更新 M1",
            source_msg_id=evicted[-1].last_msg_id if evicted else "",
        )
        with event.run():
            async with lock:
                with event.step("memory_load", requested_messages=len(evicted)) as loaded:
                    batch, watermark = await store.prepare_extraction(
                        profile.bot_id, group_id, evicted
                    )
                    dialogue = _dialogue(
                        batch, timezone=ZoneInfo(profile.schedule.timezone), max_chars=500
                    )
                    loaded.detail.update(
                        messages=len(batch),
                        working_items=0,
                        messages_preview=[
                            {key: row[key] for key in ("id", "speaker", "time", "text")}
                            for row in dialogue[:20]
                        ],
                    )
                    if not batch or watermark is None:
                        loaded.status = "filtered"
                        event.outcome = "BACKGROUND_SKIPPED"
                        return False
                    working = await store.load_scratchpad(
                        profile.bot_id,
                        group_id,
                        strict_group=profile.memory.isolation_mode == "strict_group",
                    )
                    loaded.detail["working_items"] = len(working)
                recent_working = sorted(
                    working, key=lambda item: item.last_accessed_at or item.created_at, reverse=True
                )
                context = [
                    *[item for item in recent_working if item.origin == "l4a_fact"][:20],
                    *[item for item in recent_working if item.origin != "l4a_fact"][:20],
                ]
                max_facts = max(24, min(48, len(batch)))
                with event.step(
                    "memory_model", working_items=len(context), model_slot=profile.worker_model_key
                ) as inference:
                    payload = await self._worker_json(
                        profile,
                        f"{group_id}:l4a",
                        "你是中立客观的群聊事件与信息记录员。全面记录群友提到的有信息量的事件、"
                        "个人经历、生活/工作/游戏/学习动态、观点与讨论结论、物品/作品/地点/技术提及、"
                        "计划与约定、习惯偏好，以及对已有记忆的纠正。保留事件时间、人物归属和具体细节，"
                        "区分亲历、转述、观点和计划。不要按 Bot 的兴趣或是否与 Bot 有关进行筛选，"
                        "不要因事件只发生一次或已经结束而丢弃。仅过滤无实质内容的纯寒暄、表情、单字语气词和无意义刷屏。"
                        '没有实质信息时输出 "facts":[]。'
                        f"facts 最多 {max_facts} 条。每条事实给出 4–10 个检索词，"
                        "涵盖事实原词、同义词、上位类别与口语别称，例如桌游、聚会活动、跑团。仅输出 JSON，"
                        '格式为 {"facts":[{"summary_text":"事实",'
                        '"source_msg_ids":["消息 ID"],"entity_qqs":[QQ],"cue_terms":["关键词"],'
                        '"corrected_source_node_id":null}]}。只有明确纠正时填写旧节点 ID。',
                        {
                            "working_memory": [item.model_dump(mode="json") for item in context],
                            "evicted_messages": dialogue,
                        },
                        system_rules=profile.system_rules.l4a,
                        model_key=profile.worker_model_key,
                        max_tokens=max(2000, max_facts * 120),
                    )
                if payload is None or not isinstance(payload.get("facts"), list):
                    inference.status = "filtered"
                    inference.detail.update(extracted_facts=[], raw_facts_count=0)
                    event.outcome = "BACKGROUND_SKIPPED"
                    return False
                items = _extracted_facts(
                    profile.bot_id, group_id, batch, context, payload["facts"], max_facts
                )
                inference.detail.update(
                    raw_facts_count=len(payload["facts"]),
                    extracted_facts=[
                        {
                            "summary_text": item.summary_text,
                            "cue_terms": item.cue_terms,
                            "entity_qqs": item.entity_qqs,
                            "corrected": item.corrected,
                            "source_node_id": item.source_node_id,
                        }
                        for item in items
                    ],
                )
                with event.step(
                    "memory_commit",
                    facts=len(items),
                    watermark_msg_id=watermark.covered_until_msg_id,
                ) as commit:
                    async with self._scratchpad_lock(profile.bot_id, group_id):
                        updated = await store.append_scratchpad(
                            profile.bot_id,
                            group_id,
                            items,
                            profile.memory,
                            watermark=watermark,
                        )
                        self._put_scratchpad(profile.bot_id, group_id, updated)
                        retained = {
                            item.summary_text for item in updated if item.origin == "l4a_fact"
                        }
                        commit.detail["committed_previews"] = list(
                            dict.fromkeys(
                                item.summary_text for item in items if item.summary_text in retained
                            )
                        )
                return True

    def schedule_association(
        self,
        profile: BotProfile,
        group_id: int,
        hint: str,
        recent: Sequence[NormalizedMessage],
    ) -> asyncio.Task[None] | None:
        hint = hint.strip()[: profile.memory.associative_hint_max_chars].rstrip()
        model_key = profile.association_model_key
        if not hint or not model_key or profile.bot_id not in self._adaptive_providers:
            return None
        messages = tuple(
            msg for msg in recent[-12:] if (msg.bot_id, msg.group_id) == (profile.bot_id, group_id)
        )

        async def associate(store: PgStore) -> None:
            event = PipelineEvent(
                self._trace_store,
                profile.bot_id,
                group_id,
                "l4c",
                "L4-c 后台多跳联想",
                source_msg_id=messages[-1].last_msg_id if messages else "",
            )
            with event.run():
                async with asyncio.timeout(profile.memory.associative_timeout_seconds):
                    with event.step("memory_load", messages=len(messages), hint=hint) as load:
                        names = current_speaker_names(messages)
                        nodes, _ = await store.load_memory_tree(profile.bot_id, "group", group_id)
                        directory = _topic_directory(nodes)
                        load.detail["topics_count"] = sum(
                            node.node_type == "topic" and node.status != "superseded"
                            for node in nodes
                        )

                    max_hops = 3
                    tried_queries: list[str] = []
                    seen_queries: set[str] = set()
                    collected_hits: list[MemoryRecallHit] = []
                    seen_node_ids: set[int] = set()
                    hops_run = 0

                    with event.step(
                        "memory_model", model_slot=model_key, hops_run=0, queries=tried_queries
                    ) as inference:
                        for hop in range(1, max_hops + 1):
                            if hop == 1:
                                payload: dict[str, Any] = {
                                    "hint": hint,
                                    "recent": _dialogue(messages),
                                    "topics": directory,
                                }
                                prompt = (
                                    "根据线索、近期对话和主题目录，生成最多三个检索词。"
                                    "若怀疑还有隐式关联需查看本轮命中后再顺藤摸瓜，将 done 设为 false；"
                                    '否则设为 true。仅输出 {"queries":["检索词"],"done":true}。'
                                )
                            else:
                                payload = {
                                    "hint": hint,
                                    "hop": hop,
                                    "recent": _dialogue(messages),
                                    "topics": directory,
                                    "tried_queries": tried_queries,
                                    "found_so_far": [
                                        {
                                            "title": hit.node.title,
                                            "summary": hit.node.summary_text[:140],
                                        }
                                        for hit in collected_hits[:6]
                                    ],
                                }
                                prompt = (
                                    "结合已找到的记忆(found_so_far)与主题目录，判断是否需要继续追查隐式关联线索。"
                                    '够用或无新线索时输出 {"done":true,"queries":[]}；'
                                    "需要继续深挖时输出最多三个未查过的新检索词，仅输出 JSON。"
                                )
                            result = await self._worker_json(
                                profile,
                                f"{group_id}:l4c",
                                prompt,
                                payload,
                                system_rules=profile.system_rules.l4c,
                                model_key=model_key,
                                max_tokens=240,
                            )
                            hops_run = hop
                            inference.detail["hops_run"] = hops_run
                            raw_queries = _strings(result.get("queries"), 3, 100) if result else []
                            new_queries = [q for q in raw_queries if q not in seen_queries]
                            done = bool(result.get("done", True)) if result else True
                            if not new_queries:
                                if hop == 1:
                                    inference.status = "filtered"
                                    event.outcome = "BACKGROUND_SKIPPED"
                                    return
                                break
                            for q in new_queries:
                                seen_queries.add(q)
                                tried_queries.append(q)
                            hop_hits = await self._adaptive_providers[
                                profile.bot_id
                            ].recall_memory_tree(
                                profile.bot_id,
                                group_id,
                                list(names),
                                messages,
                                deep_recall=hop > 1,
                                query=" ".join(new_queries),
                            )
                            added = 0
                            for hit in hop_hits:
                                if hit.node.id is not None and hit.node.id not in seen_node_ids:
                                    seen_node_ids.add(hit.node.id)
                                    collected_hits.append(hit)
                                    added += 1
                            if done or len(collected_hits) >= 5 or (hop > 1 and added == 0):
                                break
                    async with self._scratchpad_lock(profile.bot_id, group_id):
                        with event.step("memory_search") as search:
                            search.detail["hits"] = len(collected_hits)
                            search.detail["hops_run"] = hops_run
                            search.detail["queries"] = tried_queries
                            search.detail["recalled_nodes"] = [
                                {
                                    "node_id": hit.node.id,
                                    "title": hit.node.title,
                                    "summary_text": hit.node.summary_text,
                                    "path_cost": hit.path_cost,
                                }
                                for hit in collected_hits
                            ]
                            if not collected_hits:
                                search.status = "filtered"
                                event.outcome = "BACKGROUND_SKIPPED"
                        if collected_hits:
                            with event.step("memory_commit"):
                                updated = await store.append_scratchpad(
                                    profile.bot_id,
                                    group_id,
                                    recall_items(
                                        profile.bot_id,
                                        group_id,
                                        collected_hits[:5],
                                        associative=True,
                                    ),
                                    profile.memory,
                                )
                                self._put_scratchpad(profile.bot_id, group_id, updated)

        return self._schedule_adaptive("l4c_association", profile, group_id, associate)

    def last_recall_trace(self, bot_id: str, group_id: int) -> dict[str, Any] | None:
        provider = self._adaptive_providers.get(bot_id)
        if provider is None or not hasattr(provider, "last_recall_trace"):
            return None
        return provider.last_recall_trace(bot_id, group_id)

    async def recall_on_demand(
        self,
        profile: BotProfile,
        group_id: int,
        trigger: NormalizedMessage,
        recent: Sequence[NormalizedMessage],
    ) -> WarmMemory:
        bot_id = profile.bot_id
        key = (bot_id, group_id)
        adaptive = self._adaptive_providers.get(bot_id)
        if (
            not self._adaptive_allowed(profile, group_id)
            or not profile.memory.on_demand_recall_enabled
            or adaptive is None
            or (trigger.bot_id, trigger.group_id) != key
            or (state := self._state(key)) is None
        ):
            return self.get_warm_memory(bot_id, group_id, recent_messages=recent)
        self._memory_configs[bot_id] = profile.memory
        generation = state.generation
        scoped_messages = [msg for msg in recent if (msg.bot_id, msg.group_id) == key]
        if not any(msg.last_msg_id == trigger.last_msg_id for msg in scoped_messages):
            scoped_messages.append(trigger)
        active_users = list(current_speaker_names([trigger, *reversed(scoped_messages)]))
        try:
            async with (
                asyncio.timeout(profile.memory.on_demand_timeout_seconds),
                self._scratchpad_lock(bot_id, group_id),
            ):
                if self._groups.get(key) is state and state.generation == generation:
                    recalled = await adaptive.recall(
                        bot_id, group_id, active_users, scoped_messages, trigger_message=trigger
                    )
                    if self._groups.get(key) is state:
                        self._put_recalled(profile, group_id, recalled, state, generation)
        except Exception as exc:  # noqa: BLE001 - The reply can proceed with cached memory.
            _log.warning(
                "memory_on_demand_recall_failed",
                bot_id=bot_id,
                group_id=group_id,
                error_type=type(exc).__name__,
            )
            return self.get_warm_memory(bot_id, group_id, recent_messages=recent)
        return self.get_warm_memory(bot_id, group_id, recent_messages=scoped_messages)

    async def recall_deep(
        self,
        profile: BotProfile,
        group_id: int,
        query: str,
        recent: Sequence[NormalizedMessage],
    ) -> list[MemoryScratchpadItem]:
        store = self._adaptive_store
        provider = self._adaptive_providers.get(profile.bot_id)
        if (
            store is None
            or provider is None
            or not self._adaptive_allowed(profile, group_id)
            or not query.strip()
        ):
            return []
        messages = [
            msg for msg in recent if (msg.bot_id, msg.group_id) == (profile.bot_id, group_id)
        ]
        names = current_speaker_names(messages)
        self._memory_configs[profile.bot_id] = profile.memory
        query = query[:256]
        async with self._scratchpad_lock(profile.bot_id, group_id):
            hits = await provider.recall_memory_tree(
                profile.bot_id,
                group_id,
                list(names),
                messages,
                deep_recall=True,
                query=query,
            )
            only_coarse_topics = bool(hits) and all(hit.node.node_type == "topic" for hit in hits)
            model_key = profile.association_model_key or profile.worker_model_key
            expanded_queries: list[str] = []
            if (not hits or only_coarse_topics) and self._llm is not None and model_key:
                try:
                    async with asyncio.timeout(profile.memory.associative_timeout_seconds):
                        nodes, _ = await store.load_memory_tree(profile.bot_id, "group", group_id)
                        payload: dict[str, Any] = {
                            "query": query,
                            "topics": _topic_directory(nodes),
                        }
                        if only_coarse_topics:
                            payload["hop1_topics"] = [
                                {
                                    "title": hit.node.title,
                                    "summary": hit.node.summary_text[:120],
                                }
                                for hit in hits[:3]
                            ]
                        result = await self._worker_json(
                            profile,
                            f"{group_id}:deep_recall",
                            "参考主题目录，将查询改写成最多三个同义检索词或匹配的主题名。"
                            '仅输出 {"queries":["检索词"]}。',
                            payload,
                            system_rules=profile.system_rules.l4c,
                            model_key=model_key,
                            max_tokens=240,
                        )
                        expanded_queries = _strings(result.get("queries"), 3, 80) if result else []
                        if expanded_queries:
                            second_hits = await provider.recall_memory_tree(
                                profile.bot_id,
                                group_id,
                                list(names),
                                messages,
                                deep_recall=True,
                                query=" ".join(expanded_queries),
                            )
                            if second_hits:
                                seen_ids = {hit.node.id for hit in hits if hit.node.id is not None}
                                merged = list(hits)
                                for hit in second_hits:
                                    if hit.node.id is not None and hit.node.id not in seen_ids:
                                        seen_ids.add(hit.node.id)
                                        merged.append(hit)
                                hits = merged if only_coarse_topics else second_hits
                except Exception as exc:  # noqa: BLE001 - Expansion is a best-effort fallback.
                    _log.warning(
                        "memory_deep_expansion_failed",
                        bot_id=profile.bot_id,
                        group_id=group_id,
                        error_type=type(exc).__name__,
                    )
            if hits:
                updated = await store.append_scratchpad(
                    profile.bot_id,
                    group_id,
                    recall_items(profile.bot_id, group_id, hits),
                    profile.memory,
                )
                self._put_scratchpad(profile.bot_id, group_id, updated)
                source_ids = {hit.node.id for hit in hits}
                return render_scratchpad(
                    [item for item in updated if item.source_node_id in source_ids],
                    messages,
                    profile.memory,
                )

            # Tier-3 fallback: search verbatim persisted group_messages archive when tree misses.
            if hasattr(store, "search_group_messages"):
                archive_terms = _keywords((query, *expanded_queries), 12)
                active_ids = [
                    msg_id for msg in messages for msg_id in (msg.msg_id, msg.last_msg_id)
                ]
                try:
                    archived = await store.search_group_messages(
                        profile.bot_id,
                        group_id,
                        archive_terms,
                        exclude_msg_ids=active_ids,
                        limit=3,
                    )
                except (AttributeError, NotImplementedError, Exception):  # noqa: BLE001
                    archived = []
                if archived:
                    archive_items = [
                        MemoryScratchpadItem(
                            bot_id=profile.bot_id,
                            scope_group_id=group_id,
                            origin="m2_recalled",
                            source_msg_ids=[msg.last_msg_id],
                            entity_qqs=[] if msg.is_bot else [msg.sender_qq],
                            summary_text=(
                                f"[历史原话 {msg.created_at:%m-%d %H:%M}] "
                                f"{'我' if msg.is_bot else msg.sender_alias}: {msg.content[:140]}"
                            ),
                            cue_terms=archive_terms[:6],
                        )
                        for msg in archived
                    ]
                    updated = await store.append_scratchpad(
                        profile.bot_id,
                        group_id,
                        archive_items,
                        profile.memory,
                    )
                    self._put_scratchpad(profile.bot_id, group_id, updated)
                    matched_ids = {msg.last_msg_id for msg in archived}
                    return render_scratchpad(
                        [
                            item
                            for item in updated
                            if item.origin == "m2_recalled"
                            and matched_ids.intersection(item.source_msg_ids)
                        ],
                        messages,
                        profile.memory,
                    )
            return []

    def start_adaptive_jobs(self, profile: BotProfile) -> None:
        if not self._adaptive_allowed(profile):
            return
        self._memory_configs[profile.bot_id] = profile.memory
        if (
            self._llm is None
            or not profile.attribution_model_key
            or profile.bot_id in self._attribution_tasks
        ):
            return
        event = self._attribution_events.setdefault(profile.bot_id, asyncio.Event())
        self._attribution_tasks[profile.bot_id] = asyncio.create_task(
            self._attribution_loop(profile, event)
        )

    def schedule_attribution(
        self,
        profile: BotProfile,
        group_id: int,
        reply_msg_id: str,
        reply_text: str,
        working_memory: WarmMemory | Sequence[MemoryScratchpadItem],
    ) -> asyncio.Task[None] | None:
        items = (
            working_memory.scratchpad if isinstance(working_memory, WarmMemory) else working_memory
        )
        node_ids = {
            item.source_node_id
            for item in items
            if (item.bot_id, item.scope_group_id) == (profile.bot_id, group_id)
            and item.origin in {"m2_recalled", "l4c_assoc"}
            and item.source_node_id is not None
        }
        if not node_ids or not reply_msg_id or not profile.attribution_model_key:
            return None

        async def record(store: PgStore) -> None:
            event = PipelineEvent(
                self._trace_store,
                profile.bot_id,
                group_id,
                "l4b",
                "L4-b 登记待评估的回复",
                source_msg_id=reply_msg_id,
            )
            with event.run(), event.step("memory_register", records=len(node_ids)):
                await store.save_memory_attributions(
                    [
                        MemoryAttributionRecord(
                            bot_id=profile.bot_id,
                            group_id=group_id,
                            source_node_id=node_id,
                            reply_msg_id=reply_msg_id,
                            reply_text=reply_text[:800],
                        )
                        for node_id in sorted(node_ids)
                    ],
                    strict_group=profile.memory.isolation_mode == "strict_group",
                )
            self.start_adaptive_jobs(profile)
            if (wake := self._attribution_events.get(profile.bot_id)) is not None:
                wake.set()

        return self._schedule_adaptive("l4b_register", profile, group_id, record)

    async def _attribution_loop(self, profile: BotProfile, event: asyncio.Event) -> None:
        while not self._closed:
            event.clear()
            await _run_job(
                "l4b_attribution", self.evaluate_attributions(profile), (profile.bot_id, 0)
            )
            try:
                await asyncio.wait_for(
                    event.wait(), timeout=profile.memory.attribution_poll_seconds
                )
            except TimeoutError:
                continue

    async def evaluate_attributions(
        self, profile: BotProfile, *, at: datetime | None = None
    ) -> None:
        store = self._adaptive_store
        model_key = profile.attribution_model_key
        if store is None or not model_key or not self._adaptive_allowed(profile):
            return
        pending = await store.load_ready_attributions(
            profile.bot_id,
            at or datetime.now(UTC),
            profile.allowed_groups,
            strict_group=profile.memory.isolation_mode == "strict_group",
        )
        if not pending:
            return
        grouped: dict[int, list[MemoryAttributionRecord]] = {}
        for item in pending:
            grouped.setdefault(item.group_id, []).append(item)
        for group_id, records in grouped.items():
            event = PipelineEvent(
                self._trace_store,
                profile.bot_id,
                group_id,
                "l4b",
                "L4-b 延迟效用评估",
                source_msg_id=records[0].reply_msg_id if len(records) == 1 else "",
            )
            with event.run():
                with event.step("memory_load", records=len(records)) as load:
                    evidence: dict[str, list[dict[str, Any]]] = {}
                    cases: list[dict[str, Any]] = []
                    for record in records:
                        if record.reply_msg_id not in evidence:
                            evidence[record.reply_msg_id] = _dialogue(
                                await store.load_attribution_replies(record)
                            )
                        cases.append(
                            {
                                "id": record.id,
                                "memory": await store.load_attribution_source(record),
                                "reply": record.reply_text,
                                "reactions": evidence[record.reply_msg_id],
                            }
                        )
                    load.detail["cases_preview"] = [
                        {
                            "id": case["id"],
                            "memory": case["memory"][:400],
                            "reply": case["reply"][:400],
                            "reactions_count": len(case["reactions"]),
                        }
                        for case in cases
                    ]
                with event.step("memory_model", model_slot=model_key, verdicts=[]) as inference:
                    decision = await self._worker_json(
                        profile,
                        f"{group_id}:l4b",
                        "评估每条记忆在这次回复中的作用。只输出 "
                        '{"verdicts":[{"id":1,"verdict":"used_positive|ignored|contradicted","reason":"依据"}]}。',
                        cases,
                        system_rules=profile.system_rules.l4b,
                        model_key=model_key,
                        max_tokens=900,
                    )
                    if not decision:
                        inference.status = "filtered"
                        event.outcome = "BACKGROUND_SKIPPED"
                        continue
                    verdicts = _rows(decision.get("verdicts"), len(records))
                    inference.detail["verdicts"] = [
                        {
                            "id": row.get("id"),
                            "verdict": row.get("verdict"),
                            "reason": str(row.get("reason", ""))[:240],
                        }
                        for row in verdicts
                    ]
                counts = {
                    verdict.value: 0
                    for verdict in MemoryAttributionVerdict
                    if verdict != MemoryAttributionVerdict.PENDING
                }
                with event.step("memory_commit", applied_counts=counts):
                    by_id = {item.id: item for item in records}
                    for row in verdicts:
                        attribution_id = _integer(row.get("id"))
                        attributed = by_id.get(attribution_id)
                        raw_verdict = row.get("verdict")
                        if not isinstance(raw_verdict, str):
                            continue
                        try:
                            verdict = MemoryAttributionVerdict(raw_verdict)
                        except ValueError:
                            continue
                        if (
                            attribution_id is None
                            or attributed is None
                            or verdict == MemoryAttributionVerdict.PENDING
                        ):
                            continue
                        saved = await store.decide_memory_attribution(
                            profile.bot_id,
                            attribution_id,
                            verdict,
                            str(row.get("reason", ""))[:240],
                        )
                        if saved:
                            counts[verdict.value] += 1
                        if saved and verdict == MemoryAttributionVerdict.CONTRADICTED:
                            self._cache.forget_memory_source(
                                profile.bot_id, attributed.source_node_id
                            )

    async def _worker_json(
        self,
        profile: BotProfile,
        session: str,
        instruction: str,
        data: object,
        *,
        system_rules: str,
        model_key: str | None,
        max_tokens: int,
    ) -> dict[str, Any] | None:
        if self._llm is None or not model_key:
            return None
        response = await self._llm.chat_completion(
            model_key,
            [
                ChatMessage(
                    role="system",
                    content="\n\n".join(
                        filter(None, (format_system_rules(system_rules), instruction))
                    ),
                ),
                ChatMessage(
                    role="user", content=json.dumps(data, ensure_ascii=False, allow_nan=False)
                ),
            ],
            session_id=f"{profile.bot_id}:{session}",
            max_tokens=max_tokens,
            response_format={"type": "json_object"},
        )
        return _parse_json_object(response.content[: max(16_384, max_tokens * 6)])

    async def run_dreaming(
        self,
        profile: BotProfile,
        contexts: Mapping[int, Sequence[NormalizedMessage]] | None = None,
        *,
        at: datetime | None = None,
    ) -> DreamingAuditRecord | None:
        store = self._adaptive_store
        mode = profile.memory.dreaming_mode
        if (
            mode == "off"
            or store is None
            or not profile.dreaming_model_key
            or not self._adaptive_allowed(profile)
        ):
            return None
        timezone = ZoneInfo(profile.schedule.timezone)
        now = at or datetime.now(UTC)
        day = now.astimezone(timezone).date()
        lock = self._dreaming_locks.setdefault(profile.bot_id, asyncio.Lock())
        async with lock:
            logged = await store.load_dreaming_logs(profile.bot_id, local_date=day, limit=5)
            if any(row.mode == mode for row in logged):
                return None
            event = PipelineEvent(
                self._trace_store,
                profile.bot_id,
                0,
                "l4d",
                f"L4-d {profile.memory.dreaming_hour_local:02d}:00 做梦整理",
            )
            with event.run():
                with event.step("dreaming_scan", mode=mode) as scan:
                    groups = set(
                        await store.list_live_memory_groups(profile.bot_id, profile.allowed_groups)
                    )
                    groups.update(contexts or {})
                    if profile.allowed_groups:
                        groups.intersection_update(profile.allowed_groups)
                    scan.detail["group_ids"] = [str(group_id) for group_id in sorted(groups)]
                    promotions: list[MemoryPromotion] = []
                    dropped_ids: list[tuple[int, int]] = []
                    compactions: list[TopicCompaction] = []
                    changes: list[dict[str, Any]] = []
                with event.step(
                    "dreaming_plan",
                    groups=len(groups),
                    group_ids=scan.detail["group_ids"],
                    model_slot=profile.dreaming_model_key,
                ) as plan:
                    for group_id in sorted(groups):
                        try:
                            await self._sweep_dreaming_messages(
                                store, profile, group_id, (contexts or {}).get(group_id, ()), now
                            )
                            scratchpad = await store.load_scratchpad(
                                profile.bot_id,
                                group_id,
                                strict_group=profile.memory.isolation_mode == "strict_group",
                            )
                            eligible = [
                                item
                                for item in scratchpad
                                if item.id is not None
                                and item.consolidated_at is None
                                and (item.corrected or item.origin in {"l4a_fact", "l2_note"})
                            ]
                            recalled = sum(
                                item.origin == "m2_recalled" and not item.corrected
                                for item in scratchpad
                            )
                            if recalled:
                                changes.append(
                                    {
                                        "action": "skip_recalled",
                                        "group_id": group_id,
                                        "count": recalled,
                                    }
                                )
                            nodes, edges = await store.load_memory_tree(
                                profile.bot_id, "group", group_id
                            )
                            group_promotions, drops = (
                                await _retry_dreaming_step(
                                    profile.bot_id,
                                    group_id,
                                    "plan_promotions",
                                    partial(
                                        self._plan_promotions,
                                        store,
                                        profile,
                                        group_id,
                                        eligible,
                                        now,
                                        nodes,
                                        edges,
                                    ),
                                )
                                if eligible
                                else ([], [])
                            )
                            promotions.extend(group_promotions)
                            dropped_ids.extend((group_id, item_id) for item_id in drops)
                            compactions.extend(
                                await self._plan_topic_compactions(
                                    profile, group_id, nodes, edges, group_promotions
                                )
                            )
                        except Exception as exc:  # noqa: BLE001 - Continue with other groups.
                            _log.warning(
                                "memory_dreaming_group_failed",
                                bot_id=profile.bot_id,
                                group_id=group_id,
                                error_type=type(exc).__name__,
                            )
                    root_impressions = (
                        await self._plan_user_root_impressions(store, profile, promotions)
                        if profile.memory.isolation_mode == "scoped_shared"
                        else {}
                    )
                    plan.detail.update(
                        promotions_count=len(promotions),
                        drops_count=len(dropped_ids),
                        compactions_count=len(compactions),
                        promotions_preview=[
                            {
                                "group_id": str(item.origin_group_id),
                                "topic": item.topic,
                                "summary_text": item.node.summary_text,
                                "scope_type": item.node.scope_type,
                            }
                            for item in promotions[:20]
                        ],
                    )
                with event.step("dreaming_commit", proposals=len(promotions), mode=mode) as commit:
                    draft = DreamingAuditRecord(
                        bot_id=profile.bot_id,
                        local_date=day,
                        mode=mode,
                        created_at=now,
                        changes=changes,
                    )
                    if dropped_ids or compactions or root_impressions:
                        record = await store.apply_dreaming(
                            draft,
                            promotions,
                            dropped_scratchpad_ids=dropped_ids,
                            topic_compactions=compactions,
                            user_root_impressions=root_impressions,
                        )
                    else:
                        record = await store.apply_dreaming(draft, promotions)
                    commit.detail["changes_preview"] = record.changes[:30] if record else []
                    if record is not None and mode == "active":
                        for change in record.changes:
                            if (node_id := _integer(change.get("superseded_node_id"))) is not None:
                                self._cache.forget_memory_source(profile.bot_id, node_id)
                            if change.get("action") == "compact_topic":
                                for node_id in change["compacted_leaf_ids"]:
                                    self._cache.forget_memory_source(
                                        profile.bot_id, node_id, superseded=False
                                    )
                        touched_groups = {p.origin_group_id for p in promotions}
                        touched_groups.update(group_id for group_id, _ in dropped_ids)
                        for group_id in sorted(touched_groups):
                            async with self._scratchpad_lock(profile.bot_id, group_id):
                                updated = await store.append_scratchpad(
                                    profile.bot_id, group_id, [], profile.memory
                                )
                                self._put_scratchpad(profile.bot_id, group_id, updated)
                        await store.prune_expired_scratchpad(profile.bot_id)
                    return record

    async def _sweep_dreaming_messages(
        self,
        store: PgStore,
        profile: BotProfile,
        group_id: int,
        context: Sequence[NormalizedMessage],
        now: datetime,
    ) -> None:
        page_size = min(60, max(20, profile.compaction.epoch_trigger_messages))
        for page_index in range(_DREAMING_EXTRACTION_MAX_PAGES):
            page = await store.load_unextracted_messages_page(profile.bot_id, group_id, page_size)
            if not page and page_index == 0 and context:
                page, _ = await store.prepare_extraction(profile.bot_id, group_id, context)
            short = len(page) < page_size
            if not page or (
                short and now - max(msg.latest_at for msg in page) < timedelta(seconds=30)
            ):
                break
            progressed = await _retry_dreaming_step(
                profile.bot_id,
                group_id,
                "extract_epoch",
                partial(self.extract_epoch, profile, group_id, page),
            )
            if not progressed or short:
                break

    async def _plan_promotions(
        self,
        store: PgStore,
        profile: BotProfile,
        group_id: int,
        eligible: Sequence[MemoryScratchpadItem],
        now: datetime,
        nodes: Sequence[MemoryTreeNode],
        edges: Sequence[MemoryTreeEdge],
    ) -> tuple[list[MemoryPromotion], list[int]]:
        promotions: list[MemoryPromotion] = []
        drops: list[int] = []
        for start in range(0, len(eligible), _DREAMING_PROMOTION_BATCH_SIZE):
            batch_promotions, batch_drops = await self._plan_promotion_batch(
                store,
                profile,
                group_id,
                eligible[start : start + _DREAMING_PROMOTION_BATCH_SIZE],
                now,
                nodes,
                edges,
                promotions,
            )
            promotions.extend(batch_promotions)
            drops.extend(batch_drops)
        return promotions, drops

    async def _plan_promotion_batch(
        self,
        store: PgStore,
        profile: BotProfile,
        group_id: int,
        eligible: Sequence[MemoryScratchpadItem],
        now: datetime,
        nodes: Sequence[MemoryTreeNode],
        edges: Sequence[MemoryTreeEdge],
        planned: Sequence[MemoryPromotion],
    ) -> tuple[list[MemoryPromotion], list[int]]:
        strict_group = profile.memory.isolation_mode == "strict_group"
        planned_group = [p for p in planned if p.node.scope_type == "group"]
        planned_topics = {id(p.node): p.topic for p in planned_group}
        leaves = [
            node for node in nodes if node.node_type == "leaf" and node.status != "superseded"
        ]
        leaves.extend(p.node for p in planned_group)
        client = (
            self._embedding_clients.get(profile.bot_id)
            if profile.memory.dreaming_mode == "active"
            else None
        )
        fact_texts = [f"{item.summary_text} {' '.join(item.cue_terms)}" for item in eligible]
        fact_vectors = (
            await request_embeddings(client, fact_texts)
            if any(leaf.embedding_json for leaf in leaves)
            else None
        )
        conflicts = _rank_conflicts(leaves, eligible, fact_texts, fact_vectors)
        directory = [
            {
                "id": node.id,
                "title": node.title,
                "summary_text": node.summary_text[:120],
                "cue_terms": node.cue_terms[:10],
                "entity_qqs": node.entity_qqs,
                **(
                    {"planned_topic": planned_topics[id(node)]}
                    if id(node) in planned_topics
                    else {}
                ),
            }
            for node in conflicts
        ]
        active_leaf_ids = {
            leaf.id for leaf in leaves if leaf.id is not None and leaf.status != "folded_archive"
        }
        leaf_counts: dict[int, set[int]] = defaultdict(set)
        for edge in edges:
            if edge.edge_kind == "hierarchy" and edge.child_id in active_leaf_ids:
                leaf_counts[edge.parent_id].add(edge.child_id)
        topics = [
            node
            for node in nodes
            if node.id is not None and node.node_type == "topic" and node.status == "active"
        ]
        existing_topics: dict[str, _DreamingTopic] = {
            node.title.casefold(): {
                "title": node.title,
                "summary_text": node.summary_text[:120],
                "leaf_count": len(leaf_counts[node.id or 0]),
            }
            for node in topics
        }
        for promotion in planned_group:
            topic_info = existing_topics.setdefault(
                promotion.topic.casefold(),
                {"title": promotion.topic, "summary_text": "", "leaf_count": 0},
            )
            topic_info["leaf_count"] += 1
            if promotion.topic_summary:
                topic_info["summary_text"] = promotion.topic_summary[:120]
        evidence_ids = list(dict.fromkeys(mid for item in eligible for mid in item.source_msg_ids))
        raw_evidence = (
            await store.load_memory_evidence(profile.bot_id, group_id, evidence_ids)
            if evidence_ids
            else []
        )
        evidence_by_id: dict[str, NormalizedMessage] = {}
        for msg in raw_evidence:
            evidence_by_id[msg.msg_id] = msg
            evidence_by_id[msg.last_msg_id] = msg

        def _fact_payload(item: MemoryScratchpadItem) -> dict[str, Any]:
            data = item.model_dump(mode="json")
            seen_msgs: list[NormalizedMessage] = []
            seen_keys: set[str] = set()
            for mid in item.source_msg_ids:
                if (src := evidence_by_id.get(mid)) is not None and src.msg_id not in seen_keys:
                    seen_keys.add(src.msg_id)
                    seen_msgs.append(src)
            if seen_msgs:
                data["evidence"] = [
                    {
                        "id": src.last_msg_id,
                        "qq": src.sender_qq,
                        "text": src.content[:200],
                    }
                    for src in seen_msgs[:6]
                ]
            return data

        if strict_group:
            scope_rules = "所有事实与个人偏好只写入本群记忆树。"
            scope_fields = ""
        else:
            scope_rules = (
                "若某条事实的 evidence 中由本人（qq 在 entity_qqs 内）以第一人称表达了稳定、低敏的个人兴趣、饮食或日常偏好"
                "（不含群内事件、群名、他人信息或隐私），请务必归类为 scope_type='user'、privacy='low'、"
                "owner_user_qq=该人QQ、preference=原文中出现的偏好短词（如'手冲咖啡'）。"
            )
            scope_fields = '"scope_type":"group|user","owner_user_qq":null,"privacy":"group|low","preference":"",'
        result = await self._worker_json(
            profile,
            f"{group_id}:l4d",
            "将所有有信息量的群聊事件、日常经历和讨论按主题写入长期记忆，包括一次性已发生事件。"
            "群内事件、群名、群名片、其他人的资料、联系方式和敏感信息必须留在群树。"
            f"{scope_rules}"
            "每条事实给出 5–10 个检索词，涵盖原词、上位物品/活动类别与口语同义别称"
            "（如放映会补'观影/电影'，座位贴补'贴纸/占位/纸片'）。"
            "同一事件或事实的补充信息用 merge；只有明确纠正或取代同一事实时使用 supersede 并指定旧节点 ID。"
            "以相似方式发生的多次事件分别保留，记录各自的日期和细节。"
            "归入已有主题的事实必须沿用 existing_topics 中完全相同的主题标题。"
            "group_tree 中有 planned_topic 的条目是本轮已拟写入的事实，视作已有事实；其节点尚无 ID。"
            "可用 topic_summary 写一句概括该主题的整体印象，融合已有概括与本轮事实。"
            "drop_ids 仅用于与已有或本轮拟写入的事实语义完全重复且无增量信息的条目，"
            "或误提取的纯寒暄、表情、语气词和刷屏。明确纠正不得丢弃。"
            '仅输出 {"promotions":[{"item_id":12,'
            f"{scope_fields}"
            '"topic":"主题","summary_text":"语义合并后的事实",'
            '"topic_summary":"主题概括","cue_terms":["关键词"],"related_node_id":null,'
            '"update_mode":"merge"}],"drop_ids":[13]}。',
            {
                "facts": [_fact_payload(item) for item in eligible],
                "group_tree": directory,
                "existing_topics": list(existing_topics.values()),
            },
            system_rules=profile.system_rules.l4d,
            model_key=profile.dreaming_model_key,
            max_tokens=max(1600, len(eligible) * 240),
        )
        if result is None:
            return [], []
        items = {item.id: item for item in eligible}
        known_nodes = {node.id for node in conflicts if node.id is not None}
        known_titles = {key: entry["title"] for key, entry in existing_topics.items()}
        promotions = []
        handled = set()
        for row in _rows(result.get("promotions"), len(eligible)):
            item_id = _integer(row.get("item_id"))
            item = items.get(item_id)
            if item is None or item_id is None or item_id in handled:
                continue
            text = _bounded_text(row.get("summary_text"), 280)
            if not text:
                continue
            handled.add(item_id)
            requested_title = row["topic"].strip() if isinstance(row.get("topic"), str) else ""
            title = requested_title[:36] or "群聊事实"
            topic = known_titles.get(requested_title.casefold()) or known_titles.setdefault(
                title.casefold(), title
            )
            cue_terms = _strings(row.get("cue_terms"), 12, 32) or item.cue_terms[:12]
            related = _integer(row.get("related_node_id"))
            supersedes: int | None
            if item.corrected and item.source_node_id is not None:
                related = item.source_node_id
                supersedes = related
            elif related in known_nodes:
                supersedes = related if row.get("update_mode") == "supersede" else None
            else:
                related = None
                supersedes = None
            owner = _integer(row.get("owner_user_qq"))
            preference = _bounded_text(row.get("preference"), 28)
            if (
                not strict_group
                and row.get("scope_type") == "user"
                and row.get("privacy") == "low"
                and (
                    owner is not None
                    and owner in item.entity_qqs
                    and preference
                    and item.origin != "l2_note"
                    and (supersedes is None or (item.corrected and item.owner_user_qq == owner))
                )
            ):
                evidence = await store.load_memory_evidence(
                    profile.bot_id, group_id, item.source_msg_ids
                )
                if _is_personal_preference(owner, preference, evidence):
                    node = MemoryTreeNode(
                        bot_id=profile.bot_id,
                        scope_type="user",
                        owner_user_qq=owner,
                        node_type="leaf",
                        title=f"兴趣偏好：{preference}",
                        summary_text=f"喜欢{preference}",
                        cue_terms=[preference.casefold()],
                        entity_qqs=[owner],
                        created_at=now,
                        updated_at=now,
                    )
                    promotions.append(
                        MemoryPromotion(
                            item_id, group_id, node, "兴趣偏好", supersedes_node_id=supersedes
                        )
                    )
                    continue
            node = MemoryTreeNode(
                bot_id=profile.bot_id,
                scope_type="group",
                scope_group_id=group_id,
                node_type="leaf",
                title=text[:48],
                summary_text=text,
                cue_terms=cue_terms,
                entity_qqs=item.entity_qqs,
                source_msg_ids=item.source_msg_ids,
                created_at=now,
                updated_at=now,
            )
            promotions.append(
                MemoryPromotion(
                    item_id,
                    group_id,
                    node,
                    topic,
                    related,
                    supersedes,
                    topic_summary=_bounded_text(row.get("topic_summary"), 180),
                )
            )
        vectors = await request_embeddings(
            client,
            [f"{p.topic} {p.node.summary_text} {' '.join(p.node.cue_terms)}" for p in promotions]
            + [f"{p.topic} {p.topic_summary}" for p in promotions if p.topic_summary],
        )
        if vectors is not None:
            topic_vectors = iter(vectors[len(promotions) :])
            for index, promotion in enumerate(promotions):
                promotion.node.embedding_json = vectors[index]
                if promotion.topic_summary:
                    promotions[index] = replace(promotion, topic_embedding=next(topic_vectors))
        dropped = [
            item_id
            for item_id in _integer_list(result.get("drop_ids"), len(eligible))
            if (item := items.get(item_id)) is not None
            and not item.corrected
            and item_id not in handled
        ]
        return promotions, dropped

    async def _plan_topic_compactions(
        self,
        profile: BotProfile,
        group_id: int,
        nodes: Sequence[MemoryTreeNode],
        edges: Sequence[MemoryTreeEdge],
        promotions: Sequence[MemoryPromotion],
    ) -> list[TopicCompaction]:
        parents: dict[int, set[int]] = defaultdict(set)
        shortcuts = set()
        for edge in edges:
            if edge.edge_kind == "hierarchy":
                parents[edge.child_id].add(edge.parent_id)
            else:
                shortcuts.add(edge.child_id)
        children: dict[int, list[MemoryTreeNode]] = defaultdict(list)
        for leaf in nodes:
            if leaf.node_type == "leaf" and leaf.status == "active" and leaf.id not in shortcuts:
                for parent in parents.get(leaf.id or 0, ()):
                    children[parent].append(leaf)
        touched = {
            node_id
            for p in promotions
            for node_id in (p.related_node_id, p.supersedes_node_id)
            if node_id is not None and p.node.scope_type == "group"
        }
        promoted_texts = {p.node.summary_text for p in promotions if p.node.scope_type == "group"}
        promoted_summaries = {
            p.topic: p.topic_summary
            for p in promotions
            if p.node.scope_type == "group" and p.topic_summary
        }
        plans = []
        for topic in nodes:
            if topic.id is None or topic.node_type != "topic" or topic.status != "active":
                continue
            leaves = children[topic.id]
            if len(leaves) <= MAX_ACTIVE_LEAVES_PER_TOPIC:
                continue
            ranked = sorted(
                leaves,
                key=lambda leaf: (
                    leaf.utility_score,
                    leaf.last_used_at or leaf.created_at,
                    leaf.id or 0,
                ),
                reverse=True,
            )
            overflow = [
                leaf
                for leaf in reversed(ranked[MIN_RETAINED_LEAVES_PER_TOPIC:])
                if leaf.id is not None
                and parents[leaf.id] == {topic.id}
                and leaf.id not in touched
                and leaf.summary_text not in promoted_texts
            ][:_DREAMING_COMPACTION_BATCH_SIZE]
            if len(overflow) < COMPACT_BATCH_MIN:
                continue
            try:
                result = await _retry_dreaming_step(
                    profile.bot_id,
                    group_id,
                    "compact_topic",
                    partial(
                        self._worker_json,
                        profile,
                        f"{group_id}:l4d:compact:{topic.id}",
                        "将较旧的同主题记忆合并成一条简明的历史概要，保留关键事件和仍有用的决定，"
                        "区分旧信息与当前安排，不添加新事实。topic_summary 写一句主题整体印象，"
                        "可结合原有的主题概括。仅输出 "
                        '{"summary_text":"历史概要","cue_terms":["关键词"],"topic_summary":"主题概括"}。',
                        {
                            "topic": topic.title,
                            "topic_summary": promoted_summaries.get(
                                topic.title, topic.summary_text
                            ),
                            "leaves": [leaf.summary_text for leaf in overflow],
                        },
                        system_rules=profile.system_rules.l4d,
                        model_key=profile.dreaming_model_key,
                        max_tokens=600,
                    ),
                )
            except Exception as exc:  # noqa: BLE001 - Leave this topic intact and continue.
                _log.warning(
                    "memory_dreaming_compaction_failed",
                    bot_id=profile.bot_id,
                    group_id=group_id,
                    topic_id=topic.id,
                    error_type=type(exc).__name__,
                )
                continue
            result = result or {}
            summary = _bounded_text(result.get("summary_text"), 240)
            if not summary:
                continue
            cue_terms = _strings(result.get("cue_terms"), 12, 32)
            topic_summary = _bounded_text(result.get("topic_summary"), 180)
            vectors = await request_embeddings(
                self._embedding_clients.get(profile.bot_id)
                if profile.memory.dreaming_mode == "active"
                else None,
                [f"{topic.title} {summary} {' '.join(cue_terms)}"]
                + ([f"{topic.title} {topic_summary}"] if topic_summary else []),
            )
            plans.append(
                TopicCompaction(
                    group_id=group_id,
                    topic_id=topic.id,
                    leaves=overflow,
                    summary_text=summary,
                    cue_terms=cue_terms,
                    embedding=vectors[0] if vectors else None,
                    topic_summary=topic_summary,
                    topic_embedding=vectors[1] if vectors and topic_summary else None,
                )
            )
        return plans

    async def _plan_user_root_impressions(
        self, store: PgStore, profile: BotProfile, promotions: Sequence[MemoryPromotion]
    ) -> dict[int, str]:
        by_owner: dict[int, list[MemoryPromotion]] = defaultdict(list)
        for promotion in promotions:
            if promotion.node.scope_type == "user" and promotion.node.owner_user_qq is not None:
                by_owner[promotion.node.owner_user_qq].append(promotion)
        impressions = {}
        for qq, updates in by_owner.items():
            replaced = {p.supersedes_node_id for p in updates if p.supersedes_node_id is not None}
            summaries = [p.node.summary_text for p in updates]
            result = None
            try:
                nodes, _ = await store.load_memory_tree(profile.bot_id, "user", qq)
                summaries.extend(
                    node.summary_text
                    for node in sorted(nodes, key=lambda node: node.updated_at, reverse=True)
                    if node.bot_id == profile.bot_id
                    and node.scope_type == "user"
                    and node.owner_user_qq == qq
                    and node.node_type == "leaf"
                    and node.status in {"active", "hot_shortcut"}
                    and node.id not in replaced
                )
                summaries = list(dict.fromkeys(text.strip() for text in summaries if text.strip()))
                result = await self._worker_json(
                    profile,
                    f"user_{qq}:l4d_impression",
                    "仅根据这些已经确认的个人偏好，写一到两句自然的整体印象，最多 180 字。"
                    "不要添加推测、姓名、群名、群内事件或其他个人信息。"
                    '仅输出 {"summary_text":"整体印象"}。',
                    {"user_leaves": summaries},
                    system_rules=profile.system_rules.l4d,
                    model_key=profile.dreaming_model_key,
                    max_tokens=400,
                )
            except Exception as exc:  # noqa: BLE001 - Use the available personal evidence.
                _log.warning(
                    "memory_dreaming_user_impression_failed",
                    bot_id=profile.bot_id,
                    owner_user_qq=qq,
                    error_type=type(exc).__name__,
                )
            text = _bounded_text((result or {}).get("summary_text"), 180)
            if not text:
                text = "；".join(summaries)[:179].rstrip("；。 ") + "。"
            impressions[qq] = text
        return impressions

    async def shutdown(self) -> None:
        self._closed = True
        tasks = [state.task for state in self._groups.values() if state.task is not None]
        tasks.extend(self._adaptive_tasks)
        tasks.extend(self._attribution_tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # A task cancelled before its first turn never enters its finally block.
        self._groups.clear()
        self._manual_compactions.clear()
        self._adaptive_tasks.clear()
        self._attribution_tasks.clear()
        self._attribution_events.clear()


def _recent_summaries(summaries: Sequence[ContextSummary], limit: int) -> list[ContextSummary]:
    if limit <= 0:
        return []
    unique = {summary.covered_until_msg_id: summary for summary in summaries}
    return sorted(
        unique.values(), key=lambda summary: (summary.covered_until_at, summary.created_at)
    )[-limit:]


def _topic_directory(nodes: Sequence[MemoryTreeNode]) -> str:
    entries = []
    for node in reversed(nodes):
        if node.node_type == "topic" and node.status != "superseded":
            detail = node.summary_text.strip()
            cues = "、".join(node.cue_terms[:6])
            if detail and cues:
                entries.append(f"{node.title}（{detail}；关键词：{cues}）")
            elif detail:
                entries.append(f"{node.title}（{detail}）")
            elif cues:
                entries.append(f"{node.title}（关键词：{cues}）")
            else:
                entries.append(node.title)
    return clip_to_tokens("\n".join(entries), 400)


def _rank_conflicts(
    leaves: Sequence[MemoryTreeNode],
    facts: Sequence[MemoryScratchpadItem],
    texts: Sequence[str],
    vectors: Sequence[list[float]] | None,
) -> list[MemoryTreeNode]:
    terms = [_keywords((text,), 24) for text in texts]
    entities = [set(item.entity_qqs) for item in facts]
    corrections = {item.source_node_id for item in facts if item.corrected}
    lexical_index = LexicalIndex.build(
        [
            IndexedNodeInput(
                doc_id=doc_idx,
                title=leaf.title,
                summary_text=leaf.summary_text,
                cue_terms=leaf.cue_terms,
            )
            for doc_idx, leaf in enumerate(leaves)
        ]
    )

    prepared_queries = [
        lexical_index.prepare_query(keywords, query_text=texts[index])
        for index, keywords in enumerate(terms)
    ]

    def score(pair: tuple[int, MemoryTreeNode]) -> tuple[bool, float, datetime, int]:
        doc_idx, node = pair
        relevance = []
        for index, prepared in enumerate(prepared_queries):
            lexical = lexical_index.score_prepared(doc_idx, *prepared)
            dense = (
                cosine_similarity(vectors[index], node.embedding_json)
                if vectors is not None and node.embedding_json
                else 0.0
            )
            relevance.append(
                max(lexical, dense) + 0.1 * bool(entities[index].intersection(node.entity_qqs))
            )
        return node.id in corrections, max(relevance, default=0.0), node.updated_at, node.id or 0

    ranked = sorted(enumerate(leaves), key=score, reverse=True)[:24]
    return [node for _, node in ranked]


async def _retry_dreaming_step[Result](
    bot_id: str, group_id: int, step: str, operation: Callable[[], Awaitable[Result]]
) -> Result:
    for attempt, delay in enumerate(_DREAMING_BACKOFF_SECONDS, 1):
        try:
            return await operation()
        except Exception as exc:  # noqa: BLE001 - Retry this group's work only.
            _log.warning(
                "memory_dreaming_step_retry",
                bot_id=bot_id,
                group_id=group_id,
                step=step,
                attempt=attempt,
                error_type=type(exc).__name__,
            )
            await asyncio.sleep(delay)
    return await operation()


def _parse_json_object(content: str) -> dict[str, Any]:
    decoder = json.JSONDecoder()
    first_object: dict[str, Any] | None = None
    index = 0
    while (start := content.find("{", index)) != -1:
        try:
            data, _ = decoder.raw_decode(content, start)
        except ValueError:
            index = start + 1
            continue
        if isinstance(data, dict):
            if "impressions" in data or "notes" in data:
                return data
            if first_object is None:
                first_object = data
        index = start + 1
    if first_object is not None:
        return first_object
    raise ValueError("Expected a JSON object from memory extraction")


def _rows(value: object, limit: int) -> list[dict[str, Any]]:
    return (
        [row for row in value[:limit] if isinstance(row, dict)] if isinstance(value, list) else []
    )


def _integer(value: object) -> int | None:
    if type(value) is int and 0 < value < 2**63:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 19:
        parsed = int(value)
        return parsed if 0 < parsed < 2**63 else None
    return None


def _integer_list(value: object, limit: int) -> list[int]:
    if not isinstance(value, list):
        return []
    return list(
        dict.fromkeys(number for item in value[:limit] if (number := _integer(item)) is not None)
    )


def _bounded_text(value: object, limit: int) -> str:
    return value.strip()[:limit] if isinstance(value, str) else ""


def _strings(value: object, limit: int, width: int) -> list[str]:
    if not isinstance(value, list):
        return []
    return list(
        dict.fromkeys(text for item in value[:limit] if (text := _bounded_text(item, width)))
    )


def _dialogue(
    messages: Sequence[NormalizedMessage], *, timezone: ZoneInfo | None = None, max_chars: int = 240
) -> list[dict[str, Any]]:
    return [
        {
            "id": msg.last_msg_id,
            "speaker": msg.sender_alias,
            "qq": msg.sender_qq,
            "is_bot": msg.is_bot,
            "time": msg.latest_at.astimezone(timezone or UTC).strftime("%m-%d %H:%M"),
            "text": msg.content[:max_chars],
        }
        for msg in messages
    ]


def _extracted_facts(
    bot_id: str,
    group_id: int,
    messages: Sequence[NormalizedMessage],
    working: Sequence[MemoryScratchpadItem],
    raw: object,
    max_items: int,
) -> list[MemoryScratchpadItem]:
    message_ids = {mid for msg in messages for mid in (msg.msg_id, msg.last_msg_id)}
    users = {msg.sender_qq for msg in messages if not (msg.is_bot or msg.is_peer_bot)}
    prior = {item.source_node_id: item for item in working if item.source_node_id is not None}
    results = []
    for row in _rows(raw, max_items):
        text = _bounded_text(row.get("summary_text"), 400)
        source_ids = [
            mid for mid in _strings(row.get("source_msg_ids"), 30, 64) if mid in message_ids
        ]
        if not text or not source_ids:
            continue
        corrected_id = _integer(row.get("corrected_source_node_id"))
        original = prior.get(corrected_id) if corrected_id is not None else None
        results.append(
            MemoryScratchpadItem(
                bot_id=bot_id,
                scope_group_id=group_id,
                origin="l4a_fact",
                summary_text=text,
                source_msg_ids=source_ids,
                cue_terms=_strings(row.get("cue_terms"), 12, 32),
                entity_qqs=[qq for qq in _integer_list(row.get("entity_qqs"), 12) if qq in users],
                source_node_id=original.source_node_id if original is not None else None,
                owner_user_qq=original.owner_user_qq if original is not None else None,
                corrected=original is not None,
            )
        )
    return results


_SELF_PREFERENCE = re.compile(
    r"(?:(?:我(?:本人|自己|个人)?|(?<![他她你])(?:本人|自己))"
    r"(?:一直|从小|平常|平时|周末|通常|每天|经常|现在|最近|其实|真的|特别|比较|非常|挺|超|蛮|有点|还|也|总|最|很|更|就)*"
    r"(?:喜欢|爱|偏爱|偏好|习惯|常喝|常玩|常看|迷上|(?:是|算是)(?:个|一名)?[^，。！？；]{0,16}(?:死忠|控|党)))"
    r"|\bi(?:['’]m|\s+am)?(?:\s+(?:really|especially|usually|often|always|personally|quite))*"
    r"\s+(?:prefer|like|love|enjoy|into)\b"
    r"|\bmy\s+(?:personal\s+)?(?:favou?rite|preference|habit)\b",
    re.IGNORECASE,
)
_CONTINUATION_PREFERENCE = re.compile(
    r"^(?:尤其|特别|更|最|还|也|比如|例如)(?:比较|非常|挺|超|很|最|更)?(?:喜欢|爱|偏爱|偏好|常喝|常玩|常看)",
    re.IGNORECASE,
)
_THIRD_PARTY_SUBJECT = re.compile(
    r"(?:^|[，,；;\s])(?:[他她它]|别人|朋友|同事|群友|对方|\b(?:he|she|they)\b)",
    re.IGNORECASE,
)
_PREFERENCE_SENTENCE = re.compile(r"[。！？?\n]")
_PREFERENCE_CLAUSE = re.compile(r"[，,;；]")
_REPORTED_PREFERENCE = re.compile(
    r"听说|转述|[他她]说|\b(?:he|she|they|someone|my friend)\s+(?:said|says|likes?|loves?|enjoys?|prefers?)\b",
    re.IGNORECASE,
)
_PRIVATE_PREFERENCE = re.compile(
    r"群|昵称|名片|地址|账号|电话|口令|病|医院|政治|宗教|secret|password|address|phone|group|[0-9]{7,}",
    re.IGNORECASE,
)


def _is_personal_preference(
    owner: int,
    preference: str,
    evidence: Sequence[NormalizedMessage],
) -> bool:
    preference = preference.strip().casefold()
    if not re.fullmatch(r"[\w\-、，, ]{1,28}", preference) or _PRIVATE_PREFERENCE.search(
        preference
    ):
        return False
    tokens = [
        tok.strip() for tok in re.split(r"[、，,\s]+", preference) if len(tok.strip()) >= 2
    ] or [preference]
    for msg in evidence:
        if msg.sender_qq != owner or msg.is_bot or msg.is_peer_bot:
            continue
        for sentence in _PREFERENCE_SENTENCE.split(msg.content):
            if _REPORTED_PREFERENCE.search(sentence) is not None:
                continue
            owned_clauses: list[str] = []
            in_self = False
            for raw_clause in _PREFERENCE_CLAUSE.split(sentence):
                clause = raw_clause.strip()
                if not clause:
                    continue
                if _SELF_PREFERENCE.search(clause) is not None and (
                    _PRIVATE_PREFERENCE.search(clause) is None
                ):
                    in_self = True
                    owned_clauses.append(clause)
                elif (
                    in_self
                    and _THIRD_PARTY_SUBJECT.search(clause) is None
                    and _PRIVATE_PREFERENCE.search(clause) is None
                    and _CONTINUATION_PREFERENCE.search(clause) is not None
                ):
                    owned_clauses.append(clause)
                else:
                    in_self = False
            combined = "，".join(owned_clauses).casefold()
            if owned_clauses and all(tok in combined for tok in tokens):
                return True
    return False


async def _run_job(name: str, operation: Awaitable[None], key: _GroupKey) -> None:
    try:
        await operation
    except Exception as exc:  # noqa: BLE001 - Other group jobs must continue after a failure.
        _log.warning(
            "memory_worker_job_failed",
            job=name,
            bot_id=key[0],
            group_id=key[1],
            error_type=type(exc).__name__,
        )
