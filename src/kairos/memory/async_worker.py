"""Refresh the hot context and write derived memory outside the chat path."""

import asyncio
import json
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from typing import Any

import structlog

from kairos.config import BotProfile
from kairos.memory.provider import extract_keywords
from kairos.models import (
    ChatMessage,
    CompactionOutcome,
    ContextSummary,
    MemoryNote,
    NormalizedMessage,
    UserImpression,
    WarmMemory,
    WorkspaceFileEntry,
)
from kairos.protocols import (
    ContextCompactor,
    InspirationStore,
    LLMClient,
    MemoryProvider,
    MemoryStore,
    SummaryStore,
)

_log = structlog.get_logger()
type _GroupKey = tuple[str, int]


class HotContextCache:
    def __init__(self, max_groups: int = 64) -> None:
        if max_groups < 1:
            raise ValueError("max_groups must be positive")
        self._max_groups = max_groups
        self._entries: OrderedDict[_GroupKey, WarmMemory] = OrderedDict()

    def get_warm_memory(self, bot_id: str, group_id: int) -> WarmMemory:
        key = (bot_id, group_id)
        memory = self._entries.get(key)
        if memory is None:
            return WarmMemory()
        self._entries.move_to_end(key)
        return memory

    def put(self, bot_id: str, group_id: int, memory: WarmMemory) -> None:
        key = (bot_id, group_id)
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

    def forget_inspiration(self, bot_id: str, inspiration_id: int) -> None:
        for (owner, group_id), memory in self._entries.items():
            if owner == bot_id and any(item.id == inspiration_id for item in memory.inspirations):
                self._entries[(owner, group_id)] = memory.model_copy(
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
    reset_at: datetime | None = None
    generation: int = 0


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
        on_context_reset: Callable[[str, int, Sequence[NormalizedMessage]], ContextSummary | None]
        | None = None,
    ) -> None:
        self._provider = provider
        self._memory_store = memory_store
        self._summary_store = summary_store
        self._compactor = compactor
        self._llm = llm
        self._cache = HotContextCache(max_groups)
        self._max_groups = max_groups
        self._groups: OrderedDict[_GroupKey, _GroupWork] = OrderedDict()
        self._closed = False
        self._on_context_reset = on_context_reset
        self._inspiration_store = inspiration_store
        self._workspace_files: OrderedDict[str, list[WorkspaceFileEntry]] = OrderedDict()
        self._inspiration_revision = 0
        self._write_lock = asyncio.Lock()
        self._manual_compactions: dict[_GroupKey, object] = {}

    def get_warm_memory(self, bot_id: str, group_id: int) -> WarmMemory:
        current = self._cache.get_warm_memory(bot_id, group_id)
        files = self._workspace_files.get(bot_id)
        if not current.inspirations and not files:
            return current
        now = datetime.now(UTC)
        return current.model_copy(
            update={
                "inspirations": [item for item in current.inspirations if item.expires_at > now],
                "workspace_files": files or [],
            }
        )

    def seed_workspace_files(self, bot_id: str, files: Sequence[WorkspaceFileEntry]) -> None:
        summary: list[WorkspaceFileEntry] = []
        recent = sorted(files, key=lambda item: item.created_at, reverse=True)
        for category in ("artworks", "stickers"):
            summary.extend([item for item in recent if item.category == category][:6])
        self._workspace_files[bot_id] = summary
        self._workspace_files.move_to_end(bot_id)
        if len(self._workspace_files) > self._max_groups:
            self._workspace_files.popitem(last=False)

    def forget_inspiration(self, bot_id: str, inspiration_id: int) -> None:
        self._inspiration_revision += 1
        self._cache.forget_inspiration(bot_id, inspiration_id)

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
        state = self._state((profile.bot_id, group_id))
        if state is None or state.last_msg_id == messages[-1].last_msg_id:
            return
        arrivals = self._new_arrivals(messages, state.last_msg_id)
        state.last_msg_id = messages[-1].last_msg_id
        state.warm_arrivals += arrivals
        state.note_arrivals += arrivals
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
            and self._provider is not None
            and state.warm_arrivals >= profile.memory.warm_trigger_messages
        )

    def _notes_due(self, profile: BotProfile, state: _GroupWork) -> bool:
        return (
            profile.memory.enabled
            and self._llm is not None
            and self._memory_store is not None
            and profile.worker_model_key is not None
            and state.note_arrivals >= profile.memory.note_extract_interval_messages
        )

    def _compaction_due(self, profile: BotProfile, messages: Sequence[NormalizedMessage]) -> bool:
        return (
            profile.compaction.enabled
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
        if profile.memory.enabled and self._provider is not None:
            active_users = list(
                dict.fromkeys(
                    message.sender_qq
                    for message in reversed(messages)
                    if not (message.is_bot or message.is_peer_bot)
                )
            )
            recalled = await self._provider.recall(bot_id, group_id, active_users, messages)
        elif profile.compaction.enabled and self._summary_store is not None:
            summaries = await self._summary_store.load_recent_summaries(
                bot_id, group_id, profile.compaction.max_persisted_summaries
            )
            recalled = WarmMemory(summaries=summaries)
        else:
            return

        if generation != state.generation:
            return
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
        revision = self._inspiration_revision
        topics = extract_keywords(
            [message for message in messages[-16:] if not (message.is_bot or message.is_peer_bot)]
        )
        items = (
            await store.recall_latent_inspirations(profile.bot_id, topics, limit=4)
            if topics
            else []
        )
        if generation == state.generation and revision == self._inspiration_revision:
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
        prompt = [
            ChatMessage(
                role="system",
                content=(
                    "从群聊提取有根据的短期印象与最多两条事件，忽略随口闲聊。只输出 JSON。"
                    '格式为 {"impressions":[{"user_qq":123,"impression_summary":"简短印象"}],'
                    '"notes":[{"summary_text":"简短事件","entity_qqs":[123],"keywords":["关键词"]}]}。'
                    "无内容时输出空数组。"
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

    async def shutdown(self) -> None:
        self._closed = True
        tasks = [state.task for state in self._groups.values() if state.task is not None]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # A task cancelled before its first turn never enters its finally block.
        self._groups.clear()
        self._manual_compactions.clear()


def _recent_summaries(summaries: Sequence[ContextSummary], limit: int) -> list[ContextSummary]:
    unique = {summary.covered_until_msg_id: summary for summary in summaries}
    return sorted(
        unique.values(), key=lambda summary: (summary.covered_until_at, summary.created_at)
    )[-limit:]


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
