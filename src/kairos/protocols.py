"""Interfaces shared across independently implemented modules."""

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from kairos.config import BotProfile, ImageGenConfig
from kairos.models import (
    AuditRecord,
    ChatMessage,
    CompactionOutcome,
    ContextSummary,
    GateDecision,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    MemoryNote,
    NormalizedMessage,
    ThreadSummary,
    ToolCall,
    ToolDefinition,
    ToolExecutionResult,
    UserImpression,
    WarmMemory,
    WorkspaceFileEntry,
)


class OneBotSender(Protocol):
    async def send_group_msg(
        self, self_id: int, group_id: int, text: str, reply_to_msg_id: str | None = None
    ) -> str | None: ...

    async def set_msg_emoji_like(
        self, self_id: int, message_id: str, emoji_id: str, *, set_like: bool = True
    ) -> None: ...

    async def send_group_image(
        self,
        self_id: int,
        group_id: int,
        file_path: Path,
        *,
        workspace_root: Path,
        caption: str = "",
        reply_to_msg_id: str | None = None,
    ) -> str | None: ...


class WorkspaceSandboxProtocol(Protocol):
    @property
    def root(self) -> Path: ...

    def resolve_path(self, rel_path: str) -> Path: ...

    def write_file(
        self, rel_path: str, data: bytes, *, caption: str = "", tags: Sequence[str] = ()
    ) -> WorkspaceFileEntry: ...

    def read_file(self, rel_path: str) -> bytes: ...

    def delete_file(self, rel_path: str) -> None: ...

    def list_files(self, category: str | None = None) -> list[WorkspaceFileEntry]: ...

    def usage(self) -> dict[str, int]: ...

    def mark_shared(self, rel_path: str) -> None: ...

    def index_tags(self, labels: Mapping[str, Sequence[str]]) -> None: ...


class ToolSandboxProtocol(Protocol):
    @property
    def max_rounds(self) -> int: ...

    async def execute(
        self, profile: BotProfile, calls: Sequence[ToolCall], *, round_index: int = 0
    ) -> list[ToolExecutionResult]: ...


class ActivityPlugin(Protocol):
    async def run(
        self, profile: BotProfile, workspace: WorkspaceSandboxProtocol
    ) -> list[InspirationItem]: ...


class ImageGenPlugin(Protocol):
    async def generate(self, prompt: str, config: ImageGenConfig) -> bytes: ...


class InspirationStore(Protocol):
    async def save_inspirations(self, items: Sequence[InspirationItem]) -> None: ...

    async def recall_latent_inspirations(
        self, bot_id: str, topics: Sequence[str], limit: int = 5
    ) -> list[InspirationItem]: ...

    async def pick_shareable_inspiration(
        self, bot_id: str, min_score: float
    ) -> InspirationItem | None: ...

    async def mark_inspiration_status(
        self, bot_id: str, inspiration_id: int, status: InspirationStatus
    ) -> bool: ...

    async def expire_inspirations(self, bot_id: str) -> int: ...

    async def reserve_proactive_share(
        self,
        bot_id: str,
        group_id: int,
        *,
        day_start: datetime,
        at: datetime,
        daily_limit: int,
        min_gap: timedelta,
    ) -> bool: ...


class MessageStore(Protocol):
    async def save_message(self, msg: NormalizedMessage) -> None: ...

    async def load_recent_messages(
        self, bot_id: str, group_id: int, limit: int = 40
    ) -> list[NormalizedMessage]: ...

    async def save_audit_log(self, record: AuditRecord) -> None: ...

    async def health_check(self) -> bool: ...


@runtime_checkable
class ResetHistoryStore(Protocol):
    async def resolve_reset_watermark(self, watermark: ContextSummary) -> ContextSummary: ...

    async def load_recent_messages_after_reset(
        self, bot_id: str, group_id: int, watermark: ContextSummary | None = None, limit: int = 40
    ) -> list[NormalizedMessage]: ...


class SummaryStore(Protocol):
    async def save_summary(self, summary: ContextSummary) -> None: ...

    async def load_recent_summaries(
        self, bot_id: str, group_id: int, limit: int = 3
    ) -> list[ContextSummary]: ...


class MemoryStore(Protocol):
    async def upsert_user_impression(self, impression: UserImpression) -> None: ...

    async def load_user_impressions(
        self, bot_id: str, group_id: int, user_qqs: Sequence[int]
    ) -> list[UserImpression]: ...

    async def save_memory_note(self, note: MemoryNote) -> None: ...

    async def recall_memory_notes(
        self,
        bot_id: str,
        group_id: int,
        keywords: Sequence[str],
        query_text: str = "",
        limit: int = 5,
    ) -> list[MemoryNote]: ...


class LLMClient(Protocol):
    async def chat_completion(
        self,
        model_key: str,
        messages: list[ChatMessage],
        *,
        session_id: str | None = None,
        **overrides: Any,
    ) -> LLMResult: ...


@runtime_checkable
class GateHook(Protocol):
    async def evaluate(
        self,
        profile: BotProfile,
        messages: Sequence[NormalizedMessage],
        threads: Sequence[ThreadSummary] = (),
        *,
        latest_msg: NormalizedMessage | None = None,
    ) -> GateDecision: ...


class MemoryProvider(Protocol):
    async def recall(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
    ) -> WarmMemory: ...


class ContextCompactor(Protocol):
    def estimate_tokens(self, text: str) -> int: ...

    def should_compact(
        self,
        profile: BotProfile,
        messages: Sequence[NormalizedMessage],
        summaries: Sequence[ContextSummary] = (),
    ) -> bool: ...

    async def compact(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
    ) -> ContextSummary | None: ...

    async def compact_with_outcome(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
    ) -> CompactionOutcome:
        """Adapt implementations of the original single-result interface."""
        summary = await self.compact(profile, group_id, messages, existing_summaries)
        return (
            CompactionOutcome(status="succeeded", summary=summary, attempts=1)
            if summary
            else CompactionOutcome(status="skipped")
        )

    def merge_restored_context(
        self, summaries: Sequence[ContextSummary], messages: Sequence[NormalizedMessage]
    ) -> tuple[list[ContextSummary], list[NormalizedMessage]]: ...


class ToolRegistryProtocol(Protocol):
    def catalog_prompt(self, profile: BotProfile) -> str: ...

    def resolve_definitions(
        self, profile: BotProfile, names: Sequence[str]
    ) -> list[ToolDefinition]: ...
