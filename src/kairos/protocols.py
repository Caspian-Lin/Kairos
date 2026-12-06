"""Interfaces shared across independently implemented modules."""

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

from kairos.config import BotProfile, ImageGenConfig, MemoryConfig
from kairos.models import (
    AuditRecord,
    ChatMessage,
    CompactionOutcome,
    ConsolidatedUserImpression,
    ContextSummary,
    DreamingAuditRecord,
    EmojiCatalogEntry,
    GateDecision,
    GroupEmojiStats,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    MediaAsset,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryExtractionWatermark,
    MemoryNodeStatus,
    MemoryNote,
    MemoryRecallHit,
    MemoryScope,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    ThreadSummary,
    ToolCall,
    ToolDefinition,
    ToolExecutionResult,
    UserGlobalProfile,
    UserImpression,
    WarmMemory,
    WorkspaceFileEntry,
)


class OneBotSender(Protocol):
    async def send_group_msg(
        self, self_id: int, group_id: int, text: str, reply_to_msg_id: str | None = None
    ) -> str | None: ...

    async def set_msg_emoji_like(
        self,
        self_id: int,
        message_id: str,
        emoji_id: str,
        *,
        set_like: bool = True,
        emoji_type: str | None = None,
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


@runtime_checkable
class OneBotGroupDirectory(Protocol):
    async def get_group_list(self, self_id: int) -> dict[int, str]: ...

    async def get_group_info(self, self_id: int, group_id: int) -> str | None: ...


class WorkspaceSandboxProtocol(Protocol):
    @property
    def root(self) -> Path: ...

    def resolve_path(self, rel_path: str) -> Path: ...

    def write_file(
        self, rel_path: str, data: bytes, *, caption: str = "", tags: Sequence[str] = ()
    ) -> WorkspaceFileEntry: ...

    def write_content_addressed(
        self, data: bytes, extension: str, *, caption: str = "", tags: Sequence[str] = ()
    ) -> tuple[str, WorkspaceFileEntry]: ...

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


class MediaAssetStore(Protocol):
    async def upsert_media_asset(self, asset: MediaAsset) -> MediaAsset: ...

    async def get_media_asset(
        self, bot_id: str, asset_id: int, *, group_id: int | None = None
    ) -> MediaAsset | None: ...

    async def get_media_asset_by_path(
        self, bot_id: str, rel_path: str, *, group_id: int | None = None
    ) -> MediaAsset | None: ...

    async def get_media_asset_by_sha(
        self,
        bot_id: str,
        sha256: str,
        *,
        origin_group_id: int | None = None,
        any_group: bool = False,
    ) -> MediaAsset | None: ...

    async def list_visible_media_assets(
        self,
        bot_id: str,
        group_id: int,
        *,
        asset_kinds: Sequence[str] | None = None,
        limit: int = 200,
    ) -> list[tuple[MediaAsset, int, datetime | None]]: ...

    async def record_media_group_usage(
        self, bot_id: str, group_id: int, asset_id: int, *, at: datetime | None = None
    ) -> None: ...

    async def prune_expired_media_assets(self, bot_id: str) -> list[str]: ...


class InspirationStore(Protocol):
    async def save_inspirations(self, items: Sequence[InspirationItem]) -> None: ...

    async def recall_latent_inspirations(
        self, bot_id: str, topics: Sequence[str], limit: int = 5, *, group_id: int | None = None
    ) -> list[InspirationItem]: ...

    async def pick_shareable_inspiration(
        self, bot_id: str, min_score: float, *, group_id: int | None = None
    ) -> InspirationItem | None: ...

    async def mark_inspiration_status(
        self,
        bot_id: str,
        inspiration_id: int,
        status: InspirationStatus,
        *,
        group_id: int | None = None,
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
    async def save_message(self, msg: NormalizedMessage) -> int | Literal[False] | None: ...

    async def load_recent_messages(
        self, bot_id: str, group_id: int, limit: int = 40
    ) -> list[NormalizedMessage]: ...

    async def save_audit_log(self, record: AuditRecord) -> int | None: ...

    async def health_check(self) -> bool: ...


@runtime_checkable
class GroupHistoryStore(Protocol):
    async def list_history_groups(
        self, bot_id: str, allowed_groups: Sequence[int], limit: int | None = None
    ) -> list[int]: ...

    async def load_group_history(
        self, bot_id: str, group_id: int, *, before: int | None, limit: int
    ) -> list[tuple[int, NormalizedMessage]]: ...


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


class AdaptiveMemoryStore(MemoryStore, Protocol):
    async def record_user_alias(
        self, bot_id: str, group_id: int, user_qq: int, alias: str, seen_at: datetime
    ) -> UserGlobalProfile: ...

    async def load_global_profiles(
        self, bot_id: str, user_qqs: Sequence[int]
    ) -> list[UserGlobalProfile]: ...

    async def load_group_impressions(
        self, bot_id: str, user_qq: int
    ) -> list[ConsolidatedUserImpression]: ...

    async def load_scratchpad(
        self, bot_id: str, group_id: int, *, strict_group: bool = False
    ) -> list[MemoryScratchpadItem]: ...

    async def append_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: Sequence[MemoryScratchpadItem],
        config: MemoryConfig,
        *,
        watermark: MemoryExtractionWatermark | None = None,
        strict_group: bool | None = None,
    ) -> list[MemoryScratchpadItem]: ...

    async def replace_scratchpad(
        self,
        bot_id: str,
        group_id: int,
        items: Sequence[MemoryScratchpadItem],
        config: MemoryConfig,
        *,
        watermark: MemoryExtractionWatermark | None = None,
    ) -> list[MemoryScratchpadItem]: ...

    async def prune_expired_scratchpad(self, bot_id: str) -> int: ...

    async def load_extraction_watermark(
        self, bot_id: str, group_id: int
    ) -> MemoryExtractionWatermark | None: ...

    async def save_memory_node(self, node: MemoryTreeNode) -> MemoryTreeNode: ...

    async def save_memory_edge(self, edge: MemoryTreeEdge) -> None: ...

    async def load_memory_tree(
        self, bot_id: str, scope_type: MemoryScope, scope_id: int
    ) -> tuple[list[MemoryTreeNode], list[MemoryTreeEdge]]: ...

    async def search_memory(
        self,
        bot_id: str,
        query: str,
        *,
        group_id: int | None = None,
        user_qq: int | None = None,
        status: MemoryNodeStatus | None = None,
        limit: int = 50,
    ) -> dict[str, Any]: ...

    async def search_global_profiles(
        self, bot_id: str, query: str, limit: int = 50
    ) -> list[UserGlobalProfile]: ...

    async def save_memory_attributions(
        self, records: Sequence[MemoryAttributionRecord], *, strict_group: bool = False
    ) -> None: ...

    async def load_memory_attributions(
        self,
        bot_id: str,
        *,
        group_id: int | None = None,
        source_node_id: int | None = None,
        verdict: MemoryAttributionVerdict | None = None,
        limit: int = 50,
    ) -> list[MemoryAttributionRecord]: ...

    async def decide_memory_attribution(
        self, bot_id: str, attribution_id: int, verdict: MemoryAttributionVerdict, reason: str
    ) -> bool: ...

    async def save_dreaming_log(self, record: DreamingAuditRecord) -> bool: ...

    async def load_dreaming_logs(
        self, bot_id: str, *, local_date: date | None = None, limit: int = 50
    ) -> list[DreamingAuditRecord]: ...


class EmojiCatalogStore(Protocol):
    async def load_emoji_catalog(self, bot_id: str) -> list[EmojiCatalogEntry]: ...

    async def save_emoji_catalog_entry(self, bot_id: str, entry: EmojiCatalogEntry) -> None: ...


@runtime_checkable
class GroupEmojiStatsStore(Protocol):
    async def load_group_emoji_stats(self, bot_id: str) -> list[GroupEmojiStats]: ...

    async def increment_group_emoji_stats(self, bot_id: str, delta: GroupEmojiStats) -> None: ...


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


class PreparedGateHook(GateHook, Protocol):
    async def evaluate(
        self,
        profile: BotProfile,
        messages: Sequence[NormalizedMessage],
        threads: Sequence[ThreadSummary] = (),
        *,
        latest_msg: NormalizedMessage | None = None,
        prepared_context: Sequence[ChatMessage] | None = None,
        session_id: str | None = None,
    ) -> GateDecision: ...


class MemoryProvider(Protocol):
    async def recall(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
    ) -> WarmMemory: ...


class AdaptiveMemoryProvider(MemoryProvider, Protocol):
    async def recall(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
        *,
        trigger_message: NormalizedMessage | None = None,
    ) -> WarmMemory: ...

    async def recall_memory_tree(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
        *,
        deep_recall: bool = False,
        query: str | None = None,
        trigger_message: NormalizedMessage | None = None,
    ) -> list[MemoryRecallHit]: ...


class EmbeddingClient(Protocol):
    async def embed(self, texts: Sequence[str]) -> list[list[float]] | None: ...

    async def aclose(self) -> None: ...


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
