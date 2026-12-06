"""Data exchanged by the gateway, harness, runtime, and persistence layers."""

from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

GROUP_SILENCE_NOTICE = "这条触发成功但是模型选择沉默"
GROUP_ERROR_PREFIX = "【Kairos 错误】"
MAX_CHAT_IMAGES = 4


@dataclass(frozen=True, slots=True)
class MessageImage:
    msg_id: str
    url: str = field(default="", repr=False)
    reference: str | None = None
    local_path: Path | None = None
    allowed_root: Path | None = None
    label: str | None = None
    max_edge: int | None = None
    data: bytes | None = field(default=None, repr=False, compare=False)


class MessageSegment(BaseModel):
    type: str
    data: dict[str, Any]


class RawGroupEvent(BaseModel):
    self_id: int
    group_id: int
    msg_id: str
    sender_qq: int
    sender_nickname: str
    sender_card: str
    segments: list[MessageSegment]
    raw_message: str
    timestamp: datetime


class NormalizedMessage(BaseModel):
    """A group message or burst carrying its first and latest OneBot message IDs.

    is_bot identifies this runtime's own output. Other hosted bots use is_peer_bot.
    """

    bot_id: str
    group_id: int
    msg_id: str
    last_msg_id: str
    sender_qq: int
    sender_alias: str
    content: str
    reply_to_msg_id: str | None
    is_bot: bool
    is_at_bot: bool
    is_reply_to_bot: bool
    mentions_bot_name: bool = False
    is_peer_bot: bool
    created_at: datetime
    latest_at: datetime
    event_kind: Literal["message", "reaction"] = "message"
    images: tuple[MessageImage, ...] = Field(default=(), exclude=True, repr=False)

    @property
    def addresses_bot(self) -> bool:
        return self.is_direct_trigger or self.is_reply_to_bot

    @property
    def is_direct_trigger(self) -> bool:
        return self.is_at_bot or self.mentions_bot_name

    @property
    def is_kairos_notice(self) -> bool:
        return (self.is_bot or self.is_peer_bot) and (
            self.content == GROUP_SILENCE_NOTICE
            or self.content.startswith(("【Kairos 调试】", GROUP_ERROR_PREFIX))
        )


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str
    images: tuple[MessageImage, ...] = Field(default=(), exclude=True, repr=False)


class ToolDefinition(BaseModel):
    name: str
    description: str
    parameters: dict[str, Any]
    strict: bool = True


class ToolSpec(BaseModel):
    definition: ToolDefinition
    catalog_hint: str
    allowed_profiles: tuple[str, ...] = ("social_companion", "utility_assistant")


class ToolCall(BaseModel):
    id: str
    name: str
    arguments: dict[str, Any]


class LLMResult(BaseModel):
    content: str
    model: str
    latency_ms: int
    prompt_tokens: int | None
    completion_tokens: int | None
    tool_calls: list[ToolCall] = Field(default_factory=list)


class ActionType(StrEnum):
    REPLY = "reply"
    SILENT = "silent"
    REACT = "react"
    THINK = "think"
    NOTE = "note"
    RECALL = "recall"


type AsyncToolName = Literal["web", "draw"]
type ToolInitiator = Literal["user_request", "bot_autonomous"]
ASYNC_TOOL_NAMES: tuple[AsyncToolName, ...] = ("web", "draw")


class AsyncToolRequest(BaseModel):
    name: AsyncToolName
    text: str
    initiator: ToolInitiator = "user_request"


class BotReactionRequest(BaseModel):
    target_msg_id: str
    emoji_token: str


class BotAction(BaseModel):
    action: ActionType
    content: str = ""
    target_msg_id: str | None = None
    emoji_id: str | None = None
    reactions: tuple[BotReactionRequest, ...] = ()
    think_hint: str | None = None
    note_text: str | None = None
    recall_query: str | None = None
    async_tools: tuple[AsyncToolRequest, ...] = ()


class GateAction(StrEnum):
    PASS = "pass"
    SILENT = "silent"
    REACT = "react"


class GateReactIntent(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    target_msg_id: str = Field(min_length=1, max_length=64)
    mood: str = Field(min_length=1, max_length=80)


class GateDecision(BaseModel):
    speak: bool = False
    react_intents: list[GateReactIntent] = Field(default_factory=list, max_length=2)
    action: GateAction = GateAction.SILENT
    candidate_target: str | None = None
    emoji_id: str | None = None
    reason: str = ""
    latency_ms: int = 0
    need_tools: list[str] = Field(default_factory=list)
    error_type: str | None = None
    error_detail: str | None = None

    @model_validator(mode="after")
    def derive_action(self) -> Self:
        if self.model_fields_set.intersection({"speak", "react_intents"}):
            if self.speak:
                self.action = GateAction.PASS
            else:
                self.action = GateAction.REACT if self.react_intents else GateAction.SILENT
        else:
            object.__setattr__(self, "speak", self.action is GateAction.PASS)
        return self

    @model_serializer(mode="wrap")
    def serialize_legacy_reaction(self, serialize: SerializerFunctionWrapHandler) -> dict[str, Any]:
        payload = serialize(self)
        if self.error_detail is None:
            payload.pop("error_detail", None)
        if self.action is GateAction.REACT and self.model_fields_set.isdisjoint(
            {"speak", "react_intents"}
        ):
            # Keep absent plan fields absent so an old reaction is read as an action again.
            payload.pop("speak", None)
            payload.pop("react_intents", None)
        return payload


class GateReactionChoice(BaseModel):
    target_msg_id: str
    emoji_id: str
    preview: str
    emoji_type: str | None = None


class GateReactionReceipt(BaseModel):
    round: int
    status: Literal["sent", "failed", "invalid", "duplicate"]
    target_msg_id: str | None = None
    emoji_id: str | None = None
    emoji_type: str | None = None
    preview: str | None = None
    summary: str
    latency_ms: int = 0


class CoalesceTier(StrEnum):
    CALM = "calm"
    ACTIVE = "active"
    BURST = "burst"
    FAST = "fast"


class EmojiCatalogEntry(BaseModel):
    emoji_id: str
    emoji_type: str = "1"
    name: str
    alias: str = ""
    mood: str = ""
    caption: str = ""
    avoid: str = ""
    source: Literal["qface", "napcat", "unicode", "observed"] = "qface"
    verified: bool = False
    consecutive_failures: int = Field(default=0, ge=0)
    cooldown_until: datetime | None = None
    last_seen_at: datetime | None = None


class GroupEmojiStats(BaseModel):
    group_id: int
    emoji_id: str
    emoji_type: str
    human_use_count: int = 0
    bot_use_count: int = 0
    positive_feedback_count: int = 0
    negative_feedback_count: int = 0
    last_used_at: datetime | None = None


class EmojiLikeNoticeEvent(BaseModel):
    self_id: int | None = None
    group_id: int
    message_id: str
    user_qq: int
    emoji_id: str
    emoji_type: str | None = None
    is_add: bool

    @property
    def emoji_key(self) -> tuple[str, str]:
        emoji_id = self.emoji_id.strip()
        emoji_type = (self.emoji_type or "").strip()
        if emoji_type not in {"1", "2"}:
            emoji_type = "2" if len(emoji_id) > 3 else "1"
        return emoji_id, emoji_type


class PipelineStep(BaseModel):
    stage: str
    status: Literal["ok", "skipped", "filtered", "error"]
    latency_ms: int = 0
    offset_ms: int | None = None
    detail: dict[str, Any] = Field(default_factory=dict)


type PipelineEventType = Literal[
    "message", "epoch", "reset", "l4a", "l4b", "l4c", "l4d", "note", "tool_job", "tool_callback"
]


class PipelineTrace(BaseModel):
    trace_id: str
    bot_id: str
    group_id: int
    msg_id: str
    sender_alias: str
    input_preview: str
    started_at: datetime
    event_type: PipelineEventType = "message"
    total_latency_ms: int = 0
    outcome: str = ""
    steps: list[PipelineStep] = Field(default_factory=list)
    request_context: dict[str, Any] | None = None
    operations: list[dict[str, Any]] = Field(default_factory=list)


class ThreadSummary(BaseModel):
    thread_id: str
    root_msg_id: str
    latest_msg_id: str
    participants: list[str]
    message_count: int
    heat: float
    last_active_at: datetime


class ContextSummary(BaseModel):
    bot_id: str
    group_id: int
    summary_text: str
    covered_until_msg_id: str
    covered_until_at: datetime
    token_estimate: int
    created_at: datetime
    uses_receipt_order: bool = False


class CompactionOutcome(BaseModel):
    status: Literal["skipped", "succeeded", "reset_required"]
    summary: ContextSummary | None = None
    evicted_messages: list[NormalizedMessage] = Field(default_factory=list)
    attempts: int = 0
    reason: str = ""


class BotFsmState(StrEnum):
    CHATTING = "CHATTING"
    BROWSING = "BROWSING"
    SLEEPING = "SLEEPING"


class InspirationStatus(StrEnum):
    LATENT = "latent"
    SHARED = "shared"
    MENTIONED = "mentioned"
    EXPIRED = "expired"


class InspirationItem(BaseModel):
    id: int | None = None
    bot_id: str
    source: str
    external_id: str
    summary: str
    inner_thought: str = ""
    url: str | None = None
    media_relpath: str | None = None
    media_asset_id: int | None = None
    score: float = Field(ge=0, le=10)
    topics: list[str] = Field(default_factory=list)
    status: InspirationStatus = InspirationStatus.LATENT
    created_at: datetime
    expires_at: datetime


type MediaAssetKind = Literal["artwork", "web_find", "sticker"]
type MediaOriginSource = Literal[
    "draw_subagent", "image_gen", "twitter_rss", "social_browse", "group_collect", "operator"
]
type MediaVisibility = Literal["private_group", "bot_public", "quarantined"]


class MediaAsset(BaseModel):
    id: int | None = None
    bot_id: str
    sha256: str
    rel_path: str
    mime_type: str = ""
    size_bytes: int
    width: int | None = None
    height: int | None = None
    asset_kind: MediaAssetKind
    origin_source: MediaOriginSource
    origin_group_id: int | None = None
    origin_user_qq: int | None = None
    origin_url: str | None = None
    visibility: MediaVisibility = "private_group"
    caption: str = ""
    usage_hint: str = ""
    tags: list[str] = Field(default_factory=list)
    embedding_json: list[float] | None = None
    quality_score: float = 0.0
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    expires_at: datetime | None = None


class RecalledMediaAsset(MediaAsset):
    id: int
    share_count: int = 0
    last_shared_at: datetime | None = None
    score: float = 0.0


type WorkspaceCategory = Literal["artworks", "stickers", "notes", "media"]


class WorkspaceFileEntry(BaseModel):
    category: WorkspaceCategory
    rel_path: str
    size_bytes: int
    caption: str = ""
    tags: list[str] = Field(default_factory=list)
    created_at: datetime
    shared: bool = False


class ToolExecutionResult(BaseModel):
    tool_name: str
    ok: bool
    fact_summary: str = ""
    truncated: bool = False
    latency_ms: int = 0
    error_type: str | None = None


class ContextOperationResult(BaseModel):
    bot_id: str
    group_id: int
    operation: Literal["reset", "compact"]
    status: Literal["succeeded", "skipped", "reset_required"]
    attempts: int = 0
    before_tokens: int = 0
    after_tokens: int = 0
    cleared_messages: int = 0
    summary_preview: str = ""
    context_generation: int


class UserImpression(BaseModel):
    bot_id: str
    group_id: int
    user_qq: int
    nickname: str
    impression_summary: str
    affinity_score: float = 0.0
    updated_at: datetime


class ConsolidatedUserImpression(UserImpression):
    evidence_count: int = Field(default=0, ge=0)
    version: int = Field(default=1, ge=1)
    last_consolidated_at: datetime | None = None


class UserAlias(BaseModel):
    group_id: int
    alias: str
    first_seen_at: datetime
    last_seen_at: datetime


class UserGlobalProfile(BaseModel):
    bot_id: str
    user_qq: int
    primary_alias: str = ""
    known_aliases: list[UserAlias] = Field(default_factory=list)
    global_traits_summary: str = ""
    affinity_score: float = 0.0
    evidence_count: int = Field(default=0, ge=0)
    version: int = Field(default=1, ge=1)
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class MemoryNote(BaseModel):
    bot_id: str
    scope_group_id: int
    entity_qqs: list[int]
    summary_text: str
    keywords: list[str]
    importance: int = 1
    last_recalled_at: datetime | None = None
    created_at: datetime


type MemoryScratchpadOrigin = Literal["l4a_fact", "m2_recalled", "l4c_assoc", "l2_note"]
type MemoryScope = Literal["group", "user"]
type MemoryNodeStatus = Literal["active", "hot_shortcut", "folded_archive", "superseded"]


class MemoryScratchpadItem(BaseModel):
    id: int | None = None
    bot_id: str
    scope_group_id: int
    owner_user_qq: int | None = None
    origin: MemoryScratchpadOrigin
    source_node_id: int | None = None
    source_msg_ids: list[str] = Field(default_factory=list)
    entity_qqs: list[int] = Field(default_factory=list)
    summary_text: str
    cue_terms: list[str] = Field(default_factory=list)
    corrected: bool = False
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    last_accessed_at: datetime | None = None
    expires_at: datetime | None = None
    consolidated_at: datetime | None = None


class MemoryTreeNode(BaseModel):
    id: int | None = None
    bot_id: str
    scope_type: MemoryScope
    scope_group_id: int | None = None
    owner_user_qq: int | None = None
    node_type: Literal["root", "topic", "leaf"]
    status: MemoryNodeStatus = "active"
    title: str
    summary_text: str = ""
    cue_terms: list[str] = Field(default_factory=list)
    entity_qqs: list[int] = Field(default_factory=list)
    source_msg_ids: list[str] = Field(default_factory=list)
    utility_score: float = 0.0
    embedding_json: list[float] | None = None
    superseded_by: int | None = None
    last_used_at: datetime | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        if self.scope_type == "group":
            if self.scope_group_id is None or self.owner_user_qq is not None:
                raise ValueError("group memory requires scope_group_id and omits owner_user_qq")
        elif self.owner_user_qq is None or self.scope_group_id is not None:
            raise ValueError("user memory requires owner_user_qq and omits scope_group_id")
        return self


class MemoryTreeEdge(BaseModel):
    bot_id: str
    parent_id: int
    child_id: int
    edge_cost: float = Field(default=2.0, ge=0.4, le=20.0)
    edge_kind: Literal["hierarchy", "shortcut"] = "hierarchy"
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class MemoryRecallHit(BaseModel):
    node: MemoryTreeNode
    path_cost: float = Field(ge=0)
    display_name: str | None = None


class MemoryAttributionVerdict(StrEnum):
    PENDING = "pending"
    USED_POSITIVE = "used_positive"
    IGNORED = "ignored"
    CONTRADICTED = "contradicted"


class MemoryAttributionRecord(BaseModel):
    id: int | None = None
    bot_id: str
    group_id: int
    source_node_id: int
    reply_msg_id: str
    reply_text: str
    verdict: MemoryAttributionVerdict = MemoryAttributionVerdict.PENDING
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    decided_at: datetime | None = None
    applied_at: datetime | None = None
    reason: str = ""


class DreamingAuditRecord(BaseModel):
    id: int | None = None
    bot_id: str
    local_date: date
    mode: Literal["dry_run", "active"]
    changes: list[dict[str, Any]] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class MemoryExtractionWatermark(BaseModel):
    bot_id: str
    group_id: int
    covered_until_msg_id: str
    covered_until_at: datetime
    receipt_id: int | None = None
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class WarmMemory(BaseModel):
    scratchpad: list[MemoryScratchpadItem] = Field(default_factory=list)
    summaries: list[ContextSummary] = Field(default_factory=list)
    impressions: list[UserImpression] = Field(default_factory=list)
    notes: list[MemoryNote] = Field(default_factory=list)
    threads: list[ThreadSummary] = Field(default_factory=list)
    inspirations: list[InspirationItem] = Field(default_factory=list)
    workspace_files: list[WorkspaceFileEntry] = Field(default_factory=list)
    recalled_media: list[RecalledMediaAsset] = Field(default_factory=list)


class StaleAction(StrEnum):
    SEND_DIRECT = "SEND_DIRECT"
    SEND_WITH_REPLY = "SEND_WITH_REPLY"
    DROP_STALE = "DROP_STALE"


class StaleDecision(BaseModel):
    action: StaleAction
    delta: int
    reply_to_msg_id: str | None


class AuditRecord(BaseModel):
    bot_id: str
    group_id: int
    context_snapshot: list[dict[str, Any]]
    gate_output: dict[str, Any]
    main_vetoed: bool
    final_reply: str | None
    stale_action: str
    latency_ms: int
    human_label: str | None = None
    created_at: datetime
    action_type: str | None = None
    target_msg_id: str | None = None
    emoji_id: str | None = None
