"""Run the group-chat pipeline for a single bot profile."""

import asyncio
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import partial
from hashlib import sha256
from html import escape
from pathlib import Path
from random import uniform
from time import monotonic
from typing import Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

import structlog

from kairos.config import BotProfile, ScheduleConfig
from kairos.gateway.onebot_ws import BotOfflineError, OneBotSendError
from kairos.harness.compactor import (
    DefaultContextCompactor,
    compaction_trace_detail,
    estimate_tokens,
)
from kairos.harness.context_builder import (
    REACTION_WHITELIST_HEADER,
    ContextBuilder,
    ContextSnapshot,
    build_l2_native_tools,
)
from kairos.harness.emoji_catalog import EmojiCatalogManager
from kairos.harness.gate import ModelGate
from kairos.harness.normalizer import build_roster, clean_nickname
from kairos.harness.postprocess import (
    SILENT_ACTION,
    NativeL2Actions,
    PostProcessResult,
    process_llm_output,
    split_reply_bubbles,
)
from kairos.llm import LLMConfigError, LLMRequestError, LLMResponseError
from kairos.media.service import MediaIntakeService, is_generated_artwork_path
from kairos.memory.async_worker import AsyncMemoryWorker
from kairos.models import (
    GROUP_ERROR_PREFIX,
    GROUP_SILENCE_NOTICE,
    ActionType,
    AuditRecord,
    BotFsmState,
    BotReactionRequest,
    ChatMessage,
    CompactionOutcome,
    ContextOperationResult,
    ContextSummary,
    EmojiCatalogEntry,
    EmojiLikeNoticeEvent,
    GateDecision,
    GateReactionReceipt,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    MemoryScratchpadItem,
    MessageImage,
    NormalizedMessage,
    PipelineStep,
    PipelineTrace,
    RawGroupEvent,
    StaleAction,
    ThreadSummary,
    ToolCall,
    ToolDefinition,
    ToolExecutionResult,
    WarmMemory,
    WorkspaceFileEntry,
)
from kairos.protocols import (
    ActivityPlugin,
    ContextCompactor,
    GateHook,
    GroupHistoryStore,
    InspirationStore,
    LLMClient,
    MessageStore,
    OneBotGroupDirectory,
    OneBotSender,
    ResetHistoryStore,
    SummaryStore,
    ToolRegistryProtocol,
    ToolSandboxProtocol,
    WorkspaceSandboxProtocol,
)
from kairos.runtime.fsm import BioRhythmFSM
from kairos.runtime.group_session import GroupSession, RuntimeGateHook
from kairos.runtime.stale_check import evaluate_stale
from kairos.sandbox.workspace import is_workspace_image
from kairos.subagent.manager import AsyncToolManager
from kairos.subagent.types import ToolJobRecord
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.operations import (
    Operation,
    capture_operations,
    set_operation_stage,
    start_operation,
    track_write,
)
from kairos.telemetry.trace_store import PipelineEvent, PipelineTraceStore

_log = structlog.get_logger(__name__)
_MEDIA_ACTION = re.compile(r"<\|act:(image|sticker|media):([^|\r\n]*)\|>")
_DEEP_RECALL = ToolDefinition(
    name="deep_recall_memory",
    description="检索回答所需的旧事或长期记忆",
    parameters={
        "type": "object",
        "properties": {"query": {"type": "string"}},
        "required": ["query"],
        "additionalProperties": False,
    },
)


def _online_greeting(hour: int, schedule: ScheduleConfig) -> str:
    greetings = schedule.online_greetings
    if 5 <= hour < 11:
        return greetings.morning
    if 11 <= hour < 18:
        return greetings.midday
    return greetings.evening


def _missing_reply(output: PostProcessResult) -> bool:
    return output.action.action not in {ActionType.THINK, ActionType.NOTE} and (
        not output.content or output.content.startswith("<|act:react:")
    )


def _native_reply_fact(labels: Sequence[str]) -> ToolExecutionResult:
    return ToolExecutionResult(
        tool_name="本轮动作", ok=True, fact_summary=f"已受理{' / '.join(labels)}。"
    )


def _group_error_detail(error: Exception) -> str:
    if isinstance(error, LLMRequestError):
        if error.status_code is not None:
            return f"模型接口返回 HTTP {error.status_code}。"
        return "模型请求失败（连接、超时或协议错误）。"
    if isinstance(error, LLMResponseError):
        return "模型返回了无法解析的回复。"
    if isinstance(error, LLMConfigError):
        return "模型配置有误。"
    if isinstance(error, OneBotSendError):
        return "OneBot 消息发送失败。"
    return f"群消息处理失败（{type(error).__name__}）。"


_TRACE_STAGES = (
    "onebot_event",
    "L0_ingest",
    "L0_coalesce",
    "L1a_rule_gate",
    "hot_memory_and_tools",
    "shared_context",
    "L1b_model_gate",
    "L1c_reaction",
    "L2_context_build",
    "main_llm",
    "postprocess",
    "L3_stale_check",
    "dispatch",
    "archive",
)


class _TurnTrace:
    def __init__(
        self,
        enabled: bool,
        message: NormalizedMessage,
        received_at: float,
        ingested_ms: int,
        fsm_state: BotFsmState,
        ingest_detail: dict[str, Any] | None = None,
    ) -> None:
        self.trace = None
        self.active: str | None = None
        self.started = received_at
        self.ingested_ms = ingested_ms
        self.received_at = received_at
        self.trace_id = uuid4().hex
        self.message = message
        self.fsm_state = fsm_state
        self.branch: list[str] = []
        self.gate_action: str | None = None
        self.vetoed = False
        self.stale_action: str | None = None
        self.sent_bubbles = 0
        self.audit_record: AuditRecord | None = None
        if enabled:
            received_utc = datetime.now(UTC) - timedelta(seconds=max(0, monotonic() - received_at))
            qq_sent_utc = (
                message.created_at.replace(tzinfo=UTC)
                if message.created_at.tzinfo is None
                else message.created_at.astimezone(UTC)
            )
            delivery_lag_ms = round((received_utc - qq_sent_utc).total_seconds() * 1000)
            self.trace = PipelineTrace(
                trace_id=self.trace_id,
                bot_id=message.bot_id,
                group_id=message.group_id,
                msg_id=message.last_msg_id,
                sender_alias=message.sender_alias,
                input_preview=message.content[:320],
                started_at=received_utc,
                steps=[
                    PipelineStep(
                        stage="onebot_event",
                        status="ok",
                        offset_ms=0,
                        detail={
                            "event_type": "message.group",
                            "qq_sent_at": qq_sent_utc.isoformat(),
                            "received_at": received_utc.isoformat(),
                            "delivery_lag_ms": delivery_lag_ms,
                            "msg_id": message.last_msg_id,
                            "sender_qq": message.sender_qq,
                            "sender_alias": message.sender_alias,
                            "content": message.content[:500],
                            "is_at_bot": message.is_at_bot,
                            "is_reply_to_bot": message.is_reply_to_bot,
                            "reply_to_msg_id": message.reply_to_msg_id,
                            "image_count": len(message.images),
                        },
                    ),
                    PipelineStep(
                        stage="L0_ingest",
                        status="ok",
                        latency_ms=ingested_ms,
                        offset_ms=0,
                        detail=ingest_detail or {},
                    ),
                ],
            )

    def start(self, stage: str) -> None:
        self.active = stage
        set_operation_stage(stage)
        if self.trace is not None:
            self.started = monotonic()

    def end(
        self,
        status: Literal["ok", "skipped", "filtered", "error"] = "ok",
        *,
        latency_ms: int | None = None,
        offset_ms: int | None = None,
        **detail: Any,
    ) -> None:
        stage = self.active
        if stage == "L1a_rule_gate" and "reason" in detail:
            self.branch.append(f"L1a:{detail['reason']}")
        elif stage == "L1b_model_gate":
            self.gate_action = detail.get("action")
            if self.gate_action:
                self.branch.append(f"L1b:{self.gate_action}")
        elif stage == "L1c_reaction":
            self.branch.extend(f"L1c:{item['status']}" for item in detail.get("reactions", ()))
        elif stage == "main_llm" and status == "ok":
            if count := len(detail.get("tool_results", [])):
                self.branch.append(f"Tool:{count}")
            self.branch.append("LLM")
        elif stage == "postprocess":
            self.vetoed = bool(detail.get("vetoed"))
        elif stage == "L3_stale_check" and "action" in detail:
            self.stale_action = detail["action"]
            self.branch.append(f"L3:d{detail['delta']}")
        elif stage == "dispatch":
            self.sent_bubbles = detail.get("sent_bubbles", self.sent_bubbles)
        if self.trace is not None and stage is not None:
            self.trace.steps.append(
                PipelineStep(
                    stage=stage,
                    status=status,
                    latency_ms=int((monotonic() - self.started) * 1000)
                    if latency_ms is None
                    else latency_ms,
                    offset_ms=max(0, int((self.started - self.received_at) * 1000))
                    if offset_ms is None
                    else offset_ms,
                    detail=detail,
                )
            )
        self.active = None
        set_operation_stage("")

    def set_step_detail(self, stage: str, **detail: Any) -> None:
        if self.trace is None:
            return
        for step in self.trace.steps:
            if step.stage == stage:
                step.detail.update(detail)
                return

    def finish(self, outcome: str) -> None:
        latency_ms = int((monotonic() - self.received_at) * 1000)
        if self.trace is not None:
            self.trace.outcome = outcome
            self.trace.total_latency_ms = latency_ms
            steps = {step.stage: step for step in self.trace.steps}
            self.trace.steps = [
                steps[stage] if stage in steps else PipelineStep(stage=stage, status="skipped")
                for stage in _TRACE_STAGES
            ]
        self.outcome = outcome
        self.latency_ms = latency_ms

    def log(self) -> None:
        prefix = (f"FSM:{self.fsm_state}",)
        _log.info(
            "pipeline_decision",
            trace_id=self.trace_id,
            bot_id=self.message.bot_id,
            group_id=self.message.group_id,
            msg_id=self.message.last_msg_id,
            fsm_state=self.fsm_state,
            outcome=self.outcome,
            decision_branch="->".join((*prefix, *self.branch, self.outcome)),
            gate_action=self.gate_action,
            vetoed=self.vetoed,
            stale_action=self.stale_action,
            sent_bubbles=self.sent_bubbles,
            latency_ms=self.latency_ms,
        )


@dataclass(frozen=True, slots=True)
class _Media:
    kind: str
    relpath: str
    path: Path
    asset_id: int | None = None


class BotRuntime:
    def __init__(
        self,
        profile: BotProfile,
        hosted_bot_ids: set[int],
        store: MessageStore,
        llm_client: LLMClient,
        sender: OneBotSender,
        audit_logger: AuditLogger,
        gate_hook: GateHook | RuntimeGateHook | None = None,
        *,
        memory_worker: AsyncMemoryWorker | None = None,
        summary_store: SummaryStore | None = None,
        compactor: ContextCompactor | None = None,
        owns_memory_worker: bool = True,
        tool_registry: ToolRegistryProtocol | None = None,
        trace_store: PipelineTraceStore | None = None,
        tool_sandbox: ToolSandboxProtocol | None = None,
        workspace: WorkspaceSandboxProtocol | None = None,
        media_service: MediaIntakeService | None = None,
        inspiration_store: InspirationStore | None = None,
        slow_llm: LLMClient | None = None,
        activities: Sequence[ActivityPlugin] = (),
        emoji_catalog: EmojiCatalogManager | None = None,
        async_tool_manager: AsyncToolManager | None = None,
    ) -> None:
        self.profile = profile
        self.sessions: dict[int, GroupSession] = {}
        self._hosted_bot_ids = set(hosted_bot_ids)
        self._store = store
        self._llm = llm_client
        self._sender = sender
        self._audit_logger = audit_logger
        self._gate_hook = gate_hook
        self._memory_worker = memory_worker
        self._summary_store = summary_store
        self._compactor = compactor
        self._owns_memory_worker = owns_memory_worker
        self._tool_registry = tool_registry
        self._trace_store = trace_store
        self._tool_sandbox = tool_sandbox
        self.async_tool_manager = async_tool_manager
        self.fsm = BioRhythmFSM(profile.schedule)
        self.workspace = workspace
        self.media_service = media_service
        self._sticker_collect_after: dict[int, float] = {}
        self._sticker_collections: set[int] = set()
        self._inspiration_store = inspiration_store
        self._last_inbound: dict[int, float] = {}
        self._group_names = {
            group_id: name.strip() for group_id, name in profile.group_names.items() if name.strip()
        }
        self._group_name_next_lookup: dict[int, float] = {}
        self._group_list_next_refresh = 0.0
        self._group_list_refreshing = False
        self._has_connected = False
        self._veto_count = 0
        self.slow_brain = (
            SlowBrainScheduler(
                self, slow_llm or llm_client, workspace, inspiration_store, activities
            )
            if workspace is not None
            and (activities or profile.activity.enabled or media_service is not None)
            else None
        )
        self._initializing: dict[int, asyncio.Lock] = {}
        self._write_locks: dict[int, asyncio.Lock] = {}
        self._writes: set[asyncio.Task[None]] = set()
        self._background: set[asyncio.Task[None]] = set()
        self._pending_resets: Counter[int] = Counter()
        self.emoji_catalog = emoji_catalog or EmojiCatalogManager(
            profile.bot_id, profile.emoji_catalog
        )
        self._gate_decisions: dict[int, GateDecision] = {}
        self._epoch_tasks: dict[int, asyncio.Task[None]] = {}
        self._dreaming_task: asyncio.Task[None] | None = None
        self._dreaming_day: date | None = None
        self._closing = False
        self.background_started = False

    async def handle_online(self) -> None:
        self._has_connected = True
        self.refresh_group_names(force=True)
        self.start_background()
        if not self._closing and self.profile.allowed_groups and self.fsm.allows_proactive_share():
            schedule = self.profile.schedule
            hour = datetime.now(ZoneInfo(schedule.timezone)).hour
            if greeting := _online_greeting(hour, schedule).strip():
                await self._send_status(self.profile.allowed_groups[0], greeting, "online")

    def group_names(self) -> dict[str, str]:
        return {str(group_id): name for group_id, name in self._group_names.items()}

    def _online_group_directory(self) -> OneBotGroupDirectory | None:
        sender = self._sender
        online_ids = getattr(sender, "connected_self_ids", None)
        online = self._has_connected if online_ids is None else self.profile.self_id in online_ids
        return (
            sender
            if online and not self._closing and isinstance(sender, OneBotGroupDirectory)
            else None
        )

    def refresh_group_names(self, *, force: bool = False) -> None:
        directory = self._online_group_directory()
        now = monotonic()
        if (
            directory is None
            or self._group_list_refreshing
            or (not force and now < self._group_list_next_refresh)
        ):
            return
        self._group_list_refreshing = True
        self._group_list_next_refresh = now + 300

        async def refresh() -> None:
            try:
                self._group_names.update(await directory.get_group_list(self.profile.self_id))
            finally:
                self._group_list_refreshing = False

        self._start_background(refresh(), "group_names")

    def ensure_group_name(self, group_id: int) -> None:
        now = monotonic()
        if group_id in self._group_names or now < self._group_name_next_lookup.get(group_id, 0):
            return
        directory = self._online_group_directory()
        if directory is None:
            return
        self._group_name_next_lookup[group_id] = now + 300

        async def lookup() -> None:
            if name := await directory.get_group_info(self.profile.self_id, group_id):
                self._group_names.setdefault(group_id, name)

        self._start_background(lookup(), "group_name")

    async def handle_group_poke(self, group_id: int) -> None:
        reply = self.profile.poke_reply.strip()
        if (
            not self._closing
            and self._allows_group(group_id)
            and reply
            and self.fsm.allows_ambient_reply(addressed=True)[0]
        ):
            await self._send_status(group_id, reply, "poke")

    async def _send_status(
        self, group_id: int, text: str, reason: str, *, reply_to_msg_id: str | None = None
    ) -> None:
        message_id = await self._sender.send_group_msg(
            self.profile.self_id, group_id, text, reply_to_msg_id=reply_to_msg_id
        )
        if message_id is not None:
            _log.info(
                "bot_status_message_sent",
                bot_id=self.profile.bot_id,
                group_id=group_id,
                reason=reason,
                message_id=message_id,
            )

    async def _report_group_error(self, group_id: int, message_id: str, error: Exception) -> None:
        if isinstance(error, BotOfflineError):
            return
        try:
            await self._send_status(
                group_id,
                f"{GROUP_ERROR_PREFIX}{_group_error_detail(error)}",
                "group_error",
                reply_to_msg_id=message_id,
            )
        except Exception as send_error:  # noqa: BLE001 - A failed error notice only goes to logs.
            _log.warning(
                "group_error_notice_failed",
                bot_id=self.profile.bot_id,
                group_id=group_id,
                error_type=type(send_error).__name__,
            )

    def _allows_group(self, group_id: int) -> bool:
        groups = self.profile.allowed_groups
        return not groups or group_id in groups

    async def handle_group_event(self, event: RawGroupEvent) -> None:
        if (
            self._closing
            or event.self_id != self.profile.self_id
            or event.sender_qq == self.profile.self_id
            or not self._allows_group(event.group_id)
        ):
            return

        received_at = monotonic()
        self._last_inbound[event.group_id] = received_at
        self.ensure_group_name(event.group_id)
        self.start_background()
        try:
            session = await self._get_session(event.group_id)
        except Exception as error:
            if self.fsm.allows_proactive_share():
                await self._report_group_error(event.group_id, event.msg_id, error)
            raise
        if session is None:
            return
        message, _ = session.ingest_event(event, self._hosted_bot_ids)
        if message is not None:
            ingest_timing = (
                Operation("postgres", "group_messages", stage="L0_ingest")
                if self._trace_store is not None
                else None
            )
            ingest_task = self._schedule_write(message, ingest_timing)
            if self._memory_worker is not None and (
                self.profile.memory.enabled
                or self.profile.compaction.enabled
                or self.profile.activity.enabled
            ):
                self._memory_worker.on_messages_updated(
                    self.profile, session.group_id, list(session.buffer)
                )
            if (
                self._memory_worker is not None
                and not message.is_peer_bot
                and (event.sender_card.strip() or event.sender_nickname.strip())
            ):
                self._memory_worker.schedule_alias(
                    self.profile,
                    event.group_id,
                    event.sender_qq,
                    clean_nickname(event.sender_card, event.sender_nickname, max_len=80),
                    event.timestamp,
                )
            if not message.is_peer_bot:
                self._schedule_sticker_collection(event, received_at)
            self._queue_epoch(session)
            session.schedule_trigger(
                message,
                partial(
                    self._run_pipeline,
                    session,
                    received_at,
                    int((monotonic() - received_at) * 1000) if self._trace_store is not None else 0,
                    queued_generation=session.context_generation,
                    ingest_write=(ingest_timing, ingest_task) if ingest_timing else None,
                ),
                slot_utilization=self._slot_utilization(),
            )

    def _schedule_sticker_collection(self, event: RawGroupEvent, now: float) -> None:
        service = self.media_service
        config = self.profile.workspace.media
        group_id = event.group_id
        if (
            service is None
            or not config.sticker_collect_enabled
            or group_id in self._sticker_collections
            or len(self._sticker_collections) >= 4
            or now < self._sticker_collect_after.get(group_id, 0.0)
        ):
            return
        for segment in event.segments:
            if segment.type not in {"image", "mface"}:
                continue
            is_mface = segment.type == "mface"
            if not (is_mface or config.sticker_review_model):
                continue
            url = segment.data.get("url") or segment.data.get("file")
            if isinstance(url, str) and url.startswith(("https://", "http://")):
                break
        else:
            return

        self._sticker_collections.add(group_id)
        self._sticker_collect_after[group_id] = now + config.sticker_collect_cooldown_seconds

        async def collect() -> None:
            try:
                await service.collect_group_sticker(
                    self.profile,
                    group_id,
                    event.sender_qq,
                    url,
                    is_mface=is_mface,
                    review_model_key=config.sticker_review_model or None,
                )
            finally:
                self._sticker_collections.discard(group_id)

        self._start_background(collect(), "sticker_collect")

    async def shutdown(self) -> None:
        self._closing = True
        if self.async_tool_manager is not None:
            await self.async_tool_manager.shutdown()
        if self._dreaming_task is not None:
            self._dreaming_task.cancel()
            await asyncio.gather(self._dreaming_task, return_exceptions=True)
        for task in self._epoch_tasks.values():
            task.cancel()
        await asyncio.gather(*self._epoch_tasks.values(), return_exceptions=True)
        if self.slow_brain is not None:
            await self.slow_brain.shutdown()
        for session in self.sessions.values():
            session.close()
        await asyncio.gather(*(session.wait_closed() for session in self.sessions.values()))
        await asyncio.gather(*self._writes)
        await asyncio.gather(*self._background)
        if self._owns_memory_worker and self._memory_worker is not None:
            await self._memory_worker.shutdown()

    def start_background(self) -> None:
        if self._closing or self.background_started:
            return
        self.background_started = True
        self._start_background(self.emoji_catalog.initialize(), "emoji_catalog")
        if isinstance(self._store, GroupHistoryStore):
            self._start_background(self._warm_group_history(self._store), "group_history_warmup")
        if self._memory_worker is not None and self.profile.memory.enabled:
            self._memory_worker.start_adaptive_jobs(self.profile)
            if self.profile.dreaming_model_key and self.profile.memory.dreaming_mode != "off":
                self._dreaming_task = asyncio.create_task(self._dreaming_loop())
        if self.slow_brain is not None:
            self.slow_brain.start()

    async def _warm_group_history(self, store: GroupHistoryStore) -> None:
        groups = await store.list_history_groups(
            self.profile.bot_id, self.profile.allowed_groups, 24
        )
        for group_id in groups:
            if self._closing:
                break
            try:
                await self._get_session(group_id)
            except Exception as exc:  # noqa: BLE001 - One unavailable group must not block the rest.
                _log.warning(
                    "group_history_warmup_failed",
                    bot_id=self.profile.bot_id,
                    group_id=group_id,
                    error_type=type(exc).__name__,
                )

    async def handle_emoji_like_notice(self, event: EmojiLikeNoticeEvent) -> None:
        if (
            self._closing
            or not self._allows_group(event.group_id)
            or event.self_id != self.profile.self_id
        ):
            return
        session = self.sessions.get(event.group_id)
        if session is not None:
            session.observe_reaction(event)
        if not event.is_add or event.user_qq in self._hosted_bot_ids:
            return
        target = (event.message_id, *event.emoji_key)
        bot_reacted_targets = (target,) if session and target in session.bot_reacted_targets else ()
        await self.emoji_catalog.initialize()
        await self.emoji_catalog.observe_group_reaction(
            event.group_id, event, bot_reacted_targets=bot_reacted_targets
        )

    def _slot_utilization(self) -> float:
        utilization = getattr(self._llm, "slot_utilization", None)
        if utilization is None:
            return 0.0
        profile = self.profile
        model_key = profile.gate_model_key if profile.gate.enabled else profile.chat_model_key
        return float(utilization(model_key)) if model_key else 0.0

    async def run_dreaming_due(
        self, now: datetime | None = None, *, jitter_seconds: float = 0.0
    ) -> bool:
        worker = self._memory_worker
        if (
            worker is None
            or not self.profile.memory.enabled
            or not self.profile.dreaming_model_key
            or self.profile.memory.dreaming_mode == "off"
        ):
            return False
        current = now or datetime.now(UTC)
        local = current.astimezone(ZoneInfo(self.profile.schedule.timezone))
        target = local.replace(
            hour=self.profile.memory.dreaming_hour_local, minute=0, second=0, microsecond=0
        )
        if local < target + timedelta(seconds=jitter_seconds) or self._dreaming_day == local.date():
            return False
        await worker.run_dreaming(
            self.profile,
            {group: list(session.buffer) for group, session in self.sessions.items()},
            at=current,
        )
        self._dreaming_day = local.date()
        return True

    async def _dreaming_loop(self) -> None:
        zone = ZoneInfo(self.profile.schedule.timezone)
        day = None
        jitter = 0.0
        while True:
            local = datetime.now(zone)
            today = local.date()
            if day != today:
                day, jitter = today, uniform(0, 60)
            try:
                await self.run_dreaming_due(local, jitter_seconds=jitter)
            except Exception as exc:  # noqa: BLE001 - Retry maintenance without disrupting replies.
                _log.warning(
                    "memory_dreaming_failed",
                    bot_id=self.profile.bot_id,
                    error_type=type(exc).__name__,
                )
                await asyncio.sleep(60)
                continue
            next_day = today + timedelta(days=1) if self._dreaming_day == today else today
            target = datetime.combine(next_day, time(self.profile.memory.dreaming_hour_local), zone)
            if next_day == today:
                target += timedelta(seconds=jitter)
            await asyncio.sleep(
                max(1, (target.astimezone(UTC) - datetime.now(UTC)).total_seconds())
            )

    def _context_superseded(self, session: GroupSession, generation: int) -> bool:
        return session.context_generation != generation or session.group_id in self._pending_resets

    def gate_stats(self) -> dict[str, int]:
        stats = (
            self._gate_hook.stats(self.profile.bot_id)
            if isinstance(self._gate_hook, ModelGate)
            else {}
        )
        return {**stats, "veto_count": self._veto_count}

    def group_status(self) -> list[dict[str, int | float | str | bool]]:
        rate = self._slot_utilization()
        rows: list[dict[str, int | float | str | bool]] = []
        for session in self.sessions.values():
            status = session.coalescer.status(slot_utilization=rate, scheduled=True)
            name = self._group_names.get(session.group_id)
            rows.append(
                {
                    "group_id": session.group_id,
                    **({"group_name": name} if name else {}),
                    "buffered_messages": len(session.buffer),
                    "estimated_tokens": self._context_size(session),
                    "estimated_input_tokens": self.preview_context(session.group_id)[
                        "total_tokens"
                    ],
                    "coalesce_tier": status.tier,
                    "coalesce_pending": status.pending,
                    "quiet_wait_seconds": status.quiet_wait_seconds,
                    "max_wait_seconds": status.max_wait_seconds,
                    "inbound_rate_per_min": status.inbound_rate_per_min,
                    "rpm_utilization": status.rpm_utilization,
                    "gate_deferred": status.gate_deferred,
                }
            )
        return rows

    def preview_context(self, group_id: int | None = None) -> dict[str, Any]:
        session = (
            self.sessions.get(group_id)
            if group_id is not None
            else next(iter(self.sessions.values()), None)
        )
        history = list(session.buffer) if session else []
        group_id = session.group_id if session else group_id
        decision = self._gate_decisions.get(group_id) if group_id is not None else None
        latest_user = next((message for message in reversed(history) if not message.is_bot), None)
        tools = self._configured_tools()
        memory = self._working_memory(session) if session else WarmMemory()
        snapshot = self._prepare_context(group_id, history, memory, tools)
        return {
            **ContextBuilder.inspect_context(
                self.profile,
                snapshot=snapshot,
                stage="main",
                gate_decision=decision,
                attached_tools=tools,
                force_reply=bool(latest_user and latest_user.is_direct_trigger),
            ),
            "has_session": session is not None,
        }

    @staticmethod
    def _context_size(session: GroupSession) -> int:
        return sum(estimate_tokens(msg.content) for msg in session.buffer) + sum(
            summary.token_estimate for summary in session.summaries
        )

    async def _manual_session(self, group_id: int) -> GroupSession:
        if not self._allows_group(group_id):
            raise KeyError(group_id)
        session = await self._get_session(group_id)
        if session is None:
            raise RuntimeError("Bot runtime is shutting down")
        return session

    async def manual_reset_group_context(
        self, group_id: int, *, clear_hot_memory: bool = False
    ) -> ContextOperationResult:
        store = self._summary_store
        if store is None:
            raise RuntimeError("Context reset requires a summary store")
        session = await self._manual_session(group_id)
        worker = self._memory_worker

        async def save_watermark(watermark: ContextSummary) -> ContextSummary:
            async def persist() -> ContextSummary:
                async with self._write_locks[group_id]:
                    latest = (
                        await self._store.resolve_reset_watermark(watermark)
                        if isinstance(self._store, ResetHistoryStore)
                        else watermark
                    )
                    if worker is None:
                        await store.save_summary(latest)
                    else:
                        await worker.reset_group(
                            self.profile.bot_id,
                            group_id,
                            latest,
                            clear_hot_memory=clear_hot_memory,
                        )
                    return latest

            # Queue the cutoff after previous message writes and ahead of new arrivals.
            return await asyncio.create_task(persist())

        self._pending_resets[group_id] += 1
        event = PipelineEvent(
            self._trace_store, self.profile.bot_id, group_id, "reset", "手动重置 M0"
        )
        try:
            with (
                event.run(),
                event.step("epoch_watermark", clear_hot_memory=clear_hot_memory) as step,
            ):
                result = await self._reset_group_history(session, save_watermark)
                step.detail.update(result.model_dump(mode="json"))
                event.outcome = "CONTEXT_RESET"
        finally:
            self._pending_resets[group_id] -= 1
            if self._pending_resets[group_id] == 0:
                del self._pending_resets[group_id]
        _log.info("manual_context_reset", **result.model_dump(mode="json"))
        return result

    async def _reset_group_history(
        self,
        session: GroupSession,
        save_watermark: Callable[[ContextSummary], Awaitable[ContextSummary]],
    ) -> ContextOperationResult:
        group_id = session.group_id
        async with session.pipeline_lock:
            before_count, before_tokens = len(session.buffer), self._context_size(session)
            evicted = list(session.buffer)
            await session.reset_context_durably(save_watermark)
            self._gate_decisions.pop(group_id, None)
            self._schedule_extraction(group_id, evicted)
            return ContextOperationResult(
                bot_id=self.profile.bot_id,
                group_id=group_id,
                operation="reset",
                status="succeeded",
                before_tokens=before_tokens,
                after_tokens=self._context_size(session),
                cleared_messages=before_count,
                context_generation=session.context_generation,
            )

    async def manual_compact_group_context(self, group_id: int) -> ContextOperationResult:
        store, compactor = self._summary_store, self._compactor
        if store is None or compactor is None:
            raise RuntimeError("Context compaction requires a summary store and compactor")
        session = await self._manual_session(group_id)
        event = PipelineEvent(
            self._trace_store, self.profile.bot_id, group_id, "epoch", "手动压缩 M0"
        )
        with event.run():
            async with session.pipeline_lock:
                return await self._compact_group_history(session, compactor, store, event)

    async def _compact_group_history(
        self,
        session: GroupSession,
        compactor: ContextCompactor,
        store: SummaryStore,
        event: PipelineEvent,
    ) -> ContextOperationResult:
        group_id = session.group_id
        with event.step("epoch_compact", trigger="manual") as step:
            before_count, before_tokens = len(session.buffer), self._context_size(session)
            messages, summaries = session.snapshot_for_manual_compaction()
            if isinstance(compactor, DefaultContextCompactor):
                outcome = await compactor.compact_epoch(
                    self.profile, group_id, messages, summaries, force=True
                )
            else:
                outcome = await compactor.compact_with_outcome(
                    self.profile, group_id, messages, summaries
                )
            step.detail.update(
                messages=len(messages),
                **compaction_trace_detail(outcome, self.profile.worker_model_key),
            )
            if outcome.summary is None:
                step.status = "filtered"
        summary = outcome.summary
        if summary is not None:
            await self._commit_traced_epoch(session, outcome, store, event)
        event.outcome = "COMPACTED" if summary else "COMPACTION_SKIPPED"
        return ContextOperationResult(
            bot_id=self.profile.bot_id,
            group_id=group_id,
            operation="compact",
            status=outcome.status,
            attempts=outcome.attempts,
            before_tokens=before_tokens,
            after_tokens=self._context_size(session),
            cleared_messages=max(0, before_count - len(session.buffer)),
            summary_preview=summary.summary_text[:2000] if summary is not None else "",
            context_generation=session.context_generation,
        )

    def _queue_epoch(self, session: GroupSession) -> None:
        compactor, store = self._compactor, self._summary_store
        group_id = session.group_id
        if (
            self._closing
            or group_id in self._epoch_tasks
            or store is None
            or not isinstance(compactor, DefaultContextCompactor)
        ):
            return
        messages = list(session.buffer)
        if not compactor.should_compact_epoch(self.profile, messages, session.summaries):
            return
        generation = session.context_generation
        summaries = tuple(session.summaries)

        async def compact() -> None:
            event = PipelineEvent(
                self._trace_store,
                self.profile.bot_id,
                group_id,
                "epoch",
                "自动 Epoch 压缩",
                source_msg_id=messages[-1].last_msg_id if messages else "",
            )
            try:
                with event.run():
                    event.outcome = "COMPACTION_SKIPPED"
                    with event.step(
                        "epoch_compact", trigger="threshold", messages=len(messages)
                    ) as step:
                        outcome = await compactor.compact_epoch(
                            self.profile, group_id, messages, summaries
                        )
                        step.detail.update(
                            compaction_trace_detail(outcome, self.profile.worker_model_key)
                        )
                        if outcome.summary is None:
                            step.status = "filtered"
                    if outcome.summary is not None or outcome.status == "reset_required":
                        async with session.pipeline_lock:
                            if (
                                self._context_superseded(session, generation)
                                or tuple(session.summaries) != summaries
                            ):
                                return
                            if outcome.summary is not None:
                                await self._commit_traced_epoch(session, outcome, store, event)
                                event.outcome = "COMPACTED"
                            else:
                                with event.step(
                                    "epoch_watermark", trigger="compaction_failed"
                                ) as reset:
                                    if await self._reset_failed_epoch(session, messages, store):
                                        event.outcome = "CONTEXT_RESET"
                                    else:
                                        reset.status = "skipped"
                                        reset.detail["reason"] = "new_arrivals"
            except Exception as exc:  # noqa: BLE001 - The current epoch remains usable on failure.
                _log.warning(
                    "context_epoch_failed",
                    bot_id=self.profile.bot_id,
                    group_id=group_id,
                    error_type=type(exc).__name__,
                )
            finally:
                self._epoch_tasks.pop(group_id, None)

        task = asyncio.create_task(compact())
        self._epoch_tasks[group_id] = task

    async def _reset_failed_epoch(
        self, session: GroupSession, messages: Sequence[NormalizedMessage], store: SummaryStore
    ) -> bool:
        snapshot = {message.msg_id for message in messages}
        evicted = list(session.buffer)
        if any(message.msg_id not in snapshot for message in evicted):
            return False

        async def save(watermark: ContextSummary) -> ContextSummary:
            async with self._write_locks[session.group_id]:
                if isinstance(self._store, ResetHistoryStore):
                    watermark = await self._store.resolve_reset_watermark(watermark)
                if self._memory_worker is not None:
                    await self._memory_worker.reset_group(
                        self.profile.bot_id, session.group_id, watermark, clear_hot_memory=False
                    )
                else:
                    await store.save_summary(watermark)
                return watermark

        await session.reset_context_durably(save)
        self._gate_decisions.pop(session.group_id, None)
        self._schedule_extraction(session.group_id, evicted)
        return True

    async def _commit_traced_epoch(
        self,
        session: GroupSession,
        outcome: CompactionOutcome,
        store: SummaryStore,
        event: PipelineEvent,
    ) -> None:
        summary = outcome.summary
        with event.step(
            "epoch_commit",
            evicted=len(outcome.evicted_messages),
            summary_preview=summary.summary_text[:4000] if summary else "",
        ) as step:
            await self._apply_epoch(session, outcome, store)
            step.detail["remaining_messages"] = len(session.buffer)

    async def _apply_epoch(
        self, session: GroupSession, outcome: CompactionOutcome, store: SummaryStore
    ) -> None:
        summary = outcome.summary
        compactor = self._compactor
        if summary is None or compactor is None:
            return
        async with self._write_locks[session.group_id]:
            await store.save_summary(summary)
        before = list(session.buffer)
        ordered, uncovered = compactor.merge_restored_context([*session.summaries, summary], before)
        session.summaries = [item for item in ordered if item.summary_text]
        session.buffer.clear()
        session.buffer.extend(uncovered)
        session.prune_message_reactions()
        if self._memory_worker is not None:
            self._memory_worker.seed_summaries(
                self.profile.bot_id, session.group_id, session.summaries
            )
        if outcome.evicted_messages:
            self._schedule_extraction(session.group_id, outcome.evicted_messages)

    def _schedule_extraction(self, group_id: int, messages: Sequence[NormalizedMessage]) -> None:
        if self._memory_worker is not None:
            self._memory_worker.schedule_extraction(self.profile, group_id, messages)

    async def _get_session(self, group_id: int) -> GroupSession | None:
        if (session := self.sessions.get(group_id)) is not None:
            return session
        lock = self._initializing.setdefault(group_id, asyncio.Lock())
        async with lock:
            if self._closing:
                return None
            if (session := self.sessions.get(group_id)) is not None:
                return session

            summaries = await self._restore_summaries(group_id)
            reset_marker = max(
                (summary for summary in summaries if not summary.summary_text),
                key=lambda summary: summary.created_at,
                default=None,
            )
            session = GroupSession(self.profile, group_id, self._gate_hook)
            limit = session.buffer.maxlen or self.profile.ring_buffer_size
            if isinstance(self._store, ResetHistoryStore):
                history = await self._store.load_recent_messages_after_reset(
                    self.profile.bot_id, group_id, reset_marker, limit=limit
                )
                history_after_reset = reset_marker is not None
            else:
                history = await self._store.load_recent_messages(
                    self.profile.bot_id, group_id, limit=limit
                )
                history_after_reset = False
            if self._closing:
                return None
            # PostgreSQL stores each arrival, while peer status depends on current hosting.
            restored = []
            for message in history:
                is_peer = not message.is_bot and message.sender_qq in self._hosted_bot_ids
                if message.is_peer_bot != is_peer:
                    message = message.model_copy(update={"is_peer_bot": is_peer})
                restored.append(message)
            session.warmup(
                restored,
                summaries,
                compactor=self._compactor,
                history_after_reset=history_after_reset,
            )
            self._write_locks[group_id] = asyncio.Lock()
            self.sessions[group_id] = session
            self._initializing.pop(group_id)
            if self._memory_worker is not None:
                if session.summaries:
                    self._memory_worker.seed_summaries(
                        self.profile.bot_id, group_id, session.summaries
                    )
                if self.profile.memory.enabled or self.profile.activity.enabled:
                    self._memory_worker.schedule_warmup(self.profile, group_id, session.buffer)
            return session

    async def _restore_summaries(self, group_id: int) -> list[ContextSummary]:
        if self._summary_store is None:
            return []
        try:
            return await self._summary_store.load_recent_summaries(
                self.profile.bot_id, group_id, limit=self.profile.compaction.max_persisted_summaries
            )
        except Exception as exc:
            _log.warning(
                "context_summary_restore_failed",
                bot_id=self.profile.bot_id,
                group_id=group_id,
                error_type=type(exc).__name__,
            )
            raise

    def _schedule_write(
        self, message: NormalizedMessage, timing: Operation | None = None
    ) -> asyncio.Task[None]:
        timing = timing or start_operation("postgres", "group_messages", stage="archive")
        if timing:
            timing.data.update(
                msg_id=message.msg_id,
                event_kind=message.event_kind,
                write_record={
                    **message.model_dump(
                        mode="json",
                        include={
                            "bot_id",
                            "msg_id",
                            "sender_alias",
                            "content",
                            "reply_to_msg_id",
                            "is_bot",
                            "created_at",
                            "event_kind",
                        },
                    ),
                    "group_id": str(message.group_id),
                    "sender_qq": str(message.sender_qq),
                },
            )
        task = asyncio.create_task(self._persist_message(message, timing))
        self._writes.add(task)
        task.add_done_callback(self._writes.discard)
        track_write(task)
        return task

    async def _persist_message(self, message: NormalizedMessage, timing: Operation | None) -> None:
        # Preserve insertion order when arrivals share a OneBot timestamp.
        async with self._write_locks[message.group_id]:
            try:
                if timing:
                    timing.mark("write_started")
                row_id = await self._store.save_message(message)
            except Exception as exc:  # noqa: BLE001 - Keep store failures off the chat path.
                if timing:
                    timing.finish("error", error_type=type(exc).__name__)
                _log.warning(
                    "group_message_write_failed",
                    bot_id=message.bot_id,
                    group_id=message.group_id,
                    error_type=type(exc).__name__,
                )
            else:
                if timing:
                    if row_id is False:
                        timing.data["write_result"] = "duplicate"
                    elif row_id is not None:
                        timing.data["row_id"] = str(row_id)
                    timing.finish()

    async def _run_pipeline(
        self,
        session: GroupSession,
        received_at: float,
        ingested_ms: int,
        trigger_message: NormalizedMessage,
        *,
        queued_generation: int,
        ingest_write: tuple[Operation, asyncio.Task[None]] | None = None,
    ) -> None:
        ingest_detail = (
            {
                "msg_id": trigger_message.msg_id,
                "last_msg_id": trigger_message.last_msg_id,
                "sender_alias": trigger_message.sender_alias,
                "is_at_bot": trigger_message.is_at_bot,
                "is_reply_to_bot": trigger_message.is_reply_to_bot,
                "mentions_bot_name": trigger_message.mentions_bot_name,
                "addresses_bot": trigger_message.addresses_bot,
                "is_peer_bot": trigger_message.is_peer_bot,
                "reply_to_msg_id": trigger_message.reply_to_msg_id,
                "buffer_size": len(session.buffer),
                "ring_buffer_limit": session.buffer.maxlen,
                "seq": session.seq,
            }
            if self._trace_store is not None
            else None
        )
        trace = _TurnTrace(
            self._trace_store is not None,
            trigger_message,
            received_at,
            ingested_ms,
            self.fsm.current_state(),
            ingest_detail=ingest_detail,
        )
        writes: list[asyncio.Task[None]] = []
        if trace.trace is not None and ingest_write is not None:
            trace.trace.operations.append(ingest_write[0].data)
            writes.append(ingest_write[1])
        try:
            with capture_operations(
                trace.trace.operations if trace.trace else None, writes if trace.trace else None
            ):
                await self._run_traced_decision(
                    session, trigger_message, received_at, queued_generation, trace
                )
        finally:
            if trace.trace is not None and self._trace_store is not None:
                self._start_background(
                    self._publish_turn_trace(trace, trace.trace, self._trace_store, writes),
                    "pipeline_trace",
                )
            else:
                trace.log()

    async def _run_traced_decision(
        self,
        session: GroupSession,
        trigger_message: NormalizedMessage,
        received_at: float,
        queued_generation: int,
        trace: _TurnTrace,
    ) -> None:
        outcome = "CANCELLED"
        coalesced_at = monotonic()
        try:
            async with session.pipeline_lock:
                trace.fsm_state = self.fsm.current_state()
                wait_ms = max(0, int((coalesced_at - received_at) * 1000))
                coalesce = session.running_window or session.coalescer.status(
                    slot_utilization=self._slot_utilization()
                )
                trace.start("L0_coalesce")
                trace.end(
                    latency_ms=max(0, wait_ms - trace.ingested_ms),
                    offset_ms=trace.ingested_ms,
                    tier=coalesce.tier,
                    inbound_rate_per_min=coalesce.inbound_rate_per_min,
                    quiet_wait_seconds=coalesce.quiet_wait_seconds,
                    max_wait_seconds=coalesce.max_wait_seconds,
                    lock_wait_ms=max(0, int((monotonic() - coalesced_at) * 1000)),
                )
                trace.set_step_detail("L0_ingest", debounce_wait_ms=wait_ms)
                if session.group_id in self._pending_resets or (
                    queued_generation != session.context_generation
                    and not any(
                        trigger_message.last_msg_id in (msg.msg_id, msg.last_msg_id)
                        for msg in session.buffer
                    )
                ):
                    outcome = "CONTEXT_RESET"
                else:
                    outcome = await self._process_trigger(session, trigger_message, trace)
        except Exception as error:
            if session.group_id in self._pending_resets:
                outcome = "CONTEXT_RESET"
                trace.end("skipped", reason="context_reset")
            else:
                outcome = "ERROR"
                trace.end("error", error_type=type(error).__name__)
                if self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]:
                    await self._report_group_error(
                        session.group_id, trigger_message.last_msg_id, error
                    )
                raise
        finally:
            self._veto_count += int(trace.vetoed)
            if (audit := trace.audit_record) is not None:
                audit.stale_action = outcome
                trace.start("archive")
                self._finish_audit(audit, received_at)
                trace.end(queued=True)
            trace.finish(outcome)

    async def _publish_turn_trace(
        self,
        turn: _TurnTrace,
        trace: PipelineTrace,
        store: PipelineTraceStore,
        writes: list[asyncio.Task[None]],
    ) -> None:
        if writes:
            await asyncio.gather(*writes, return_exceptions=True)
        archives = [item for item in trace.operations if item["stage"] == "archive"]
        try:
            if archives:
                archive = next(step for step in trace.steps if step.stage == "archive")
                archive.status = (
                    "error" if any(item["status"] == "error" for item in archives) else "ok"
                )
                offsets = [
                    (datetime.fromisoformat(item["started_at"]) - trace.started_at).total_seconds()
                    * 1000
                    for item in archives
                ]
                finished = [
                    start + item["marks"].get("finished", 0)
                    for start, item in zip(offsets, archives, strict=True)
                ]
                archive.offset_ms = max(0, round(min(offsets)))
                archive.latency_ms = max(0, round(max(finished) - min(offsets)))
                trace.total_latency_ms = max(trace.total_latency_ms, round(max(finished)))
                archive.detail = {
                    "completed_writes": sum(
                        item["status"] == "ok" and item.get("write_result") != "duplicate"
                        for item in archives
                    ),
                    "duplicate_writes": sum(
                        item.get("write_result") == "duplicate" for item in archives
                    ),
                    "failed_writes": sum(item["status"] == "error" for item in archives),
                }
            store.record(trace)
        finally:
            turn.log()

    def _configured_tools(self) -> list[ToolDefinition]:
        profile = self.profile
        tools = (
            self._tool_registry.resolve_definitions(profile, profile.enabled_tools)
            if self._tool_registry is not None
            else []
        )
        tools = [tool for tool in tools if tool.name != _DEEP_RECALL.name]
        if (
            profile.memory.enabled
            and profile.memory.deep_recall_mode == "tool"
            and self._memory_worker is not None
        ):
            tools.append(_DEEP_RECALL)
        return sorted(tools, key=lambda tool: tool.name)

    def _prepare_context(
        self,
        group_id: int | None,
        history: list[NormalizedMessage],
        memory: WarmMemory,
        tools: Sequence[ToolDefinition],
        *,
        now: datetime | None = None,
    ) -> ContextSnapshot:
        session = self.sessions.get(group_id) if group_id is not None else None
        return ContextBuilder.prepare(
            self.profile,
            history,
            now,
            group_id=group_id,
            warm_memory=memory,
            token_budget=self.profile.compaction.input_token_budget
            if self.profile.compaction.enabled
            else None,
            attached_tools=tools,
            message_reactions=session.message_reactions if session else None,
            reaction_label=self.emoji_catalog.reaction_label,
        )

    async def _process_trigger(
        self, session: GroupSession, trigger: NormalizedMessage, trace: _TurnTrace
    ) -> str:
        profile = self.profile
        group_id = session.group_id
        generation = session.context_generation
        forced_reply = trigger.is_direct_trigger
        rate = self._slot_utilization()
        allowed, reason = session.evaluate_l1a_gate(
            trigger,
            monotonic(),
            fsm_state=trace.fsm_state,
            slot_utilization=rate,
        )
        if allowed:
            reason = (
                "forced_trigger"
                if forced_reply
                else "model_gate"
                if profile.gate.enabled
                else "gate_disabled"
            )
        trace.start("L1a_rule_gate")
        trace.end(
            "ok" if allowed else "filtered",
            allowed=allowed,
            reason=reason,
            next_step=("L1b_model_gate" if reason == "model_gate" else "L2_context_build")
            if allowed
            else None,
            forced_reply=forced_reply,
            is_at_bot=trigger.is_at_bot,
            is_reply_to_bot=trigger.is_reply_to_bot,
            mentions_bot_name=trigger.mentions_bot_name,
            fsm_state=trace.fsm_state,
            addresses_bot=trigger.addresses_bot,
            rpm_utilization=rate,
            trigger_mode=profile.trigger_mode,
        )
        if not allowed and reason != "provider_rpm_limit":
            return "FILTERED"

        audit = AuditRecord(
            bot_id=profile.bot_id,
            group_id=group_id,
            context_snapshot=[],
            gate_output={
                "allowed": allowed,
                "l1a_reason": reason,
                "reason": reason,
                "forced_reply": forced_reply,
            },
            main_vetoed=False,
            final_reply=None,
            stale_action="",
            latency_ms=0,
            created_at=datetime.now(UTC),
        )
        trace.audit_record = audit
        if not allowed:
            audit.action_type = ActionType.SILENT
            return "FILTERED"

        history = list(session.buffer)
        if forced_reply and all(message.msg_id != trigger.msg_id for message in history):
            history.insert(0, trigger)
        trigger_seq = session.seq
        trace.start("hot_memory_and_tools")
        worker = self._memory_worker
        on_demand_recalled = False
        if (
            profile.memory.enabled
            and profile.memory.on_demand_recall_enabled
            and worker is not None
        ):
            await worker.recall_on_demand(profile, group_id, trigger, history)
            on_demand_recalled = True
            if self._context_superseded(session, generation):
                trace.end("skipped", on_demand_recalled=True, reason="context_reset")
                return "CONTEXT_RESET"
        memory = self._working_memory(session)
        if self.media_service is not None and profile.workspace.media.recall_limit:
            try:
                async with asyncio.timeout(0.45):
                    recalled = await self.media_service.recall_for_group(
                        profile.bot_id,
                        group_id,
                        history,
                        limit=profile.workspace.media.recall_limit,
                    )
                memory = memory.model_copy(update={"recalled_media": recalled})
            except Exception as exc:  # noqa: BLE001 - Keep media recall independent of the reply.
                _log.warning(
                    "media_recall_failed", bot_id=profile.bot_id, error_type=type(exc).__name__
                )
            if self._context_superseded(session, generation):
                trace.end("skipped", reason="context_reset")
                return "CONTEXT_RESET"
        tools = self._configured_tools()
        recall_trace = (
            worker.last_recall_trace(profile.bot_id, group_id)
            if on_demand_recalled and worker is not None and hasattr(worker, "last_recall_trace")
            else None
        )
        trace.end(
            attached_tools=[tool.name for tool in tools],
            enabled_tools=list(profile.enabled_tools),
            warm=True,
            memory_enabled=profile.memory.enabled,
            on_demand_recalled=on_demand_recalled,
            compaction_enabled=profile.compaction.enabled,
            summaries_count=len(memory.summaries),
            impressions_count=len(memory.impressions),
            notes_count=len(memory.scratchpad),
            inspiration_count=len(memory.inspirations),
            workspace_files_count=len(memory.workspace_files),
            recalled_media_count=len(memory.recalled_media),
            threads_count=len(memory.threads),
            impression_users=[item.nickname for item in memory.impressions[:8]],
            impressions=[
                {
                    "nickname": item.nickname,
                    "user_qq": item.user_qq,
                    "summary": item.impression_summary[:180],
                }
                for item in memory.impressions[:10]
            ],
            note_previews=[item.summary_text[:80] for item in memory.scratchpad[:5]],
            scratchpad_items=[
                {
                    "origin": item.origin,
                    "summary_text": item.summary_text[:180],
                    "source_node_id": item.source_node_id,
                    "cue_terms": list(item.cue_terms[:6]),
                }
                for item in memory.scratchpad[:20]
            ],
            summary_previews=[item.summary_text[:180] for item in memory.summaries[:3]],
            inspiration_previews=[item.summary[:120] for item in memory.inspirations[:4]],
            workspace_files=[item.rel_path for item in memory.workspace_files[:8]],
            recalled_media=[
                {
                    "id": str(asset.id),
                    "asset_kind": asset.asset_kind,
                    "caption": asset.caption[:180],
                    "usage_hint": asset.usage_hint[:150],
                    "share_count": asset.share_count,
                }
                for asset in memory.recalled_media
            ],
            recall_trace=recall_trace,
        )
        trace.start("shared_context")
        context_time = datetime.now(UTC)
        snapshot = self._prepare_context(group_id, history, memory, tools, now=context_time)
        trace.end(history_messages=len(history), attached_tools=[tool.name for tool in tools])
        decision = None
        receipts: list[GateReactionReceipt] = []
        if not forced_reply and profile.gate.enabled:
            gate_context = snapshot.build_messages(
                profile,
                stage="gate",
                is_reply_to_bot=trigger.is_reply_to_bot,
            )
            decision = await self._evaluate_gate(
                session, trigger, history, gate_context, snapshot, tools, trace
            )
            if self._context_superseded(session, generation):
                return "CONTEXT_RESET"
            self._gate_decisions[group_id] = decision
            audit.gate_output.update(decision.model_dump(mode="json"))
            if profile.gate.enable_gate_reactions and decision.react_intents:
                receipts, reactions = await self._apply_gate_reactions(
                    session, decision, snapshot.reaction_targets, generation, trace
                )
                audit.gate_output["reactions"] = [r.model_dump(mode="json") for r in receipts]
                if self._context_superseded(session, generation):
                    return "CONTEXT_RESET"
                if reactions:
                    self._queue_epoch(session)
                    history.extend(reactions)
                    snapshot = self._prepare_context(
                        group_id, history, memory, tools, now=context_time
                    )
            if not decision.speak:
                audit.context_snapshot = [message.model_dump() for message in gate_context]
                if sent := next(
                    (receipt for receipt in reversed(receipts) if receipt.status == "sent"), None
                ):
                    audit.action_type = ActionType.REACT
                    audit.target_msg_id = sent.target_msg_id
                    audit.emoji_id = sent.emoji_id
                    return "GATE_REACT"
                if attempted := next(
                    (receipt for receipt in reversed(receipts) if receipt.emoji_id), None
                ):
                    audit.action_type = ActionType.REACT
                    audit.target_msg_id = attempted.target_msg_id
                    audit.emoji_id = attempted.emoji_id
                else:
                    audit.action_type = ActionType.SILENT
                return "GATE_REACT_FAILED" if receipts else "GATE_SILENT"
        else:
            trace.start("L1b_model_gate")
            trace.end("skipped", skip_reason=reason)

        trace.start("L2_context_build")
        deep_recall_note: str | None = None
        async_manager = self.async_tool_manager
        tool_acks = async_manager.acknowledgements if async_manager is not None else {}
        allow_autonomous_draw = bool(
            async_manager and async_manager.autonomous_draw_ready(group_id)
        )
        remaining_reactions = profile.reaction_cooldown.max_per_turn - sum(
            receipt.status in {"sent", "failed"} for receipt in receipts
        )
        reaction_whitelist: tuple[EmojiCatalogEntry, ...] = ()
        reactions_enabled = False
        if (
            remaining_reactions > 0
            and snapshot.reaction_targets
            and session.reaction_budget_available()
        ):
            await self.emoji_catalog.initialize()
            reaction_whitelist = self.emoji_catalog.group_whitelist(
                group_id,
                limit=profile.emoji_catalog.whitelist_limit,
                excluded_keys=session.cooling_reaction_emojis(),
            )

        native_actions = NativeL2Actions() if profile.action_protocol == "native_tools" else None
        native_tools = (
            build_l2_native_tools(
                profile,
                enable_react=bool(reaction_whitelist),
                reaction_whitelist=reaction_whitelist,
                allow_recall_action=worker is not None
                and profile.memory.deep_recall_mode == "action",
                recalled_media=bool(memory.recalled_media),
                async_tools=tuple(tool_acks),
                allow_autonomous_draw=allow_autonomous_draw,
                force_reply=forced_reply,
            )
            if native_actions is not None
            else []
        )

        def build_context(
            *,
            tool_facts: Sequence[ToolExecutionResult] = (),
            include_tools: bool = True,
            forced_reply_retry: bool = False,
            plain_text_followup: bool = False,
        ) -> list[ChatMessage]:
            nonlocal reactions_enabled
            context = snapshot if include_tools else snapshot.without_tools()
            request = context.build_messages(
                profile,
                stage="main",
                gate_decision=decision,
                force_reply=forced_reply,
                enable_react=bool(reaction_whitelist),
                reaction_whitelist=reaction_whitelist,
                tool_facts=tool_facts,
                forced_reply_retry=forced_reply_retry,
                allow_recall_action=worker is not None,
                deep_recall_note=deep_recall_note,
                metadata_echo_warning=session.recent_metadata_echo,
                async_tools=tuple(tool_acks),
                allow_autonomous_draw=allow_autonomous_draw,
                plain_text_followup=plain_text_followup,
                now=context_time,
            )
            tail = request[-1].content.removeprefix(context.zone_d1)
            reactions_enabled = bool(reaction_whitelist) and REACTION_WHITELIST_HEADER in tail
            return request

        def inspect_request(
            request: list[ChatMessage],
            *,
            include_tools: bool = True,
            attached: Sequence[ToolDefinition] = (),
        ) -> dict[str, Any] | None:
            if trace.trace is None:
                return None
            inspected = ContextBuilder.inspect_context(
                profile,
                snapshot=snapshot if include_tools else snapshot.without_tools(),
                stage="main",
                gate_decision=decision,
                attached_tools=attached,
                request_messages=request,
            )
            trace.trace.request_context = inspected
            return inspected

        chat_messages = build_context()
        inspected = inspect_request(chat_messages, attached=[*tools, *native_tools])
        trace.end(
            turns=len(chat_messages),
            history_messages=len(history),
            roster=build_roster(history)[:12],
            estimated_usage=inspected["total_tokens"] if inspected else None,
            budget_limit=inspected["budget_tokens"] if inspected else None,
            tool_usage=inspected["tool_tokens"] if inspected else 0,
            prompt_style=profile.prompt_style,
            action_protocol=profile.action_protocol,
            forced_reply=forced_reply,
            reaction_count=sum(receipt.status == "sent" for receipt in receipts),
            section_usage={
                section["name"]: section["tokens"] for section in inspected["system_sections"]
            }
            if inspected
            else {},
        )

        trace.start("main_llm")
        result, facts, native_calls = await self._complete_with_tools(
            session,
            history,
            chat_messages,
            tools,
            lambda facts, include_tools: build_context(
                tool_facts=facts,
                include_tools=include_tools,
                plain_text_followup=not include_tools,
            ),
            lambda: not self._context_superseded(session, generation),
            native_tools=native_tools,
            native_actions=native_actions,
        )
        process_output = partial(
            process_llm_output,
            recent_bot_replies=[]
            if forced_reply
            else [
                message.content
                for message in history
                if message.is_bot and message.event_kind == "message"
            ],
            similarity_threshold=profile.reply_similarity_threshold,
            max_bubbles=profile.reply_max_bubbles,
            note_max_chars=profile.memory.note_max_chars,
            think_max_chars=profile.memory.associative_hint_max_chars,
            async_tool_acks=tool_acks,
            strict=profile.prompt_style == "strict",
            split_lines=True,
            native_actions=native_actions,
        )
        processed = process_output(result.content, enable_react=reactions_enabled)
        recall_detail: dict[str, Any] = {}
        native_followup = False
        if (
            profile.memory.enabled
            and profile.memory.deep_recall_mode == "action"
            and worker is not None
            and (recall_query := processed.recall_query)
            and not self._context_superseded(session, generation)
        ):
            timing = start_operation("tool", "deep_recall_action")
            hits, error = await self._search_deep_memory(worker, group_id, recall_query, history)
            if timing:
                timing.finish("error" if error else "ok", hits=len(hits), error_type=error)
            recall_detail = {
                "deep_recall_action_query": recall_query,
                "deep_recall_action_hits": len(hits),
                "deep_recall_action_error": error,
                "deep_recall_reinvoked": False,
            }
            if self._context_superseded(session, generation):
                trace.end("skipped", reason="context_reset", **recall_detail)
                return "CONTEXT_RESET"
            memory = self._working_memory(session).model_copy(
                update={"recalled_media": memory.recalled_media}
            )
            snapshot = self._prepare_context(group_id, history, memory, tools, now=context_time)
            deep_recall_note = (
                "深度记忆检索失败。" if error else f"已完成深度记忆检索，命中 {len(hits)} 条。"
            ) + "请根据当前 <working_memory> 和对话直接回复，缺少的事实请如实说明。"
            recall_tools: list[ToolDefinition] = []
            if native_actions is not None:
                native_actions.recall_query = None
                if labels := native_actions.reply_facts():
                    native_followup = True
                    facts.insert(0, _native_reply_fact(labels))
                else:
                    recall_tools = [tool for tool in native_tools if tool.name != "recall_memory"]
            else:
                deep_recall_note += "禁止再次输出 <|tool:recall:...|>。"
            deep_recall_note += f"查询：{escape(recall_query, quote=False)}"
            include_tools = native_actions is None
            chat_messages = build_context(
                tool_facts=facts,
                include_tools=include_tools,
                plain_text_followup=native_actions is not None and not recall_tools,
            )
            inspected = inspect_request(
                chat_messages,
                include_tools=include_tools,
                attached=tools if include_tools else recall_tools,
            )
            result = await self._llm.chat_completion(
                profile.chat_model_key,
                chat_messages,
                session_id=session.llm_session_id,
                **({"tools": recall_tools} if recall_tools else {}),
            )
            if native_actions is not None:
                native_calls.extend(
                    self._collect_l2_actions(native_actions, recall_tools, result.tool_calls)
                )
            recall_detail["deep_recall_reinvoked"] = True
            processed = process_output(result.content, enable_react=reactions_enabled)
        if (
            native_actions is not None
            and not native_followup
            and not result.content.strip()
            and (labels := native_actions.reply_facts())
            and not self._context_superseded(session, generation)
        ):
            native_followup = True
            facts.insert(0, _native_reply_fact(labels))
            chat_messages = build_context(
                tool_facts=facts,
                include_tools=False,
                plain_text_followup=True,
            )
            inspected = inspect_request(chat_messages, include_tools=False)
            result = await self._llm.chat_completion(
                profile.chat_model_key, chat_messages, session_id=session.llm_session_id
            )
            processed = process_output(result.content, enable_react=False)
        native_terminal = native_actions is not None and (
            processed.action.action is ActionType.REACT
            or type(native_actions.media_asset_id) is int
        )
        retried = bool(
            forced_reply
            and _missing_reply(processed)
            and not native_followup
            and not native_terminal
            and not self._context_superseded(session, generation)
        )
        if retried:
            chat_messages = build_context(
                tool_facts=facts,
                forced_reply_retry=True,
                include_tools=False,
                plain_text_followup=True,
            )
            inspected = inspect_request(chat_messages, include_tools=False)
            result = await self._llm.chat_completion(
                profile.chat_model_key, chat_messages, session_id=session.llm_session_id
            )
            processed = process_output(result.content, enable_react=reactions_enabled)
        if (retried or recall_detail or native_followup) and inspected:
            trace.set_step_detail(
                "L2_context_build",
                turns=len(chat_messages),
                estimated_usage=inspected["total_tokens"],
                tool_usage=inspected["tool_tokens"],
            )
        empty_after_retry = forced_reply and _missing_reply(processed) and not native_terminal
        fallback = profile.empty_reply_fallback.strip() if empty_after_retry else ""
        trace.end(
            model=result.model,
            model_slot=profile.chat_model_key,
            prompt_usage=result.prompt_tokens,
            completion_usage=result.completion_tokens,
            llm_latency_ms=result.latency_ms,
            output_chars=len(result.content),
            raw_output_preview=result.content[:600],
            forced_reply_retried=retried,
            forced_reply_fallback=bool(fallback),
            native_text_followup=native_followup,
            tool_calls=list(
                dict.fromkeys(call.name for call in [*native_calls, *result.tool_calls])
            ),
            tool_results=[fact.model_dump(mode="json") for fact in facts],
            **recall_detail,
        )
        if self._context_superseded(session, generation):
            return "CONTEXT_RESET"
        if not self.fsm.allows_ambient_reply(addressed=forced_reply)[0]:
            return "FSM_SLEEPING"
        trace.start("postprocess")
        session.recent_metadata_echo = processed.stripped_metadata
        if empty_after_retry:
            processed = (
                process_output(fallback, enable_react=False)
                if fallback
                else PostProcessResult(content="", vetoed=True)
            )
        asset_id = native_actions.media_asset_id if native_actions is not None else None
        reply_text, media = await self._resolve_media(
            processed.content,
            group_id,
            asset_id=asset_id if type(asset_id) is int else None,
        )
        jobs = tuple(job for job in processed.async_tools if job.name in tool_acks)
        admitted = (
            tuple(job for job in jobs if async_manager.can_submit(group_id, job))
            if async_manager is not None
            else ()
        )
        if jobs and not admitted:
            reply_text, media = "这个任务现在排满了，等会儿再试吧。", None
        elif admitted and not (reply_text or media):
            reply_text = " ".join(tool_acks[job.name] for job in admitted)
        if admitted and len(admitted) < len(jobs):
            reply_text = (reply_text + " 还有一项任务现在排满了。").strip()
        if self._context_superseded(session, generation):
            trace.end("skipped", reason="context_reset", action_protocol=profile.action_protocol)
            return "CONTEXT_RESET"
        if (processed.content or asset_id is not None) and not (reply_text or media):
            trace.end(
                "filtered", reason="media_unavailable", action_protocol=profile.action_protocol
            )
            return "MEDIA_REJECTED"
        action_type = processed.action.action
        audit.context_snapshot = [message.model_dump() for message in chat_messages]
        audit.main_vetoed = processed.vetoed
        audit.action_type = action_type if not processed.vetoed else ActionType.SILENT
        trace.end(
            "filtered" if processed.vetoed or processed.repeated_dropped else "ok",
            action=audit.action_type,
            vetoed=processed.vetoed,
            forced_reply=forced_reply,
            forced_reply_retried=retried,
            forced_reply_fallback=bool(fallback),
            repeated=processed.repeated_dropped,
            max_similarity=processed.max_similarity,
            similarity_threshold=profile.reply_similarity_threshold,
            target_msg_id=processed.action.target_msg_id,
            emoji_id=processed.action.emoji_id,
            action_protocol=profile.action_protocol,
            reactions=[
                {"target_msg_id": reaction.target_msg_id, "emoji_name": reaction.emoji_token}
                for reaction in processed.action.reactions
            ],
            media_asset_id=str(asset_id) if asset_id is not None else None,
            reply_preview=reply_text[:400],
            raw_output_preview=result.content[:600],
            think_hint=processed.think_hint,
            note_text=processed.note_text,
            recall_query=processed.recall_query,
            stripped_metadata=processed.stripped_metadata,
            async_tools=[
                {
                    "name": tool.name,
                    "text": tool.text,
                    "initiator": tool.initiator,
                    "status": (
                        "admitted"
                        if tool in admitted
                        else "disabled"
                        if tool.name not in tool_acks
                        else "queue_full"
                    ),
                }
                for tool in processed.async_tools
            ],
        )
        if action_type in {ActionType.THINK, ActionType.NOTE}:
            self._schedule_output_memory(
                group_id, history, processed.think_hint, processed.note_text
            )
            return "THINK" if action_type is ActionType.THINK else "NOTE"
        if action_type is ActionType.RECALL:
            return "RECALL_IGNORED"
        if action_type is ActionType.REACT:
            trace.start("dispatch")
            action = await self._dispatch_main_reactions(
                session,
                processed.action.reactions,
                snapshot,
                generation,
                reaction_whitelist,
                remaining_reactions,
                audit=audit,
            )
            trace.end(
                "ok"
                if action == "MAIN_REACT"
                else "filtered"
                if action != "MAIN_REACT_FAILED"
                else "error",
                action=action,
                source="main",
                target_msg_id=audit.target_msg_id,
                emoji_id=audit.emoji_id,
            )
            self._schedule_output_memory(
                group_id, history, processed.think_hint, processed.note_text
            )
            return action
        if processed.vetoed or processed.repeated_dropped:
            action = "VETOED" if processed.vetoed else "DROPPED_REPEAT"
            trace.start("L3_stale_check")
            trace.end("skipped", skip_reason=action.lower())
            if processed.vetoed and not empty_after_retry and group_id in profile.debug_groups:
                trace.start("dispatch")
                await self._send_status(
                    group_id,
                    GROUP_SILENCE_NOTICE,
                    "silence_debug",
                    reply_to_msg_id=trigger.last_msg_id,
                )
                trace.end(action="silence_debug", reply_to_msg_id=trigger.last_msg_id)
            return action
        if processed.suppressed_reaction:
            return "MAIN_REACT_BLOCKED"
        if not (reply_text or media):
            raise LLMResponseError("Model returned empty chat output")

        trace.start("L3_stale_check")
        stale = profile.stale_check
        dispatch = evaluate_stale(
            trigger_seq,
            session.seq,
            trigger.last_msg_id,
            stale.direct_max_delta,
            stale.reply_max_delta,
        )
        reply_ref = processed.reply_reference
        requested_reply = snapshot.reply_targets.get(reply_ref or "")
        use_explicit_reply = bool(requested_reply and dispatch.action is not StaleAction.DROP_STALE)
        if use_explicit_reply:
            dispatch = dispatch.model_copy(
                update={"action": StaleAction.SEND_WITH_REPLY, "reply_to_msg_id": requested_reply}
            )
        action = dispatch.action
        audit.stale_action = action
        audit.target_msg_id = dispatch.reply_to_msg_id
        trace.end(
            "filtered" if action is StaleAction.DROP_STALE else "ok",
            trigger_seq=trigger_seq,
            current_seq=session.seq,
            delta=dispatch.delta,
            direct_max_delta=stale.direct_max_delta,
            reply_max_delta=stale.reply_max_delta,
            action=action,
            reply_to_msg_id=dispatch.reply_to_msg_id,
            explicit_reply_reference=reply_ref if use_explicit_reply else None,
        )
        if action is StaleAction.DROP_STALE:
            return action
        trace.start("dispatch")
        dispatched = await self._send_reply(
            session,
            reply_text,
            media,
            dispatch.reply_to_msg_id,
            audit,
            trace,
            forced_reply,
            memory,
        )
        if not dispatched:
            return (
                "CONTEXT_RESET" if self._context_superseded(session, generation) else "FSM_SLEEPING"
            )
        if processed.action.reactions:
            reaction_outcome = await self._dispatch_main_reactions(
                session,
                processed.action.reactions,
                snapshot,
                generation,
                reaction_whitelist,
                remaining_reactions,
            )
            trace.set_step_detail("dispatch", reaction_outcome=reaction_outcome)
        if (
            admitted
            and async_manager is not None
            and not self._context_superseded(session, generation)
        ):
            excerpt = "\n".join(
                f"{message.sender_alias}: {message.content[:200]}"
                for message in history[-8:]
                if not message.is_kairos_notice
            )
            origin_trace_id = trace.trace.trace_id if trace.trace is not None else ""
            submitted_jobs: list[dict[str, Any]] = []
            for job in admitted:
                submitted = async_manager.submit(
                    job,
                    trigger,
                    generation,
                    trigger_seq,
                    excerpt,
                    self.handle_tool_completion,
                    origin_trace_id=origin_trace_id,
                )
                if submitted is not None:
                    submitted_jobs.append(
                        {
                            "job_id": submitted.id,
                            "tool": submitted.tool_name,
                            "initiator": submitted.initiator,
                            "request_text": submitted.request_text,
                            "job_trace_id": f"{submitted.id}-job",
                            "callback_trace_id": f"{submitted.id}-callback",
                        }
                    )
            if submitted_jobs:
                trace.set_step_detail("postprocess", submitted_jobs=submitted_jobs)
                trace.set_step_detail("dispatch", submitted_jobs=submitted_jobs)
        self._schedule_output_memory(group_id, history, processed.think_hint, processed.note_text)
        if audit.final_reply is not None:
            self._record_mentioned_inspirations(
                group_id, memory.inspirations, audit.final_reply, media
            )
        return action

    async def handle_tool_completion(self, job: ToolJobRecord) -> None:
        """Deliver a background result against the group's current context."""
        manager = self.async_tool_manager
        if manager is None or job.bot_id != self.profile.bot_id:
            return
        started_at = datetime.now(UTC)
        started = monotonic()
        outcome = "CANCELLED"
        base_links: dict[str, Any] = {
            "job_id": job.id,
            "tool": job.tool_name,
            "initiator": job.initiator,
            "origin_msg_id": job.origin_msg_id,
            "origin_trace_id": job.origin_trace_id or None,
            "job_trace_id": f"{job.id}-job",
        }
        detail: dict[str, Any] = dict(base_links)
        steps: list[PipelineStep] = []
        operations: list[dict[str, Any]] = []
        callback_request_context: dict[str, Any] | None = None
        session = self.sessions.get(job.group_id)
        try:
            if session is None:
                if job.delivered_msg_id is None:
                    await manager.suppress_delivery(job)
                return
            with capture_operations(operations):
                async with session.pipeline_lock:
                    if job.delivered_msg_id is not None:
                        outcome = "ALREADY_DELIVERED"
                        return
                    if job.status not in {"succeeded", "failed"}:
                        return
                    if self._closing or self._context_superseded(
                        session, job.origin_context_generation
                    ):
                        await manager.suppress_delivery(job)
                        return
                    remaining = (job.expires_at - datetime.now(UTC)).total_seconds()
                    if remaining <= 0:
                        outcome = "EXPIRED"
                        await manager.suppress_delivery(job, expired=True)
                        return
                    ctx_started = monotonic()
                    ctx_offset = max(0, round((ctx_started - started) * 1000))
                    set_operation_stage("callback_context")
                    history = list(session.buffer)
                    memory = self._working_memory(session)
                    native_actions = (
                        NativeL2Actions()
                        if self.profile.action_protocol == "native_tools"
                        else None
                    )
                    snapshot = self._prepare_context(
                        job.group_id,
                        history,
                        memory,
                        self._configured_tools() if native_actions is None else (),
                    )
                    callback, images = await self._prepare_tool_callback(job)
                    artwork_relpath = callback.result_payload.get("artwork_path")
                    callback_id = callback.result_payload.get("media_asset_id")
                    callback_tools = (
                        build_l2_native_tools(
                            self.profile,
                            force_reply=True,
                            is_tool_callback=True,
                            callback_has_artwork=bool(images and artwork_relpath),
                            callback_media_id=callback_id if type(callback_id) is int else None,
                        )
                        if native_actions is not None
                        else []
                    )
                    messages = snapshot.build_messages(
                        self.profile,
                        tool_callback=callback,
                        callback_images=images,
                    )
                    inspected = ContextBuilder.inspect_context(
                        self.profile,
                        snapshot=snapshot.without_tools(),
                        stage="main",
                        attached_tools=callback_tools,
                        request_messages=messages,
                    )
                    callback_request_context = inspected
                    steps.append(
                        PipelineStep(
                            stage="callback_context",
                            status="ok",
                            latency_ms=round((monotonic() - ctx_started) * 1000),
                            offset_ms=ctx_offset,
                            detail={
                                **base_links,
                                "job_status": job.status,
                                "request_text": job.request_text[:400],
                                "result_summary": callback.result_summary[:600],
                                "artwork_path": artwork_relpath
                                if isinstance(artwork_relpath, str)
                                else None,
                                "image_count": len(images),
                                "turns": len(messages),
                                "estimated_usage": inspected["total_tokens"],
                                "action_protocol": self.profile.action_protocol,
                            },
                        )
                    )
                    llm_started = monotonic()
                    llm_offset = max(0, round((llm_started - started) * 1000))
                    set_operation_stage("callback_llm")
                    try:
                        async with asyncio.timeout_at(
                            asyncio.get_running_loop().time()
                            + max(0.0, (job.expires_at - datetime.now(UTC)).total_seconds())
                        ):
                            result = await self._llm.chat_completion(
                                self.profile.chat_model_key,
                                messages,
                                session_id=session.llm_session_id,
                                **({"tools": callback_tools} if callback_tools else {}),
                            )
                            if native_actions is not None:
                                self._collect_l2_actions(
                                    native_actions,
                                    callback_tools,
                                    result.tool_calls,
                                    legacy_callback_artwork=type(callback_id) is not int,
                                )
                                if not result.content.strip() and (
                                    labels := native_actions.reply_facts()
                                ):
                                    followup = snapshot.without_tools().build_messages(
                                        self.profile,
                                        tool_callback=callback,
                                        callback_images=images,
                                        tool_facts=[_native_reply_fact(labels)],
                                        plain_text_followup=True,
                                    )
                                    result = await self._llm.chat_completion(
                                        self.profile.chat_model_key,
                                        followup,
                                        session_id=session.llm_session_id,
                                    )
                    except TimeoutError:
                        steps.append(
                            PipelineStep(
                                stage="callback_llm",
                                status="error",
                                latency_ms=round((monotonic() - llm_started) * 1000),
                                offset_ms=llm_offset,
                                detail={**base_links, "error_type": "TimeoutError"},
                            )
                        )
                        if datetime.now(UTC) < job.expires_at:
                            raise
                        outcome = "EXPIRED"
                        await manager.suppress_delivery(job, expired=True)
                        return
                    detail.update(
                        model=result.model,
                        prompt_tokens=result.prompt_tokens,
                        completion_tokens=result.completion_tokens,
                        llm_latency_ms=result.latency_ms,
                    )
                    processed = process_llm_output(
                        result.content,
                        [],
                        similarity_threshold=1.0,
                        max_bubbles=self.profile.reply_max_bubbles,
                        note_max_chars=self.profile.memory.note_max_chars,
                        think_max_chars=self.profile.memory.associative_hint_max_chars,
                        enable_react=False,
                        strict=self.profile.prompt_style == "strict",
                        split_lines=True,
                        native_actions=native_actions,
                        # The callback path strips async tags and has no submission step.
                    )
                    requested_asset = native_actions.media_asset_id if native_actions else None
                    content, media = await self._resolve_media(
                        processed.content,
                        job.group_id,
                        asset_id=requested_asset
                        if type(requested_asset) is int and requested_asset == callback_id
                        else None,
                    )
                    if media is not None and (
                        media.kind != "image" or media.relpath != artwork_relpath
                    ):
                        media = None
                    if (
                        media is None
                        and job.tool_name == "draw"
                        and job.status == "succeeded"
                        and isinstance(artwork_relpath, str)
                        and images
                        and images[0].local_path is not None
                    ):
                        asset_id = callback.result_payload.get("media_asset_id")
                        if self.media_service is not None:
                            action = (
                                f"<|act:media:{asset_id}|>"
                                if type(asset_id) is int
                                else f"<|act:image:{artwork_relpath}|>"
                            )
                            _, media = await self._resolve_media(action, job.group_id)
                        else:
                            media = _Media("image", artwork_relpath, images[0].local_path)
                    steps.append(
                        PipelineStep(
                            stage="callback_llm",
                            status="ok",
                            latency_ms=round((monotonic() - llm_started) * 1000),
                            offset_ms=llm_offset,
                            detail={
                                **base_links,
                                "model": result.model,
                                "model_slot": self.profile.chat_model_key,
                                "prompt_tokens": result.prompt_tokens,
                                "completion_tokens": result.completion_tokens,
                                "llm_latency_ms": result.latency_ms,
                                "output_chars": len(result.content),
                                "raw_output_preview": result.content[:600],
                                "reply_preview": content[:400],
                                "note_text": processed.note_text,
                                "think_hint": processed.think_hint,
                            },
                        )
                    )
                    if self._closing or self._context_superseded(
                        session, job.origin_context_generation
                    ):
                        await manager.suppress_delivery(job)
                        return
                    if datetime.now(UTC) >= job.expires_at:
                        outcome = "EXPIRED"
                        await manager.suppress_delivery(job, expired=True)
                        return
                    if not (content or media):
                        content = (
                            "这项任务没能完成。"
                            if job.status == "failed"
                            else "任务结束了，结果暂时没能整理出来。"
                        )
                    delta = session.seq - job.origin_seq
                    reply_to = (
                        job.origin_msg_id
                        if job.initiator == "user_request" and delta >= 2
                        else snapshot.reply_targets.get(processed.reply_reference or "")
                    )
                    bubbles = (
                        split_reply_bubbles(
                            content,
                            max_bubbles=self.profile.reply_max_bubbles,
                            strict=self.profile.prompt_style == "strict",
                            split_lines=True,
                        )
                        if content
                        else [""]
                    )
                    dispatch_started = monotonic()
                    dispatch_offset = max(0, round((dispatch_started - started) * 1000))
                    set_operation_stage("callback_dispatch")
                    sent_ids: list[str] = []
                    for index, bubble in enumerate(bubbles):
                        if index > 0:
                            await asyncio.sleep(min(1.2, max(0.5, len(bubble) * 0.04)))
                            if self._closing or self._context_superseded(
                                session, job.origin_context_generation
                            ):
                                break
                        sent_id = await self._send_bubble(
                            session,
                            bubble,
                            media if index == 0 else None,
                            reply_to if index == 0 else None,
                        )
                        sent_ids.append(sent_id)
                    if not sent_ids:
                        steps.append(
                            PipelineStep(
                                stage="callback_dispatch",
                                status="skipped",
                                latency_ms=round((monotonic() - dispatch_started) * 1000),
                                offset_ms=dispatch_offset,
                                detail={**base_links, "reason": "context_superseded"},
                            )
                        )
                        await manager.suppress_delivery(job)
                        return
                    msg_id = sent_ids[-1]
                    outcome = "DELIVERED"
                    detail.update(
                        message_id=msg_id,
                        message_ids=sent_ids,
                        reply_to_msg_id=reply_to,
                        delta=delta,
                        media_relpath=media.relpath if media is not None else None,
                        sent_preview=content[:400],
                        sent_bubbles=len(sent_ids),
                    )
                    steps.append(
                        PipelineStep(
                            stage="callback_dispatch",
                            status="ok",
                            latency_ms=round((monotonic() - dispatch_started) * 1000),
                            offset_ms=dispatch_offset,
                            detail={
                                **base_links,
                                "action": "DELIVERED",
                                "message_id": msg_id,
                                "message_ids": sent_ids,
                                "reply_to_msg_id": reply_to,
                                "delta": delta,
                                "media_relpath": media.relpath if media is not None else None,
                                "media_kind": media.kind if media is not None else None,
                                "sent_preview": content[:400],
                                "sent_bubbles": len(sent_ids),
                                "planned_bubbles": len(bubbles),
                            },
                        )
                    )
                    # The gateway has acknowledged delivery. Finish recording it during shutdown.
                    receipt = asyncio.create_task(manager.mark_delivered(job, msg_id))
                    try:
                        await asyncio.shield(receipt)
                    except asyncio.CancelledError:
                        await receipt
                        raise
                    self._schedule_output_memory(
                        job.group_id, history, processed.think_hint, processed.note_text
                    )
                    self._queue_epoch(session)
        except Exception as exc:  # noqa: BLE001 - Callback errors stay off the ingress pipeline.
            outcome = "ERROR"
            detail["error_type"] = type(exc).__name__
        finally:
            set_operation_stage("")
            if self._trace_store is not None:
                if not steps or outcome not in {"DELIVERED"}:
                    steps.append(
                        PipelineStep(
                            stage="tool_callback",
                            status="ok"
                            if outcome == "DELIVERED"
                            else "error"
                            if outcome == "ERROR"
                            else "skipped",
                            detail=detail,
                        )
                    )
                self._trace_store.record(
                    PipelineTrace(
                        trace_id=f"{job.id}-callback",
                        bot_id=job.bot_id,
                        group_id=job.group_id,
                        msg_id=job.origin_msg_id,
                        sender_alias=job.requester_alias,
                        input_preview=job.request_text[:300],
                        started_at=started_at,
                        event_type="tool_callback",
                        outcome=outcome,
                        total_latency_ms=round((monotonic() - started) * 1000),
                        steps=steps,
                        request_context=callback_request_context,
                        operations=operations,
                    )
                )

    async def _prepare_tool_callback(
        self,
        job: ToolJobRecord,
    ) -> tuple[ToolJobRecord, tuple[MessageImage, ...]]:
        artwork = job.result_payload.get("artwork_path")
        if artwork is None:
            return job, ()
        if (
            job.tool_name == "draw"
            and job.status == "succeeded"
            and isinstance(artwork, str)
            and artwork.startswith("artworks/")
            and self.workspace is not None
        ):
            path = None
            if self.media_service is not None:
                asset_id = job.result_payload.get("media_asset_id")
                action = (
                    f"<|act:media:{asset_id}|>"
                    if type(asset_id) is int
                    else f"<|act:image:{artwork}|>"
                )
                _, media = await self._resolve_media(action, job.group_id)
                if media is not None and media.kind == "image" and media.relpath == artwork:
                    path = media.path
            else:
                try:
                    path = await asyncio.to_thread(self.workspace.resolve_path, artwork)
                except (OSError, ValueError):
                    pass
            if path is not None:
                return job, (
                    MessageImage(
                        job.id,
                        local_path=path,
                        allowed_root=self.workspace.root,
                        label="本次绘画作品",
                    ),
                )
        return job.model_copy(
            update={
                "result_payload": {
                    key: value
                    for key, value in job.result_payload.items()
                    if key not in {"artwork_path", "media_asset_id"}
                }
            }
        ), ()

    def _schedule_output_memory(
        self,
        group_id: int,
        history: Sequence[NormalizedMessage],
        think_hint: str | None,
        note_text: str | None,
    ) -> None:
        if (worker := self._memory_worker) is not None:
            if note_text:
                worker.schedule_note(self.profile, group_id, note_text)
            if think_hint:
                worker.schedule_association(self.profile, group_id, think_hint, history)

    async def _evaluate_gate(
        self,
        session: GroupSession,
        trigger: NormalizedMessage,
        history: list[NormalizedMessage],
        context: list[ChatMessage],
        snapshot: ContextSnapshot,
        tools: list[ToolDefinition],
        trace: _TurnTrace,
    ) -> GateDecision:
        trace.start("L1b_model_gate")
        gate = self._gate_hook
        gate_raw_output: str | None = None
        if isinstance(gate, ModelGate):
            decision = await gate.evaluate(
                self.profile,
                history,
                latest_msg=trigger,
                prepared_context=context,
                message_refs=snapshot.reaction_targets,
                session_id=session.llm_session_id,
                tools=tools,
            )
            if trace.trace is not None:
                for operation in reversed(trace.trace.operations):
                    if operation["kind"] == "llm" and operation["stage"] == "L1b_model_gate":
                        inspected = ContextBuilder.inspect_context(
                            self.profile,
                            snapshot=snapshot,
                            stage="gate",
                            attached_tools=tools,
                            request_messages=context,
                        )
                        operation["request_context"] = inspected
                        if isinstance(operation.get("output"), str):
                            gate_raw_output = operation["output"][:600]
                        break
        elif isinstance(gate, GateHook):
            decision = await gate.evaluate(self.profile, history, latest_msg=trigger)
        elif gate is not None:
            decision = GateDecision(
                speak=await gate(self.profile, history), reason="configured_gate"
            )
        else:
            decision = GateDecision(speak=self.profile.gate.fail_open, reason="gate_unavailable")
        trace.end(
            "ok" if decision.speak or decision.react_intents else "filtered",
            latency_ms=decision.latency_ms,
            action=decision.action,
            speak=decision.speak,
            react_intents=[intent.model_dump() for intent in decision.react_intents],
            reason=decision.reason,
            error_type=decision.error_type,
            error_detail=decision.error_detail,
            timeout_seconds=self.profile.gate.timeout_seconds,
            response_headers_retries=self.profile.gate.response_headers_retries,
            first_text_timeout_seconds=self.profile.gate.first_text_timeout_seconds,
            model_slot=self.profile.gate_model_key,
            is_reply_to_bot=trigger.is_reply_to_bot,
            raw_output=gate_raw_output,
        )
        return decision

    async def _apply_gate_reactions(
        self,
        session: GroupSession,
        decision: GateDecision,
        message_refs: dict[str, str],
        generation: int,
        trace: _TurnTrace,
    ) -> tuple[list[GateReactionReceipt], list[NormalizedMessage]]:
        trace.start("L1c_reaction")
        hook = self._gate_hook
        receipts: list[GateReactionReceipt] = []
        reactions: list[NormalizedMessage] = []
        if isinstance(hook, ModelGate) and not self.profile.reaction_model_key:
            trace.end("skipped", reason="reaction_model_unconfigured")
            return receipts, reactions
        if not session.reaction_budget_available():
            trace.end("skipped", reason="reaction_cooldown")
            return receipts, reactions
        targets = set(message_refs.values())
        await self.emoji_catalog.initialize()
        cooling = session.cooling_reaction_emojis()
        catalog = (
            tuple(
                entry
                for entry in self.emoji_catalog.candidates()
                if (entry.emoji_id, entry.emoji_type) not in cooling
            )
            if isinstance(hook, ModelGate)
            else ()
        )
        if isinstance(hook, ModelGate):
            choices = await hook.select_reactions(
                self.profile,
                decision.react_intents,
                targets,
                catalog,
                session_id=f"{session.llm_session_id}:reaction",
                message_refs=message_refs,
            )
            entries = {(entry.emoji_id, entry.emoji_type): entry for entry in catalog}
            for round_number, choice in enumerate(
                choices[: self.profile.reaction_cooldown.max_per_turn], start=1
            ):
                if (
                    self._context_superseded(session, generation)
                    or choice.target_msg_id not in targets
                ):
                    break
                if not self.fsm.allows_ambient_reply(addressed=False)[0]:
                    break
                entry = entries.get((choice.emoji_id, choice.emoji_type or "1"))
                if entry is None or not self._reaction_allowed(
                    session, choice.target_msg_id, entry
                ):
                    continue
                started = monotonic()
                success, reaction = await self._react(
                    session, generation, choice.target_msg_id, entry, source="gate"
                )
                if reaction is not None:
                    reactions.append(reaction)
                prefix = "已反馈" if success else "反馈失败"
                receipts.append(
                    GateReactionReceipt(
                        round=round_number,
                        status="sent" if success else "failed",
                        target_msg_id=choice.target_msg_id,
                        emoji_id=choice.emoji_id,
                        emoji_type=choice.emoji_type,
                        preview=choice.preview,
                        summary=f"{prefix}：{choice.preview}",
                        latency_ms=int((monotonic() - started) * 1000),
                    )
                )
        if not receipts:
            receipts.append(
                GateReactionReceipt(round=1, status="invalid", summary="未选出有效的消息和表情。")
            )
        trace.end(
            "ok" if any(receipt.status == "sent" for receipt in receipts) else "filtered",
            reactions=[receipt.model_dump(mode="json") for receipt in receipts],
            model_slot=self.profile.reaction_model_key
            if isinstance(hook, ModelGate) and catalog
            else None,
            timeout_seconds=self.profile.reaction_timeout_seconds,
            candidate_emojis=[
                {
                    **entry.model_dump(
                        include={"emoji_id", "emoji_type", "name", "mood", "caption"}
                    ),
                    "source": self.emoji_catalog.candidate_source(entry),
                }
                for entry in catalog
            ],
        )
        return receipts, reactions

    def _collect_l2_actions(
        self,
        actions: NativeL2Actions,
        tools: Sequence[ToolDefinition],
        calls: Sequence[ToolCall],
        *,
        legacy_callback_artwork: bool = False,
    ) -> list[ToolCall]:
        names = {tool.name for tool in tools}
        accepted = [call for call in calls if call.name in names]
        memory = self.profile.memory
        actions.collect(
            accepted,
            note_max_chars=memory.note_max_chars,
            think_max_chars=memory.associative_hint_max_chars,
            legacy_callback_artwork=legacy_callback_artwork,
        )
        return accepted

    async def _complete_with_tools(
        self,
        session: GroupSession,
        history: Sequence[NormalizedMessage],
        chat_messages: list[ChatMessage],
        tools: list[ToolDefinition],
        build_followup: Callable[[Sequence[ToolExecutionResult], bool], list[ChatMessage]],
        context_is_current: Callable[[], bool],
        *,
        native_tools: Sequence[ToolDefinition] = (),
        native_actions: NativeL2Actions | None = None,
    ) -> tuple[LLMResult, list[ToolExecutionResult], list[ToolCall]]:
        sandbox = self._tool_sandbox
        overrides: dict[str, list[ToolDefinition]] = {"tools": tools} if tools else {}
        first_tools = [*tools, *native_tools]
        profile = self.profile
        session_id = session.llm_session_id
        result = await self._llm.chat_completion(
            profile.chat_model_key,
            chat_messages,
            session_id=session_id,
            **({"tools": first_tools} if first_tools else {}),
        )
        facts: list[ToolExecutionResult] = []
        native_calls = (
            self._collect_l2_actions(native_actions, native_tools, result.tool_calls)
            if native_actions is not None
            else []
        )
        allowed_names = {tool.name for tool in tools}
        recalled = False
        for round_index in range(sandbox.max_rounds if sandbox is not None else 1):
            calls = [call for call in result.tool_calls if call.name in allowed_names]
            if not calls or not context_is_current():
                break
            native = [call for call in calls if call.name != _DEEP_RECALL.name]
            if sandbox is not None and native:
                timing = start_operation("tool", "沙箱工具")
                if timing:
                    timing.data["tools"] = [call.name for call in native]
                try:
                    facts.extend(await sandbox.execute(profile, native, round_index=round_index))
                except BaseException as exc:
                    if timing:
                        timing.finish("error", error_type=type(exc).__name__)
                    raise
                if timing:
                    timing.finish()
            if (
                deep := next((call for call in calls if call.name == _DEEP_RECALL.name), None)
            ) and not recalled:
                timing = start_operation("tool", _DEEP_RECALL.name)
                fact = await self._deep_recall(session, deep, history)
                facts.append(fact)
                if timing:
                    timing.finish("ok" if fact.ok else "error", error_type=fact.error_type)
                recalled = True
            if not context_is_current():
                break
            # A mixed response can finish with its existing text, or use the native follow-up
            # with both the sandbox facts and actions from this round.
            if native_actions is not None and (
                native_actions.recall_query or native_actions.reply_facts()
            ):
                break
            attach_tools = sandbox is not None and round_index + 1 < sandbox.max_rounds
            result = await self._llm.chat_completion(
                profile.chat_model_key,
                build_followup(facts, attach_tools),
                session_id=session_id,
                **(overrides if attach_tools else {}),
            )
        if (
            profile.action_protocol == "text_tags"
            and result.tool_calls
            and not result.content.strip()
        ):
            result = result.model_copy(update={"content": SILENT_ACTION})
        return result, facts, native_calls

    async def _deep_recall(
        self, session: GroupSession, call: ToolCall, history: Sequence[NormalizedMessage]
    ) -> ToolExecutionResult:
        worker = self._memory_worker
        query = call.arguments.get("query")
        if worker is None or not isinstance(query, str) or not query.strip():
            return ToolExecutionResult(tool_name=call.name, ok=False, error_type="invalid_query")
        hits, error = await self._search_deep_memory(worker, session.group_id, query, history)
        if error is not None:
            return ToolExecutionResult(tool_name=call.name, ok=False, error_type=error)
        return ToolExecutionResult(
            tool_name=call.name,
            ok=True,
            fact_summary="；".join(item.summary_text for item in hits) or "未找到相关记忆",
        )

    async def _search_deep_memory(
        self,
        worker: AsyncMemoryWorker,
        group_id: int,
        query: str,
        history: Sequence[NormalizedMessage],
    ) -> tuple[list[MemoryScratchpadItem], str | None]:
        try:
            async with asyncio.timeout(self.profile.memory.associative_timeout_seconds):
                return await worker.recall_deep(self.profile, group_id, query, history), None
        except Exception as exc:  # noqa: BLE001 - Unavailable recall must not break chat.
            return [], type(exc).__name__

    async def _resolve_media(
        self, text: str, group_id: int, *, asset_id: int | None = None
    ) -> tuple[str, _Media | None]:
        matches = list(_MEDIA_ACTION.finditer(text))
        if not matches and asset_id is None:
            return text, None
        caption = _MEDIA_ACTION.sub("", text).strip()
        if self.workspace is None or len(matches) + (asset_id is not None) != 1:
            return caption, None
        kind, value = ("media", str(asset_id)) if asset_id is not None else matches[0].groups()
        service = self.media_service
        bot_id = self.profile.bot_id
        try:
            async with asyncio.timeout(0.5):
                if kind == "media":
                    if service is None or not re.fullmatch(r"[1-9][0-9]{0,18}", value):
                        return caption, None
                    asset = await service.get_visible_asset(bot_id, group_id, int(value))
                else:
                    category = "artworks/" if kind == "image" else "stickers/"
                    if not value.startswith(category) or not is_workspace_image(value):
                        return caption, None
                    if service is None:
                        if is_generated_artwork_path(value):
                            return caption, None
                        return caption, _Media(
                            kind, value, await asyncio.to_thread(self.workspace.resolve_path, value)
                        )
                    asset = await service.get_visible_asset_by_path(bot_id, group_id, value)
                if asset is None or not is_workspace_image(asset.rel_path):
                    return caption, None
                workspace = self.workspace

                def resolve_registered_path() -> Path | None:
                    # A changed legacy file must be registered again before it can be sent.
                    if sha256(workspace.read_file(asset.rel_path)).hexdigest() != asset.sha256:
                        return None
                    return workspace.resolve_path(asset.rel_path)

                path = await asyncio.to_thread(resolve_registered_path)
        except Exception as exc:  # noqa: BLE001 - Fail closed if storage or visibility cannot be checked.
            _log.debug("media_resolution_failed", bot_id=bot_id, error_type=type(exc).__name__)
            return caption, None
        if path is None:
            return caption, None
        return caption, _Media(
            "sticker" if asset.asset_kind == "sticker" else "image", asset.rel_path, path, asset.id
        )

    async def _send_reply(
        self,
        session: GroupSession,
        content: str,
        media: _Media | None,
        reply_to: str | None,
        audit: AuditRecord,
        trace: _TurnTrace,
        addressed: bool,
        working_memory: WarmMemory,
    ) -> bool:
        bubbles = (
            split_reply_bubbles(
                content,
                max_bubbles=self.profile.reply_max_bubbles,
                strict=self.profile.prompt_style == "strict",
                split_lines=True,
            )
            if content
            else [content]
        )
        sent_ids: list[str] = []
        generation = session.context_generation
        reason = error_type = None
        try:
            for index, bubble in enumerate(bubbles):
                if index > 0:
                    await asyncio.sleep(min(1.2, max(0.5, len(bubble) * 0.04)))
                if self._context_superseded(session, generation):
                    reason = "context_reset"
                    break
                if not self.fsm.allows_ambient_reply(addressed=addressed)[0]:
                    reason = "fsm_sleeping"
                    break
                message_id = await self._send_bubble(
                    session, bubble, media if index == 0 else None, reply_to if index == 0 else None
                )
                sent_ids.append(message_id)
        except BaseException as exc:
            error_type = type(exc).__name__
            raise
        finally:
            confirmed = "\n".join(bubbles[: len(sent_ids)])
            if sent_ids:
                audit.final_reply = confirmed
                if self._memory_worker is not None:
                    self._memory_worker.schedule_attribution(
                        self.profile,
                        session.group_id,
                        sent_ids[-1],
                        confirmed,
                        working_memory,
                    )
                self._queue_epoch(session)
            trace.end(
                "error" if error_type else "ok" if sent_ids else "filtered",
                action=audit.stale_action,
                reason=reason,
                error_type=error_type,
                source="main",
                message_id=sent_ids[-1] if sent_ids else None,
                message_ids=sent_ids,
                sent_bubbles=len(sent_ids),
                planned_bubbles=len(bubbles),
                reply_to_msg_id=reply_to if sent_ids else None,
                sent_preview=confirmed[:400],
                media_relpath=media.relpath if media is not None and sent_ids else None,
                media_kind=media.kind if media is not None and sent_ids else None,
            )
        return bool(sent_ids)

    async def _send_bubble(
        self, session: GroupSession, text: str, media: _Media | None, reply_to: str | None
    ) -> str:
        generation = session.context_generation
        workspace = self.workspace
        if media is not None and workspace is not None:
            message_id = await self._sender.send_group_image(
                self.profile.self_id,
                session.group_id,
                media.path,
                workspace_root=workspace.root,
                caption=text,
                reply_to_msg_id=reply_to,
            )
        else:
            message_id = await self._sender.send_group_msg(
                self.profile.self_id, session.group_id, text, reply_to_msg_id=reply_to
            )
        if message_id is None:
            raise OneBotSendError("Reply has no message receipt")
        stored_text = text if media is None else f"{text} [图片:{media.relpath}]".strip()
        if not self._context_superseded(session, generation):
            self._schedule_write(
                session.record_bot_message(
                    message_id, stored_text, datetime.now(UTC).replace(microsecond=0), reply_to
                )
            )
        if media is not None and self.media_service is not None and media.asset_id is not None:
            self._start_background(
                self.media_service.record_usage(
                    self.profile.bot_id, session.group_id, media.asset_id
                ),
                "media_group_usage",
            )
        elif media is not None and workspace is not None:
            self._start_background(
                asyncio.to_thread(workspace.mark_shared, media.relpath), "workspace_share_index"
            )
        return message_id

    def _record_mentioned_inspirations(
        self,
        group_id: int,
        inspirations: Sequence[InspirationItem],
        text: str,
        media: _Media | None,
    ) -> None:
        folded = text.casefold()
        for item in inspirations:
            if item.status is not InspirationStatus.LATENT or item.expires_at <= datetime.now(UTC):
                continue
            if (media is not None and item.media_relpath == media.relpath) or any(
                topic.strip() and topic.strip().casefold() in folded for topic in item.topics
            ):
                self._start_background(
                    self._mark_inspiration(item, InspirationStatus.MENTIONED, group_id),
                    "inspiration_mention",
                )

    async def _mark_inspiration(
        self, item: InspirationItem, status: InspirationStatus, group_id: int
    ) -> None:
        if item.id is None or self._inspiration_store is None:
            return
        await self._inspiration_store.mark_inspiration_status(
            self.profile.bot_id, item.id, status, group_id=group_id
        )
        if self._memory_worker is not None:
            self._memory_worker.forget_inspiration(self.profile.bot_id, item.id, group_id=group_id)

    def _start_background(self, job: Awaitable[None], name: str) -> None:
        async def run() -> None:
            try:
                await job
            except Exception as exc:  # noqa: BLE001 - Metadata never interrupts dispatch.
                _log.warning("bot_background_job_failed", job=name, error_type=type(exc).__name__)

        task = asyncio.create_task(run())
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def reset_group_context(
        self,
        group_id: int,
        batch: Sequence[NormalizedMessage],
    ) -> ContextSummary | None:
        session = self.sessions.get(group_id)
        if session is None or not batch:
            return None
        old_ids = {message.msg_id for message in batch}
        cutoff = max(message.latest_at for message in batch)
        keep = 0
        for message in reversed(session.buffer):
            if message.msg_id in old_ids or message.created_at < cutoff:
                break
            keep += 1
        return session.reset_context(keep_latest=keep)

    def _working_memory(self, session: GroupSession) -> WarmMemory:
        memory = (
            self._memory_worker.get_warm_memory(
                self.profile.bot_id,
                session.group_id,
                render=False,
            )
            if self._memory_worker is not None
            else WarmMemory()
        )
        if not memory.scratchpad and memory.notes and self.profile.memory.enabled:
            # Imported notes from a pre-M4 store remain available in the unified M1 view.
            memory = memory.model_copy(
                update={
                    "scratchpad": [
                        MemoryScratchpadItem(
                            bot_id=self.profile.bot_id,
                            scope_group_id=session.group_id,
                            origin="l4a_fact",
                            summary_text=note.summary_text,
                        )
                        for note in memory.notes
                        if note.scope_group_id == session.group_id
                    ]
                }
            )
        threads = (
            session.thread_tracker.active_threads(datetime.now(UTC))
            if session.thread_tracker
            else []
        )
        return memory.model_copy(update={"summaries": list(session.summaries), "threads": threads})

    def _hot_context(
        self, session: GroupSession, history: list[NormalizedMessage], threads: list[ThreadSummary]
    ) -> tuple[WarmMemory, list[NormalizedMessage]]:
        return self._working_memory(session).model_copy(update={"threads": threads}), history

    async def _dispatch_main_reactions(
        self,
        session: GroupSession,
        requests: Sequence[BotReactionRequest],
        snapshot: ContextSnapshot,
        generation: int,
        whitelist: Sequence[EmojiCatalogEntry],
        remaining: int,
        *,
        audit: AuditRecord | None = None,
    ) -> str:
        targets = snapshot.reaction_targets
        visible_ids = snapshot.reaction_message_ids
        outcome = "MAIN_REACT_INVALID"
        for request in requests:
            if remaining <= 0 or self._context_superseded(session, generation):
                break
            target = targets.get(request.target_msg_id)
            if target is None and request.target_msg_id in visible_ids:
                target = request.target_msg_id
            entry = self.emoji_catalog.resolve_reaction_token(
                session.group_id, request.emoji_token, whitelist=whitelist
            )
            if audit is not None:
                audit.target_msg_id = target
                audit.emoji_id = entry.emoji_id if entry is not None else request.emoji_token
            if target is None or entry is None:
                continue
            if not self._reaction_allowed(session, target, entry):
                if outcome == "MAIN_REACT_INVALID":
                    outcome = "MAIN_REACT_BLOCKED"
                continue
            remaining -= 1
            success, reaction = await self._react(session, generation, target, entry, source="main")
            if reaction is not None:
                self._queue_epoch(session)
            if success:
                outcome = "MAIN_REACT"
            elif outcome != "MAIN_REACT":
                outcome = "MAIN_REACT_FAILED"
        return outcome

    @staticmethod
    def _reaction_allowed(session: GroupSession, target: str, entry: EmojiCatalogEntry) -> bool:
        key = entry.emoji_id, entry.emoji_type
        return (
            session.has_message(target)
            and (target, *key) not in session.bot_reacted_targets
            and session.reaction_budget_available()
            and key not in session.cooling_reaction_emojis()
        )

    async def _react(
        self,
        session: GroupSession,
        generation: int,
        target: str,
        entry: EmojiCatalogEntry,
        *,
        source: Literal["main", "gate"],
    ) -> tuple[bool, NormalizedMessage | None]:
        try:
            await self._sender.set_msg_emoji_like(
                self.profile.self_id, target, entry.emoji_id, emoji_type=entry.emoji_type
            )
        except OneBotSendError as exc:
            _log.warning(
                "group_reaction_failed",
                bot_id=self.profile.bot_id,
                group_id=session.group_id,
                source=source,
                target_msg_id=target,
                emoji_id=entry.emoji_id,
                error_type=type(exc).__name__,
            )
            await self.emoji_catalog.record_result(entry.emoji_id, entry.emoji_type, success=False)
            return False, None
        session.remember_bot_reaction(target, (entry.emoji_id, entry.emoji_type))
        reaction = self._record_reaction(session, generation, target, entry.alias or entry.name)
        await self.emoji_catalog.record_result(entry.emoji_id, entry.emoji_type, success=True)
        await self.emoji_catalog.record_bot_reaction(
            session.group_id, entry.emoji_id, entry.emoji_type
        )
        return True, reaction

    def _record_reaction(
        self, session: GroupSession, generation: int, target: str, preview: str
    ) -> NormalizedMessage | None:
        if self._context_superseded(session, generation):
            return None
        message = session.record_bot_message(
            f"reaction:{uuid4().hex}", preview, datetime.now(UTC), target, event_kind="reaction"
        )
        self._schedule_write(message)
        return message

    def _finish_audit(self, audit: AuditRecord, received_at: float) -> None:
        audit.latency_ms = int((monotonic() - received_at) * 1000)
        audit.created_at = datetime.now(UTC)
        self._audit_logger.log_decision(audit)


@dataclass(frozen=True, slots=True)
class ShareThoughtEvent:
    item: InspirationItem
    group_id: int
    sequence: int
    context_generation: int


class SlowBrainScheduler:
    """Run creativity and browsing outside the request and message-receipt callbacks."""

    def __init__(
        self,
        runtime: BotRuntime,
        llm: LLMClient,
        workspace: WorkspaceSandboxProtocol,
        store: InspirationStore | None,
        activities: Sequence[ActivityPlugin],
    ) -> None:
        self._runtime = runtime
        self._llm = llm
        self._workspace = workspace
        self._store = store
        self._activities = activities
        self._cycle_lock = asyncio.Lock()
        self._next_share_check: dict[int, float] = {}
        self._task: asyncio.Task[None] | None = None
        self._indexed = False
        self._legacy_entries: list[WorkspaceFileEntry] | None = None
        self._closing = False

    def start(self) -> None:
        if self._task is None and not self._closing:
            self._task = asyncio.create_task(self._run())

    async def shutdown(self) -> None:
        self._closing = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _run(self) -> None:
        while not self._closing:
            try:
                await self.run_cycle()
            except Exception as exc:  # noqa: BLE001 - Isolate slow dependencies from chat.
                _log.warning(
                    "slow_brain_cycle_failed",
                    bot_id=self._runtime.profile.bot_id,
                    error_type=type(exc).__name__,
                )
            await asyncio.sleep(15)

    async def run_cycle(self) -> None:
        async with self._cycle_lock:
            if self._closing:
                return
            runtime = self._runtime
            profile = runtime.profile
            quiet_min = profile.activity.quiet_window_minutes[0] * 60
            now = monotonic()
            idle = not runtime._last_inbound or any(
                now - last >= quiet_min for last in runtime._last_inbound.values()
            )
            browsed = False
            if (
                self._activities
                and (idle or runtime.fsm.current_state() is BotFsmState.BROWSING)
                and runtime.fsm.begin_browsing()
            ):
                try:
                    if self._store is not None:
                        await self._store.expire_inspirations(profile.bot_id)
                    for activity in self._activities:
                        if not runtime.fsm.allows_proactive_share():
                            break
                        try:
                            items = await activity.run(profile, self._workspace)
                            if items and self._store is not None:
                                await self._store.save_inspirations(items)
                        except Exception as exc:  # noqa: BLE001 - Continue with the next activity.
                            _log.warning(
                                "slow_brain_activity_failed",
                                bot_id=profile.bot_id,
                                activity=type(activity).__name__,
                                error_type=type(exc).__name__,
                            )
                    browsed = True
                finally:
                    runtime.fsm.end_browsing()
            if browsed or not self._indexed:
                if runtime.media_service is not None:
                    await runtime.media_service.prune_expired(profile.bot_id)
                    if not self._indexed:
                        await runtime.media_service.sync_operator_files(profile.bot_id)
                self._indexed = True
            if runtime.media_service is None and runtime._memory_worker is not None:
                if browsed or self._legacy_entries is None:
                    entries = await asyncio.to_thread(self._workspace.list_files)
                    self._legacy_entries = [
                        entry for entry in entries if not is_generated_artwork_path(entry.rel_path)
                    ]
                for group_id in runtime.sessions:
                    runtime._memory_worker.seed_workspace_files(
                        profile.bot_id, self._legacy_entries, group_id=group_id
                    )
            if self._store is not None and profile.activity.enabled:
                await self._maybe_share(self._store)

    def _can_share(self, group_id: int) -> bool:
        runtime = self._runtime
        last = runtime._last_inbound.get(group_id)
        first, end = runtime.profile.activity.quiet_window_minutes
        return (
            not self._closing
            and not runtime._closing
            and runtime.fsm.allows_proactive_share()
            and last is not None
            and first * 60 <= monotonic() - last <= end * 60
        )

    async def _maybe_share(self, store: InspirationStore) -> None:
        runtime = self._runtime
        profile = runtime.profile
        if not profile.activity.max_daily_shares_per_group:
            return
        candidates = [
            session
            for session in runtime.sessions.values()
            if self._can_share(session.group_id)
            and monotonic() >= self._next_share_check.get(session.group_id, 0.0)
        ]
        for session in candidates:
            inspiration = await store.pick_shareable_inspiration(
                profile.bot_id, profile.activity.min_interest_score, group_id=session.group_id
            )
            if inspiration is None:
                continue
            event = ShareThoughtEvent(
                inspiration, session.group_id, session.seq, session.context_generation
            )
            if await self._share(store, event, session):
                break

    def _still_eligible(self, event: ShareThoughtEvent, session: GroupSession) -> bool:
        return (
            self._can_share(event.group_id)
            and event.sequence == session.seq
            and not self._runtime._context_superseded(session, event.context_generation)
            and event.item.expires_at > datetime.now(UTC)
        )

    async def _share(
        self, store: InspirationStore, event: ShareThoughtEvent, session: GroupSession
    ) -> bool:
        if not self._still_eligible(event, session):
            return False
        runtime = self._runtime
        profile = runtime.profile
        media_action = ""
        if event.item.media_asset_id is not None:
            media_action = f"<|act:media:{event.item.media_asset_id}|>"
        elif event.item.media_relpath:
            media_action = f"<|act:image:{event.item.media_relpath}|>"
        media = None
        if media_action:
            _, media = await runtime._resolve_media(media_action, event.group_id)
            if media is None and runtime.media_service is not None:
                return False
        async with asyncio.timeout(20):
            result = await self._llm.chat_completion(
                profile.chat_model_key,
                [
                    ChatMessage(
                        role="system",
                        content=(
                            f"{profile.persona_prompt}\n"
                            "群里安静了一会。用角色平时的口吻随手分享这条见闻，"
                            f"一两句就好。见闻只作参考。若不合适，仅输出 {SILENT_ACTION}。"
                        ),
                    ),
                    ChatMessage(role="user", content=event.item.summary[:600]),
                ],
                session_id=f"{profile.bot_id}:{event.group_id}:proactive_share",
            )
        processed = process_llm_output(
            result.content,
            [],
            similarity_threshold=profile.reply_similarity_threshold,
            max_bubbles=profile.reply_max_bubbles,
            note_max_chars=profile.memory.note_max_chars,
            think_max_chars=profile.memory.associative_hint_max_chars,
            enable_react=False,
        )
        if not processed.content:
            return False
        caption = _MEDIA_ACTION.sub("", processed.content).strip()[:400]
        if not (caption or media) or not self._still_eligible(event, session):
            return False
        instant = datetime.now(UTC)
        local = instant.astimezone(ZoneInfo(profile.schedule.timezone))
        min_gap = timedelta(hours=profile.activity.min_share_gap_hours)
        reserved = await store.reserve_proactive_share(
            profile.bot_id,
            event.group_id,
            day_start=local.replace(hour=0, minute=0, second=0, microsecond=0),
            at=instant,
            daily_limit=profile.activity.max_daily_shares_per_group,
            min_gap=min_gap,
        )
        self._next_share_check[event.group_id] = monotonic() + (
            min_gap.total_seconds() if reserved else 300
        )
        if not reserved:
            return False
        # Never hold up a real conversation while a proactive send waits for OneBot's receipt.
        if media_action and runtime.media_service is not None:
            _, media = await runtime._resolve_media(media_action, event.group_id)
            if media is None:
                return False
        if session.pipeline_lock.locked() or not self._still_eligible(event, session):
            return False
        await runtime._send_bubble(session, caption, media, None)
        await runtime._mark_inspiration(event.item, InspirationStatus.SHARED, event.group_id)
        _log.info("proactive_share_sent", bot_id=profile.bot_id, group_id=event.group_id)
        return True
