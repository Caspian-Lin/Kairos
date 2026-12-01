"""Run the group-chat pipeline for a single bot profile."""

import asyncio
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from time import monotonic
from typing import Any, Literal
from uuid import uuid4
from zoneinfo import ZoneInfo

import structlog

from kairos.config import BotProfile
from kairos.gateway.onebot_ws import BotOfflineError, OneBotSendError
from kairos.harness.compactor import estimate_tokens
from kairos.harness.context_builder import ContextBuilder
from kairos.harness.gate import ModelGate
from kairos.harness.normalizer import build_roster
from kairos.harness.postprocess import SILENT_ACTION, process_llm_output, split_reply_bubbles
from kairos.llm import LLMConfigError, LLMRequestError, LLMResponseError
from kairos.memory.async_worker import AsyncMemoryWorker
from kairos.models import (
    GROUP_ERROR_PREFIX,
    GROUP_SILENCE_NOTICE,
    ActionType,
    AuditRecord,
    BotAction,
    BotFsmState,
    ChatMessage,
    ContextOperationResult,
    ContextSummary,
    GateAction,
    GateDecision,
    GateReactionReceipt,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    NormalizedMessage,
    PipelineStep,
    PipelineTrace,
    RawGroupEvent,
    StaleAction,
    ThreadSummary,
    ToolDefinition,
    ToolExecutionResult,
    WarmMemory,
)
from kairos.protocols import (
    ActivityPlugin,
    ContextCompactor,
    GateHook,
    InspirationStore,
    LLMClient,
    MessageStore,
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
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.trace_store import PipelineTraceStore

_log = structlog.get_logger(__name__)
_GREETING_TIMEZONE = ZoneInfo("Asia/Shanghai")
_MEDIA_ACTION = re.compile(r"<\|act:(image|sticker):([^|\r\n]*)\|>")
_MAX_GATE_REACTIONS = 3


def _online_greeting(hour: int) -> str:
    if 5 <= hour < 11:
        return "早上好"
    if 11 <= hour < 18:
        return "中午好"
    return "晚上好"


def _missing_reply(content: str) -> bool:
    text = content.strip()
    return text in {"", SILENT_ACTION} or text.startswith("<|act:react:")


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
    "L0_ingest",
    "L1a_rule_gate",
    "L1b_model_gate",
    "hot_memory_and_tools",
    "L2_context_build",
    "main_llm",
    "postprocess",
    "L3_stale_check",
    "dispatch",
)
_PRESET_TRACE_STAGES = (*_TRACE_STAGES[:3], "L1c_reaction", *_TRACE_STAGES[4:])


class _TurnTrace:
    def __init__(
        self,
        enabled: bool,
        message: NormalizedMessage,
        received_at: float,
        ingested_ms: int,
        fsm_state: BotFsmState,
        ingest_detail: dict[str, Any] | None = None,
        *,
        preset_pipeline: bool = False,
    ) -> None:
        self.trace = None
        self.active: str | None = None
        self.started = received_at
        self.received_at = received_at
        self.trace_id = uuid4().hex
        self.message = message
        self.fsm_state = fsm_state
        self.preset_pipeline = preset_pipeline
        self.branch: list[str] = []
        self.gate_action: str | None = None
        self.vetoed = False
        self.stale_action: str | None = None
        self.sent_bubbles = 0
        self.audit_record: AuditRecord | None = None
        if enabled:
            self.trace = PipelineTrace(
                trace_id=self.trace_id,
                bot_id=message.bot_id,
                group_id=message.group_id,
                msg_id=message.last_msg_id,
                sender_alias=message.sender_alias,
                input_preview=message.content[:320],
                started_at=datetime.now(UTC) - timedelta(seconds=max(0, monotonic() - received_at)),
                steps=[
                    PipelineStep(
                        stage="L0_ingest",
                        status="ok",
                        latency_ms=ingested_ms,
                        detail=ingest_detail or {},
                    )
                ],
            )

    def start(self, stage: str) -> None:
        self.active = stage
        if self.trace is not None:
            self.started = monotonic()

    def end(
        self,
        status: Literal["ok", "skipped", "filtered", "error"] = "ok",
        *,
        latency_ms: int | None = None,
        **detail: Any,
    ) -> None:
        stage = self.active
        if stage == "L1a_rule_gate" and "reason" in detail:
            self.branch.append(f"L1a:{detail['reason']}")
        elif stage == "L1b_model_gate":
            self.gate_action = detail.get("action")
            if self.gate_action:
                decision = self.gate_action
                if detail.get("direct_bypass"):
                    decision = "direct_address"
                elif detail.get("need_tools"):
                    decision = "need_tools"
                rounds = detail.get("rounds")
                if rounds:
                    for turn in rounds:
                        self.branch.append(f"L1b:{turn['action']}")
                        if turn.get("feedback") is not None:
                            self.branch.append(f"L1c:{turn['feedback']}")
                else:
                    self.branch.append(f"L1b:{decision}")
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
                    detail=detail,
                )
            )
        self.active = None

    def set_step_detail(self, stage: str, **detail: Any) -> None:
        if self.trace is None:
            return
        for step in self.trace.steps:
            if step.stage == stage:
                step.detail.update(detail)
                return

    def finish(self, outcome: str, store: PipelineTraceStore | None) -> None:
        latency_ms = int((monotonic() - self.received_at) * 1000)
        if self.trace is not None and store is not None:
            self.trace.outcome = outcome
            self.trace.total_latency_ms = latency_ms
            steps = {step.stage: step for step in self.trace.steps}
            stages = _PRESET_TRACE_STAGES if self.preset_pipeline else _TRACE_STAGES
            self.trace.steps = [
                steps[stage] if stage in steps else PipelineStep(stage=stage, status="skipped")
                for stage in stages
            ]
            try:
                store.record(self.trace)
            except Exception as exc:  # noqa: BLE001 - Telemetry cannot interrupt chat.
                _log.warning("pipeline_trace_write_failed", error_type=type(exc).__name__)
        prefix = () if self.preset_pipeline else (f"FSM:{self.fsm_state}",)
        _log.info(
            "pipeline_decision",
            trace_id=self.trace_id,
            bot_id=self.message.bot_id,
            group_id=self.message.group_id,
            msg_id=self.message.last_msg_id,
            fsm_state=self.fsm_state,
            outcome=outcome,
            decision_branch="->".join((*prefix, *self.branch, outcome)),
            gate_action=self.gate_action,
            vetoed=self.vetoed,
            stale_action=self.stale_action,
            sent_bubbles=self.sent_bubbles,
            latency_ms=latency_ms,
        )


@dataclass(frozen=True, slots=True)
class _Media:
    kind: str
    relpath: str
    path: Path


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
        inspiration_store: InspirationStore | None = None,
        slow_llm: LLMClient | None = None,
        activities: Sequence[ActivityPlugin] = (),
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
        self.fsm = BioRhythmFSM(profile.schedule)
        self.workspace = workspace
        self._inspiration_store = inspiration_store
        self._last_inbound: dict[int, float] = {}
        self._veto_count = 0
        self.slow_brain = (
            SlowBrainScheduler(
                self, slow_llm or llm_client, workspace, inspiration_store, activities
            )
            if workspace is not None and profile.preset is None
            else None
        )
        self._initializing: dict[int, asyncio.Lock] = {}
        self._write_locks: dict[int, asyncio.Lock] = {}
        self._writes: set[asyncio.Task[None]] = set()
        self._background: set[asyncio.Task[None]] = set()
        self._pending_resets: Counter[int] = Counter()
        self._closing = False
        self.background_started = False

    async def handle_online(self) -> None:
        self.start_background()
        if not self._closing and self.profile.allowed_groups and self.fsm.allows_proactive_share():
            hour = datetime.now(_GREETING_TIMEZONE).hour
            await self._send_status(
                self.profile.allowed_groups[0], _online_greeting(hour), "online"
            )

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
        self.start_background()
        try:
            session = await self._get_session(event.group_id)
        except Exception as error:
            if self.fsm.allows_proactive_share():
                await self._report_group_error(event.group_id, event.msg_id, error)
            raise
        if session is None:
            return
        message, merged = session.ingest_event(event, self._hosted_bot_ids)
        if message is not None:
            self._schedule_write(message)
            if self._memory_worker is not None and (
                self.profile.memory.enabled
                or self.profile.compaction.enabled
                or self.profile.activity.enabled
            ):
                self._memory_worker.on_messages_updated(
                    self.profile, session.group_id, session.buffer
                )
            session.schedule_trigger(
                message,
                partial(
                    self._run_pipeline,
                    session,
                    received_at,
                    int((monotonic() - received_at) * 1000) if self._trace_store is not None else 0,
                    merged=merged,
                    queued_generation=session.context_generation,
                ),
                buffered=session.buffer[-1],
            )

    async def shutdown(self) -> None:
        self._closing = True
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
        if self._closing:
            return
        self.background_started = True
        if self.slow_brain is not None:
            self.slow_brain.start()

    def _context_superseded(self, session: GroupSession, generation: int) -> bool:
        return session.context_generation != generation or session.group_id in self._pending_resets

    def gate_stats(self) -> dict[str, int]:
        stats = (
            self._gate_hook.stats(self.profile.bot_id)
            if isinstance(self._gate_hook, ModelGate)
            else {}
        )
        return {**stats, "veto_count": self._veto_count}

    def group_status(self) -> list[dict[str, int | float]]:
        return [
            {
                "group_id": session.group_id,
                "buffered_messages": len(session.buffer),
                "estimated_tokens": self._context_size(session),
                "energy": round(session.energy, 2),
            }
            for session in self.sessions.values()
        ]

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
        try:
            async with session.pipeline_lock:
                before_count, before_tokens = len(session.buffer), self._context_size(session)
                await session.reset_context_durably(save_watermark)
                result = ContextOperationResult(
                    bot_id=self.profile.bot_id,
                    group_id=group_id,
                    operation="reset",
                    status="succeeded",
                    before_tokens=before_tokens,
                    after_tokens=self._context_size(session),
                    cleared_messages=before_count,
                    context_generation=session.context_generation,
                )
        finally:
            self._pending_resets[group_id] -= 1
            if self._pending_resets[group_id] == 0:
                del self._pending_resets[group_id]
        _log.info("manual_context_reset", **result.model_dump(mode="json"))
        return result

    async def manual_compact_group_context(self, group_id: int) -> ContextOperationResult:
        store, compactor = self._summary_store, self._compactor
        if store is None or compactor is None:
            raise RuntimeError("Context compaction requires a summary store and compactor")
        session = await self._manual_session(group_id)
        async with session.pipeline_lock:
            before_count, before_tokens = len(session.buffer), self._context_size(session)
            messages, summaries = session.snapshot_for_manual_compaction()
            profile = self.profile.model_copy(
                update={
                    "compaction": self.profile.compaction.model_copy(
                        update={
                            "enabled": True,
                            "keep_recent_messages": min(
                                self.profile.compaction.keep_recent_messages,
                                max(1, len(messages) // 2),
                            ),
                        }
                    ),
                }
            )
            worker = self._memory_worker
            if worker is not None:
                outcome = await worker.compact_now(profile, group_id, messages, summaries)
            else:
                outcome = await compactor.compact_with_outcome(
                    profile, group_id, messages, summaries
                )
                if outcome.summary is not None:
                    await store.save_summary(outcome.summary)
            summary = outcome.summary
            if summary is not None:
                ordered, uncovered = compactor.merge_restored_context(
                    [*session.summaries, summary], list(session.buffer)
                )
                session.summaries = [item for item in ordered if item.summary_text]
                session.buffer.clear()
                session.buffer.extend(uncovered)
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
            limit = self.profile.ring_buffer_size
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
            session = GroupSession(self.profile, group_id, self._gate_hook)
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

    def _schedule_write(self, message: NormalizedMessage) -> None:
        task = asyncio.create_task(self._persist_message(message))
        self._writes.add(task)
        task.add_done_callback(self._writes.discard)

    async def _persist_message(self, message: NormalizedMessage) -> None:
        # Preserve insertion order when arrivals share a OneBot timestamp.
        async with self._write_locks[message.group_id]:
            try:
                await self._store.save_message(message)
            except Exception as exc:  # noqa: BLE001 - Keep store failures off the chat path.
                _log.warning(
                    "group_message_write_failed",
                    bot_id=message.bot_id,
                    group_id=message.group_id,
                    error_type=type(exc).__name__,
                )

    async def _run_pipeline(
        self,
        session: GroupSession,
        received_at: float,
        ingested_ms: int,
        trigger_message: NormalizedMessage,
        *,
        merged: bool = False,
        queued_generation: int,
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
                "merged": merged,
                "buffer_size": len(session.buffer),
                "ring_buffer_limit": self.profile.ring_buffer_size,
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
            preset_pipeline=self.profile.preset is not None,
        )
        outcome = "CANCELLED"
        try:
            async with session.pipeline_lock:
                trace.fsm_state = self.fsm.current_state()
                trace.set_step_detail(
                    "L0_ingest", debounce_wait_ms=max(0, int((monotonic() - received_at) * 1000))
                )
                if session.group_id in self._pending_resets or (
                    queued_generation != session.context_generation
                    and not any(
                        trigger_message.last_msg_id in (msg.msg_id, msg.last_msg_id)
                        for msg in session.buffer
                    )
                ):
                    outcome = "CONTEXT_RESET"
                else:
                    outcome = await self._process_trigger(
                        session, received_at, trigger_message, trace
                    )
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
                self._finish_audit(audit, received_at)
            trace.finish(outcome, self._trace_store)

    async def _process_trigger(
        self,
        session: GroupSession,
        received_at: float,
        trigger_message: NormalizedMessage,
        trace: _TurnTrace,
    ) -> str:
        trace.start("L1a_rule_gate")
        generation = session.context_generation
        forced_reply = None
        if self.profile.preset is not None:
            forced_reply = trigger_message.is_direct_trigger
            allowed = True
            gate_reason = "forced_trigger" if forced_reply else "model_gate"
            trace.end(
                allowed=allowed,
                reason=gate_reason,
                next_step="L2_context_build" if forced_reply else "L1b_model_gate",
                forced_reply=forced_reply,
                is_at_bot=trigger_message.is_at_bot,
                mentions_bot_name=trigger_message.mentions_bot_name,
                trigger_names=self.profile.trigger_names,
            )
        else:
            now_mono = monotonic()
            since_last_reply_s = (
                round(now_mono - session.last_bot_reply_at, 2)
                if session.last_bot_reply_at is not None
                else None
            )
            peer_bot_turns_before = session.consecutive_peer_bot_turns
            allowed, gate_reason = session.evaluate_l1a_gate(
                trigger_message, now_mono, fsm_state=trace.fsm_state
            )
            trace.end(
                "ok" if allowed else "filtered",
                allowed=allowed,
                reason=gate_reason,
                fsm_state=trace.fsm_state,
                trigger_mode=self.profile.trigger_mode or "mention_only",
                addresses_bot=trigger_message.addresses_bot,
                gate_enabled=self.profile.gate.enabled,
                energy=round(session.energy, 2),
                energy_max=self.profile.gate.energy_max,
                min_energy_cost=min(
                    self.profile.gate.energy_cost_reply, self.profile.gate.energy_cost_react
                ),
                cooldown_seconds=self.profile.rate_limit.cooldown_seconds,
                since_last_reply_s=since_last_reply_s,
                peer_bot_turns=peer_bot_turns_before,
                peer_bot_max_turns=self.profile.rate_limit.peer_bot_max_turns,
            )
        if not allowed:
            _log.debug(
                "group_trigger_filtered",
                bot_id=self.profile.bot_id,
                group_id=session.group_id,
                reason=gate_reason,
            )
            return "FILTERED"

        history = list(session.buffer)
        if trigger_message.addresses_bot and all(
            message.msg_id != trigger_message.msg_id for message in history
        ):
            history = [trigger_message, *history[1:]]
        trigger_seq = session.seq
        audit = AuditRecord(
            bot_id=self.profile.bot_id,
            group_id=session.group_id,
            context_snapshot=[],
            gate_output={"allowed": allowed, "reason": gate_reason},
            main_vetoed=False,
            final_reply=None,
            stale_action="",
            latency_ms=0,
            created_at=datetime.now(UTC),
        )
        if forced_reply is not None:
            trace.audit_record = audit
            audit.gate_output["forced_reply"] = forced_reply
            audit.gate_output["l1a_reason"] = gate_reason
        threads = (
            session.thread_tracker.active_threads(audit.created_at)
            if session.thread_tracker
            else []
        )
        gate_decision = None
        reactions: list[GateReactionReceipt] = []
        if forced_reply is None:
            gate_decision, stopped = await self._run_legacy_gate(
                session,
                received_at,
                trigger_message,
                history,
                threads,
                audit,
                trace,
                generation,
                gate_reason,
            )
            if stopped is not None:
                return stopped
        elif forced_reply:
            trace.start("L1b_model_gate")
            trace.end("skipped", skip_reason="forced_trigger")
        else:
            gate_decision, reactions = await self._run_gate_rounds(
                session, history, trigger_message, generation, audit, trace
            )
            if gate_decision is None or self._context_superseded(session, generation):
                return "CONTEXT_RESET"
            if gate_decision.action is not GateAction.PASS:
                sent = next(
                    (receipt for receipt in reversed(reactions) if receipt.status == "sent"), None
                )
                if sent is not None:
                    audit.action_type = ActionType.REACT
                    audit.target_msg_id = sent.target_msg_id
                    audit.emoji_id = sent.emoji_id
                    audit.stale_action = "GATE_REACT"
                else:
                    audit.action_type = ActionType.SILENT
                    audit.stale_action = "GATE_REACT_FAILED" if reactions else "GATE_SILENT"
                return audit.stale_action

        registry = (
            self._tool_registry if forced_reply is None and self.profile.enabled_tools else None
        )
        if self._context_superseded(session, generation):
            return "CONTEXT_RESET"
        trace.start("hot_memory_and_tools")
        tools = (
            registry.resolve_definitions(
                self.profile,
                gate_decision.need_tools
                if gate_decision is not None and gate_decision.need_tools
                else self.profile.enabled_tools
                if trigger_message.addresses_bot
                else (),
            )
            if registry is not None
            else []
        )
        targets_history = history
        warm_memory = None
        if forced_reply is not None:
            if session.summaries:
                warm_memory = WarmMemory(summaries=session.summaries)
        elif (
            session.m2_enabled
            or session.summaries
            or self.profile.activity.enabled
            or self.workspace is not None
        ):
            warm_memory, history = self._hot_context(session, history, threads)
        active_threads = warm_memory.threads if warm_memory is not None else threads
        trace.end(
            attached_tools=[tool.name for tool in tools],
            enabled_tools=list(self.profile.enabled_tools),
            warm=warm_memory is not None,
            memory_enabled=self.profile.memory.enabled,
            compaction_enabled=self.profile.compaction.enabled,
            summaries_count=len(warm_memory.summaries) if warm_memory is not None else 0,
            impressions_count=len(warm_memory.impressions) if warm_memory is not None else 0,
            notes_count=len(warm_memory.notes) if warm_memory is not None else 0,
            inspiration_count=len(warm_memory.inspirations) if warm_memory is not None else 0,
            workspace_files_count=len(warm_memory.workspace_files)
            if warm_memory is not None
            else 0,
            threads_count=len(active_threads),
            impression_users=(
                [item.nickname for item in warm_memory.impressions[:8]]
                if warm_memory is not None
                else []
            ),
            note_previews=(
                [note.summary_text[:80] for note in warm_memory.notes[:5]]
                if warm_memory is not None
                else []
            ),
            active_threads=[
                {
                    "thread_id": thread.thread_id,
                    "root_msg_id": thread.root_msg_id,
                    "latest_msg_id": thread.latest_msg_id,
                    "message_count": thread.message_count,
                    "heat": round(thread.heat, 2),
                }
                for thread in active_threads[:5]
            ],
        )
        trace.start("L2_context_build")
        token_budget = (
            self.profile.compaction.input_token_budget if self.profile.compaction.enabled else None
        )
        roster = build_roster(history)
        enable_main_react = forced_reply is None and session.m2_enabled
        build_context = partial(
            ContextBuilder.build_messages,
            self.profile,
            history,
            roster,
            warm_memory=warm_memory,
            gate_decision=gate_decision,
            token_budget=token_budget,
            enable_react=enable_main_react,
            force_reply=forced_reply,
            reactions=reactions,
        )

        def inspect_request(request: list[ChatMessage]) -> dict[str, Any] | None:
            if trace.trace is None:
                return None
            try:
                inspected = ContextBuilder.inspect_context(
                    self.profile,
                    history,
                    roster,
                    token_budget=token_budget,
                    attached_tools=tools,
                    request_messages=request,
                )
                trace.trace.request_context = inspected
                return inspected
            except Exception as exc:  # noqa: BLE001 - Request inspection is optional telemetry.
                _log.warning("pipeline_context_inspection_failed", error_type=type(exc).__name__)
                return None

        chat_messages = build_context()
        inspected = inspect_request(chat_messages)
        trace.end(
            turns=len(chat_messages),
            history_messages=len(history),
            roster_count=len(roster),
            roster=list(roster[:12]),
            estimated_usage=inspected["total_tokens"] if inspected is not None else None,
            budget_limit=token_budget,
            tool_usage=inspected["tool_tokens"] if inspected is not None else 0,
            prompt_style=self.profile.prompt_style,
            has_reminder=forced_reply is not None
            or bool(self.profile.instruction_reminder.strip()),
            forced_reply=forced_reply,
            reaction_count=sum(receipt.status == "sent" for receipt in reactions),
            enable_react=enable_main_react,
            section_usage=(
                {section["name"]: section["tokens"] for section in inspected["system_sections"]}
                if inspected is not None
                else {}
            ),
        )
        trace.start("main_llm")
        result, facts = await self._complete_with_tools(
            chat_messages,
            session.llm_session_id,
            tools,
            lambda facts: build_context(tool_facts=facts),
            lambda: not self._context_superseded(session, generation),
        )
        retried = bool(
            forced_reply
            and _missing_reply(result.content)
            and not self._context_superseded(session, generation)
        )
        if retried:
            chat_messages = build_context(forced_reply_retry=True)
            if inspected := inspect_request(chat_messages):
                trace.set_step_detail(
                    "L2_context_build",
                    turns=len(chat_messages),
                    estimated_usage=inspected["total_tokens"],
                    section_usage={
                        section["name"]: section["tokens"]
                        for section in inspected["system_sections"]
                    },
                )
            result = await self._llm.chat_completion(
                self.profile.chat_model_key, chat_messages, session_id=session.llm_session_id
            )
        fallback_reply = bool(forced_reply and _missing_reply(result.content))
        trace.end(
            model=result.model,
            model_slot=self.profile.chat_model_key,
            prompt_usage=result.prompt_tokens,
            completion_usage=result.completion_tokens,
            llm_latency_ms=result.latency_ms,
            output_chars=len(result.content),
            raw_output_preview=result.content[:600],
            forced_reply_retried=retried,
            forced_reply_fallback=fallback_reply,
            tool_calls=[call.name for call in result.tool_calls],
            tool_results=[fact.model_dump(mode="json") for fact in facts],
        )
        if self._context_superseded(session, generation):
            return "CONTEXT_RESET"
        if (
            forced_reply is None
            and not self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]
        ):
            return "FSM_SLEEPING"
        trace.start("postprocess")
        content = "我在。" if fallback_reply else result.content
        if forced_reply is False and content.strip().startswith("<|act:react:"):
            content = SILENT_ACTION
        processed = process_llm_output(
            content,
            []
            if forced_reply
            else [message.content for message in targets_history if message.is_bot],
            enable_react=enable_main_react,
            strict=self.profile.prompt_style == "strict",
            split_lines=forced_reply is not None,
        )
        reply_text, media = await self._resolve_media(processed.content)
        if self._context_superseded(session, generation):
            trace.end("skipped", reason="context_reset")
            return "CONTEXT_RESET"
        if processed.content and not (reply_text or media):
            trace.end("filtered", reason="media_unavailable")
            return "MEDIA_REJECTED"
        if not (
            processed.content
            or processed.vetoed
            or processed.repeated_dropped
            or processed.action.action is ActionType.REACT
        ):
            raise LLMResponseError("Model returned empty chat output")
        trace.end(
            "filtered" if (processed.vetoed or processed.repeated_dropped) else "ok",
            action=processed.action.action,
            vetoed=processed.vetoed,
            forced_reply=forced_reply,
            forced_reply_retried=retried,
            forced_reply_fallback=fallback_reply,
            repeated=processed.repeated_dropped,
            max_similarity=processed.max_similarity,
            similarity_threshold=0.70,
            target_msg_id=processed.action.target_msg_id,
            emoji_id=processed.action.emoji_id,
            reply_preview=reply_text[:400],
        )
        audit.context_snapshot = [message.model_dump() for message in chat_messages]
        audit.main_vetoed = processed.vetoed
        if session.m2_enabled:
            audit.action_type = processed.action.action
        if processed.action.action is ActionType.REACT:
            targets = _reaction_targets(targets_history, threads, trigger_message)
            trace.start("dispatch")
            await self._react(session, processed.action, targets, audit, received_at, "MAIN_REACT")
            trace.end(
                "ok" if audit.stale_action == "MAIN_REACT" else "error",
                action=audit.stale_action,
                source="main",
                target_msg_id=audit.target_msg_id,
                emoji_id=audit.emoji_id,
                energy_after=round(session.energy, 2),
                energy_cost=(
                    self.profile.gate.energy_cost_react
                    if audit.stale_action == "MAIN_REACT"
                    else 0.0
                ),
            )
            return audit.stale_action

        reply_to = None
        if processed.vetoed:
            action = "VETOED"
            trace.start("L3_stale_check")
            trace.end("skipped", skip_reason="vetoed")
        elif processed.repeated_dropped:
            action = "DROPPED_REPEAT"
            trace.start("L3_stale_check")
            trace.end("skipped", skip_reason="repeated_dropped")
        else:
            trace.start("L3_stale_check")
            stale = self.profile.stale_check
            decision = evaluate_stale(
                trigger_seq,
                session.seq,
                trigger_message.last_msg_id,
                stale.direct_max_delta,
                stale.reply_max_delta,
            )
            action = decision.action
            reply_to = decision.reply_to_msg_id
            trace.end(
                "filtered" if action is StaleAction.DROP_STALE else "ok",
                trigger_seq=trigger_seq,
                current_seq=session.seq,
                delta=decision.delta,
                direct_max_delta=stale.direct_max_delta,
                reply_max_delta=stale.reply_max_delta,
                action=action,
                reply_to_msg_id=reply_to,
            )

        audit.stale_action = action
        audit.target_msg_id = reply_to if session.m2_enabled else None
        try:
            if action in {StaleAction.SEND_DIRECT, StaleAction.SEND_WITH_REPLY}:
                trace.start("dispatch")
                dispatched = await self._send_reply(
                    session,
                    reply_text,
                    media,
                    reply_to,
                    audit,
                    trace,
                    trigger_message.addresses_bot,
                )
                if not dispatched:
                    if self._context_superseded(session, generation):
                        return "CONTEXT_RESET"
                    return "FSM_SLEEPING"
                if warm_memory is not None and audit.final_reply is not None:
                    self._record_mentioned_inspirations(
                        warm_memory.inspirations, audit.final_reply, media
                    )
        finally:
            if forced_reply is None:
                self._finish_audit(audit, received_at)
        if (
            forced_reply is None
            and processed.vetoed
            and session.group_id in self.profile.debug_groups
            and self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]
        ):
            trace.start("dispatch")
            await self._send_status(
                session.group_id,
                GROUP_SILENCE_NOTICE,
                "silence_debug",
                reply_to_msg_id=trigger_message.last_msg_id,
            )
            trace.end(action="silence_debug", reply_to_msg_id=trigger_message.last_msg_id)
        return action

    async def _run_gate_rounds(
        self,
        session: GroupSession,
        history: list[NormalizedMessage],
        trigger: NormalizedMessage,
        generation: int,
        audit: AuditRecord,
        trace: _TurnTrace,
    ) -> tuple[GateDecision | None, list[GateReactionReceipt]]:
        hook = session.gate_hook
        if not isinstance(hook, ModelGate):
            raise TypeError("The active preset requires a model gate")
        recent = history[-self.profile.gate.recent_messages_limit :]
        targets = list(dict.fromkeys([*(item.last_msg_id for item in recent), trigger.last_msg_id]))
        rounds: list[dict[str, Any]] = []
        reactions: list[GateReactionReceipt] = []
        decision = None
        trace.start("L1b_model_gate")
        try:
            for index in range(_MAX_GATE_REACTIONS + 1):
                remaining = _MAX_GATE_REACTIONS - index
                decision = await hook.decide(
                    self.profile,
                    history,
                    latest_msg=trigger,
                    reactions=reactions,
                    remaining_reactions=remaining,
                    session_id=f"{session.llm_session_id}:gate",
                )
                if decision.action is GateAction.REACT and remaining == 0:
                    decision = decision.model_copy(
                        update={"action": GateAction.SILENT, "reason": "reaction_limit"}
                    )
                report = {
                    "round": index + 1,
                    "action": decision.action.value,
                    "reason": decision.reason,
                    "latency_ms": decision.latency_ms,
                    "error_type": decision.error_type,
                    "remaining_reactions": remaining,
                }
                rounds.append(report)
                if decision.action is not GateAction.REACT or self._context_superseded(
                    session, generation
                ):
                    break
                receipt = await self._apply_gate_reaction(
                    hook,
                    session,
                    history,
                    trigger,
                    generation,
                    decision,
                    targets,
                    reactions,
                )
                if receipt is not None:
                    reactions.append(receipt)
                    report["feedback"] = receipt.status
                if self._context_superseded(session, generation):
                    break
        finally:
            receipts = [item.model_dump(mode="json") for item in reactions]
            audit.gate_output.update(rounds=rounds, reactions=receipts)
            gate_status: Literal["ok", "skipped", "filtered", "error"] = "skipped"
            if decision is not None:
                audit.gate_output.update(decision.model_dump(mode="json"))
                gate_status = (
                    "error"
                    if decision.error_type
                    else "filtered"
                    if decision.action is GateAction.SILENT
                    else "ok"
                )
            trace.end(
                gate_status,
                action=decision.action if decision is not None else None,
                reason=decision.reason if decision is not None else None,
                error_type=decision.error_type if decision is not None else None,
                model_slot=self.profile.gate_model_key,
                timeout_seconds=self.profile.gate.timeout_seconds,
                rounds=rounds,
                reaction_count=sum(item.status == "sent" for item in reactions),
                latency_ms=sum(item["latency_ms"] for item in rounds),
            )
            if reactions:
                trace.start("L1c_reaction")
                trace.end(
                    "ok" if any(item.status == "sent" for item in reactions) else "error",
                    model_slot=self.profile.reaction_model_key,
                    reactions=receipts,
                    latency_ms=sum(item.latency_ms for item in reactions),
                )
        return decision, reactions

    async def _apply_gate_reaction(
        self,
        hook: ModelGate,
        session: GroupSession,
        history: list[NormalizedMessage],
        trigger: NormalizedMessage,
        generation: int,
        decision: GateDecision,
        targets: list[str],
        reactions: list[GateReactionReceipt],
    ) -> GateReactionReceipt | None:
        started = monotonic()
        choice = await hook.select_reaction(
            self.profile,
            history,
            latest_msg=trigger,
            reason=decision.reason,
            targets=targets,
            reactions=reactions,
            session_id=f"{session.llm_session_id}:reaction",
        )
        if self._context_superseded(session, generation):
            return None
        receipt = GateReactionReceipt(
            round=len(reactions) + 1,
            status="invalid",
            summary="未选出有效的消息和表情。",
        )
        if choice is not None and choice.target_msg_id in targets:
            receipt.target_msg_id = choice.target_msg_id
            receipt.emoji_id = choice.emoji_id
            receipt.preview = choice.preview
            target = f"m{choice.target_msg_id} 上的 {choice.preview}"
            if any(
                item.target_msg_id == choice.target_msg_id and item.emoji_id == choice.emoji_id
                for item in reactions
            ):
                receipt.status = "duplicate"
                receipt.summary = f"本轮已尝试 {target}。"
            else:
                try:
                    await self._sender.set_msg_emoji_like(
                        self.profile.self_id, choice.target_msg_id, choice.emoji_id
                    )
                except OneBotSendError as exc:
                    receipt.status = "failed"
                    receipt.summary = f"{target} 发送失败。"
                    _log.warning(
                        "group_reaction_failed",
                        bot_id=self.profile.bot_id,
                        group_id=session.group_id,
                        source="L1c",
                        target_msg_id=choice.target_msg_id,
                        error_type=type(exc).__name__,
                    )
                else:
                    receipt.status = "sent"
                    receipt.summary = f"已在 {target} 反馈。"
        receipt.latency_ms = int((monotonic() - started) * 1000)
        return receipt

    async def _run_legacy_gate(
        self,
        session: GroupSession,
        received_at: float,
        trigger_message: NormalizedMessage,
        history: list[NormalizedMessage],
        threads: list[ThreadSummary],
        audit: AuditRecord,
        trace: _TurnTrace,
        generation: int,
        gate_reason: str,
    ) -> tuple[GateDecision | None, str | None]:
        registry = self._tool_registry if self.profile.enabled_tools else None
        gate_decision: GateDecision | None = None
        hook = session.gate_hook
        trace.start("L1b_model_gate")
        if self.profile.gate.enabled and isinstance(hook, GateHook):
            catalog = registry.catalog_prompt(self.profile) if registry is not None else ""
            if catalog and isinstance(hook, ModelGate):
                gate_decision = await hook.evaluate(
                    self.profile, history, threads, latest_msg=trigger_message, tool_catalog=catalog
                )
            else:
                gate_decision = await hook.evaluate(
                    self.profile, history, threads, latest_msg=trigger_message
                )
            trace.end(
                "filtered" if gate_decision.action is GateAction.SILENT else "ok",
                action=gate_decision.action,
                reason=gate_decision.reason,
                candidate_target=gate_decision.candidate_target,
                emoji_id=gate_decision.emoji_id,
                need_tools=gate_decision.need_tools,
                model_slot=self.profile.gate_model_key,
                direct_bypass=gate_decision.reason == "direct_address",
                tool_catalog_present=bool(catalog),
                threads_count=len(threads),
                recent_messages_limit=self.profile.gate.recent_messages_limit,
                gate_latency_ms=gate_decision.latency_ms,
            )
            if self._context_superseded(session, generation):
                return gate_decision, "CONTEXT_RESET"
            if not self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]:
                return gate_decision, "FSM_SLEEPING"
            audit.gate_output.update(gate_decision.model_dump(mode="json"), l1a_reason=gate_reason)
            if gate_decision.action is GateAction.SILENT:
                audit.action_type = ActionType.SILENT
                audit.stale_action = "GATE_SILENT"
                self._finish_audit(audit, received_at)
                return gate_decision, audit.stale_action
            if gate_decision.action is GateAction.REACT:
                targets = _reaction_targets(history, threads, trigger_message)
                target = gate_decision.candidate_target
                reaction = BotAction(
                    action=ActionType.REACT,
                    target_msg_id=target
                    if target is not None and target in targets
                    else trigger_message.last_msg_id,
                    emoji_id=gate_decision.emoji_id,
                )
                trace.start("dispatch")
                await self._react(session, reaction, targets, audit, received_at, "GATE_REACT")
                trace.end(
                    "ok" if audit.stale_action == "GATE_REACT" else "error",
                    action=audit.stale_action,
                    source="gate",
                    target_msg_id=audit.target_msg_id,
                    emoji_id=audit.emoji_id,
                    energy_after=round(session.energy, 2),
                    energy_cost=(
                        self.profile.gate.energy_cost_react
                        if audit.stale_action == "GATE_REACT"
                        else 0.0
                    ),
                )
                return gate_decision, audit.stale_action
        elif callable(hook) and not isinstance(hook, GateHook):
            hook_allowed = bool(await hook(self.profile, history))
            audit.gate_output["hook_allowed"] = hook_allowed
            trace.end(
                "ok" if hook_allowed else "filtered",
                allowed=hook_allowed,
                mode="custom_hook",
            )
            if not hook_allowed:
                return gate_decision, "FILTERED"
        else:
            trace.end("skipped", skip_reason="gate_disabled")

        return gate_decision, None

    async def _complete_with_tools(
        self,
        chat_messages: list[ChatMessage],
        session_id: str,
        tools: list[ToolDefinition],
        build_followup: Callable[[Sequence[ToolExecutionResult]], list[ChatMessage]],
        context_is_current: Callable[[], bool],
    ) -> tuple[LLMResult, list[ToolExecutionResult]]:
        sandbox = self._tool_sandbox
        overrides: dict[str, list[ToolDefinition]] = {"tools": tools} if tools else {}
        result = await self._llm.chat_completion(
            self.profile.chat_model_key, chat_messages, session_id=session_id, **overrides
        )
        facts: list[ToolExecutionResult] = []
        if sandbox is not None and tools:
            allowed_names = {tool.name for tool in tools}
            for round_index in range(sandbox.max_rounds):
                calls = [call for call in result.tool_calls if call.name in allowed_names]
                if not calls or not context_is_current():
                    break
                facts.extend(await sandbox.execute(self.profile, calls, round_index=round_index))
                if not context_is_current():
                    break
                followup = build_followup(facts)
                result = await self._llm.chat_completion(
                    self.profile.chat_model_key,
                    followup,
                    session_id=session_id,
                    **(overrides if round_index + 1 < sandbox.max_rounds else {}),
                )
        if result.tool_calls and not result.content.strip():
            result = result.model_copy(update={"content": SILENT_ACTION})
        return result, facts

    async def _resolve_media(self, text: str) -> tuple[str, _Media | None]:
        matches = list(_MEDIA_ACTION.finditer(text))
        if not matches:
            return text, None
        caption = _MEDIA_ACTION.sub("", text).strip()
        if self.workspace is None or len(matches) != 1:
            return caption, None
        kind, relpath = matches[0].groups()
        category = "artworks/" if kind == "image" else "stickers/"
        if not relpath.startswith(category):
            return caption, None
        try:
            path = await asyncio.to_thread(self.workspace.resolve_path, relpath)
        except (OSError, ValueError):
            return caption, None
        return caption, _Media(kind, relpath, path)

    async def _send_reply(
        self,
        session: GroupSession,
        content: str,
        media: _Media | None,
        reply_to: str | None,
        audit: AuditRecord,
        trace: _TurnTrace,
        addressed: bool,
    ) -> bool:
        bubbles = (
            split_reply_bubbles(
                content,
                strict=self.profile.prompt_style == "strict",
                split_lines=self.profile.preset is not None,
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
                if (
                    self.profile.preset is None
                    and not self.fsm.allows_ambient_reply(addressed=addressed)[0]
                ):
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
            energy_cost = 0.0
            if sent_ids:
                if self.profile.preset is None and session.m2_enabled:
                    energy_cost = self.profile.gate.energy_cost_reply
                    session.consume_energy(energy_cost)
                audit.final_reply = (
                    content
                    if self.profile.preset is None and len(sent_ids) == len(bubbles)
                    else confirmed
                )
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
                energy_after=round(session.energy, 2),
                energy_cost=energy_cost,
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
        if media is not None and workspace is not None:
            self._start_background(
                asyncio.to_thread(workspace.mark_shared, media.relpath), "workspace_share_index"
            )
        return message_id

    def _record_mentioned_inspirations(
        self, inspirations: Sequence[InspirationItem], text: str, media: _Media | None
    ) -> None:
        folded = text.casefold()
        for item in inspirations:
            if item.status is not InspirationStatus.LATENT or item.expires_at <= datetime.now(UTC):
                continue
            if (media is not None and item.media_relpath == media.relpath) or any(
                topic.strip() and topic.strip().casefold() in folded for topic in item.topics
            ):
                self._start_background(
                    self._mark_inspiration(item, InspirationStatus.MENTIONED), "inspiration_mention"
                )

    async def _mark_inspiration(self, item: InspirationItem, status: InspirationStatus) -> None:
        if item.id is None or self._inspiration_store is None:
            return
        await self._inspiration_store.mark_inspiration_status(self.profile.bot_id, item.id, status)
        if self._memory_worker is not None:
            self._memory_worker.forget_inspiration(self.profile.bot_id, item.id)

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

    def _hot_context(
        self, session: GroupSession, history: list[NormalizedMessage], threads: list[ThreadSummary]
    ) -> tuple[WarmMemory, list[NormalizedMessage]]:
        memory = (
            self._memory_worker.get_warm_memory(self.profile.bot_id, session.group_id)
            if self._memory_worker is not None
            else WarmMemory()
        )
        cached = [
            summary
            for summary in memory.summaries
            if summary.summary_text
            and (session.context_reset_at is None or summary.created_at > session.context_reset_at)
        ]
        summaries = [*session.summaries, *cached]
        if self._compactor is not None and cached:
            summaries, uncovered = self._compactor.merge_restored_context(summaries, history)
            # The cold replay already applied its watermark, including any same-time arrivals.
            if summaries and (
                not session.summaries
                or summaries[-1].covered_until_msg_id != session.summaries[-1].covered_until_msg_id
            ):
                history = uncovered
        return memory.model_copy(update={"summaries": summaries, "threads": threads}), history

    async def _react(
        self,
        session: GroupSession,
        action: BotAction,
        targets: set[str],
        audit: AuditRecord,
        received_at: float,
        source: str,
    ) -> None:
        audit.action_type = ActionType.REACT
        audit.target_msg_id = action.target_msg_id
        audit.emoji_id = action.emoji_id
        if (
            action.target_msg_id is None
            or action.target_msg_id not in targets
            or not action.emoji_id
        ):
            audit.stale_action = f"{source}_INVALID"
            self._finish_audit(audit, received_at)
            return

        audit.stale_action = f"{source}_FAILED"
        try:
            await self._sender.set_msg_emoji_like(
                self.profile.self_id, action.target_msg_id, action.emoji_id
            )
        except OneBotSendError as exc:
            _log.warning(
                "group_reaction_failed",
                bot_id=self.profile.bot_id,
                group_id=session.group_id,
                source=source,
                target_msg_id=action.target_msg_id,
                emoji_id=action.emoji_id,
                error_type=type(exc).__name__,
            )
        else:
            session.consume_energy(self.profile.gate.energy_cost_react)
            audit.stale_action = source
        finally:
            self._finish_audit(audit, received_at)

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
            if (browsed or not self._indexed) and runtime._memory_worker is not None:
                entries = await asyncio.to_thread(self._workspace.list_files)
                runtime._memory_worker.seed_workspace_files(profile.bot_id, entries)
                self._indexed = True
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
        if not candidates:
            return
        inspiration = await store.pick_shareable_inspiration(
            profile.bot_id, profile.activity.min_interest_score
        )
        if inspiration is None:
            return
        for session in candidates:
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
        processed = process_llm_output(result.content, [], enable_react=False)
        if not processed.content:
            return False
        caption = _MEDIA_ACTION.sub("", processed.content).strip()[:400]
        media = None
        if event.item.media_relpath:
            _, media = await runtime._resolve_media(f"<|act:image:{event.item.media_relpath}|>")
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
        if session.pipeline_lock.locked() or not self._still_eligible(event, session):
            return False
        await runtime._send_bubble(session, caption, media, None)
        await runtime._mark_inspiration(event.item, InspirationStatus.SHARED)
        _log.info("proactive_share_sent", bot_id=profile.bot_id, group_id=event.group_id)
        return True


def _reaction_targets(
    history: Sequence[NormalizedMessage],
    threads: Sequence[ThreadSummary],
    trigger: NormalizedMessage,
) -> set[str]:
    targets = {trigger.msg_id, trigger.last_msg_id}
    for message in history:
        targets.update((message.msg_id, message.last_msg_id))
    for thread in threads:
        targets.update((thread.root_msg_id, thread.latest_msg_id))
    return targets
