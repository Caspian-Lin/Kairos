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
from kairos.gateway.onebot_ws import OneBotSendError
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


def _online_greeting(hour: int) -> str:
    if 5 <= hour < 11:
        return "早上好"
    if 11 <= hour < 18:
        return "中午好"
    return "晚上好"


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
        self.received_at = received_at
        self.trace_id = uuid4().hex
        self.message = message
        self.fsm_state = fsm_state
        self.branch: list[str] = []
        self.gate_action: str | None = None
        self.vetoed = False
        self.stale_action: str | None = None
        self.sent_bubbles = 0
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
        self, status: Literal["ok", "skipped", "filtered", "error"] = "ok", **detail: Any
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
                    latency_ms=int((monotonic() - self.started) * 1000),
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
            self.trace.steps = [
                steps[stage] if stage in steps else PipelineStep(stage=stage, status="skipped")
                for stage in _TRACE_STAGES
            ]
            try:
                store.record(self.trace)
            except Exception as exc:  # noqa: BLE001 - Telemetry cannot interrupt chat.
                _log.warning("pipeline_trace_write_failed", error_type=type(exc).__name__)
        _log.info(
            "pipeline_decision",
            trace_id=self.trace_id,
            bot_id=self.message.bot_id,
            group_id=self.message.group_id,
            msg_id=self.message.last_msg_id,
            fsm_state=self.fsm_state,
            outcome=outcome,
            decision_branch="->".join((f"FSM:{self.fsm_state}", *self.branch, outcome)),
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
            if workspace is not None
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
        threads = (
            session.thread_tracker.active_threads(audit.created_at)
            if session.thread_tracker
            else []
        )
        gate_decision: GateDecision | None = None
        hook = session.gate_hook
        trace.start("L1b_model_gate")
        registry = self._tool_registry if self.profile.enabled_tools else None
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
                return "CONTEXT_RESET"
            if not self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]:
                return "FSM_SLEEPING"
            audit.gate_output.update(gate_decision.model_dump(mode="json"), l1a_reason=gate_reason)
            if gate_decision.action is GateAction.SILENT:
                audit.action_type = ActionType.SILENT
                audit.stale_action = "GATE_SILENT"
                self._finish_audit(audit, received_at)
                return audit.stale_action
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
                return audit.stale_action
        elif callable(hook) and not isinstance(hook, GateHook):
            hook_allowed = bool(await hook(self.profile, history))
            audit.gate_output["hook_allowed"] = hook_allowed
            trace.end(
                "ok" if hook_allowed else "filtered",
                allowed=hook_allowed,
                mode="custom_hook",
            )
            if not hook_allowed:
                return "FILTERED"
        else:
            trace.end("skipped", skip_reason="gate_disabled")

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
        if (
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
        build_context = partial(
            ContextBuilder.build_messages,
            self.profile,
            history,
            roster,
            warm_memory=warm_memory,
            gate_decision=gate_decision,
            token_budget=token_budget,
            enable_react=session.m2_enabled,
        )
        chat_messages = build_context()
        inspected: dict[str, Any] | None = None
        if trace.trace is not None:
            try:
                inspected = ContextBuilder.inspect_context(
                    self.profile,
                    history,
                    roster,
                    token_budget=token_budget,
                    attached_tools=tools,
                    request_messages=chat_messages,
                )
                trace.trace.request_context = inspected
            except Exception as exc:  # noqa: BLE001 - Request inspection is optional telemetry.
                _log.warning("pipeline_context_inspection_failed", error_type=type(exc).__name__)
        trace.end(
            turns=len(chat_messages),
            history_messages=len(history),
            roster_count=len(roster),
            roster=list(roster[:12]),
            estimated_usage=inspected["total_tokens"] if inspected is not None else None,
            budget_limit=token_budget,
            tool_usage=inspected["tool_tokens"] if inspected is not None else 0,
            prompt_style=self.profile.prompt_style,
            has_reminder=bool(self.profile.instruction_reminder.strip()),
            enable_react=session.m2_enabled,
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
        trace.end(
            model=result.model,
            model_slot=self.profile.chat_model_key,
            prompt_usage=result.prompt_tokens,
            completion_usage=result.completion_tokens,
            llm_latency_ms=result.latency_ms,
            output_chars=len(result.content),
            raw_output_preview=result.content[:600],
            tool_calls=[call.name for call in result.tool_calls],
            tool_results=[fact.model_dump(mode="json") for fact in facts],
        )
        if self._context_superseded(session, generation):
            return "CONTEXT_RESET"
        if not self.fsm.allows_ambient_reply(addressed=trigger_message.addresses_bot)[0]:
            return "FSM_SLEEPING"
        trace.start("postprocess")
        processed = process_llm_output(
            result.content,
            [message.content for message in targets_history if message.is_bot],
            enable_react=session.m2_enabled,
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
                sent_ids = await self._send_reply(
                    session, reply_text, media, reply_to, trace, trigger_message.addresses_bot
                )
                if not sent_ids:
                    trace.end("filtered", reason="fsm_sleeping")
                    return "FSM_SLEEPING"
                audit.final_reply = reply_text
                energy_cost = 0.0
                if session.m2_enabled:
                    energy_cost = self.profile.gate.energy_cost_reply
                    session.consume_energy(energy_cost)
                trace.end(
                    action=action,
                    source="main",
                    message_id=sent_ids[-1],
                    message_ids=sent_ids,
                    sent_bubbles=len(sent_ids),
                    reply_to_msg_id=reply_to,
                    sent_preview=reply_text[:400],
                    media_relpath=media.relpath if media is not None else None,
                    media_kind=media.kind if media is not None else None,
                    energy_after=round(session.energy, 2),
                    energy_cost=energy_cost,
                )
                if warm_memory is not None:
                    self._record_mentioned_inspirations(warm_memory.inspirations, reply_text, media)
        finally:
            self._finish_audit(audit, received_at)
        if (
            processed.vetoed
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
        trace: _TurnTrace,
        addressed: bool,
    ) -> list[str]:
        split = self.profile.reply_split
        bubbles = (
            split_reply_bubbles(
                content, max_bubbles=split.max_bubbles, split_paragraphs=split.split_paragraphs
            )
            if split.enabled and content
            else [content]
        )
        sent_ids: list[str] = []
        generation = session.context_generation
        for index, bubble in enumerate(bubbles):
            if index > 0:
                delay = min(
                    split.max_delay_seconds, max(split.min_delay_seconds, len(bubble) * 0.04)
                )
                if delay > 0:
                    await asyncio.sleep(delay)
            if (
                self._context_superseded(session, generation)
                or not self.fsm.allows_ambient_reply(addressed=addressed)[0]
            ):
                break
            message_id = await self._send_bubble(
                session, bubble, media if index == 0 else None, reply_to if index == 0 else None
            )
            sent_ids.append(message_id)
            trace.sent_bubbles = len(sent_ids)
        return sent_ids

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
