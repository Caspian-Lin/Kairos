"""Maintain one bot's conversation state in one group."""

import re
from asyncio import Lock, Task, TimerHandle, create_task, gather, get_running_loop
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic
from uuid import uuid4

import structlog

from kairos.config import BotProfile, CoalesceConfig
from kairos.harness.normalizer import MessageNormalizer, UidAliasTable, coalesce_message
from kairos.harness.thread_tracker import ThreadTracker
from kairos.models import (
    BotFsmState,
    CoalesceTier,
    ContextSummary,
    NormalizedMessage,
    RawGroupEvent,
)
from kairos.protocols import ContextCompactor, GateHook
from kairos.runtime.fsm import allows_reply_in_state

_log = structlog.get_logger(__name__)
_RATE_WINDOW_SECONDS = 60.0
_MEDIA_MARKERS = re.compile(r"\[(?:图片|表情)\]")
_FILLER = re.compile(r"[哈呵嘿嗯哦噢啊喔额欸呃诶唉哇呀呜哼嘻嗷好6~～？?！!。…]+")
_EMOJI = re.compile(r"[\U0001F000-\U0001FAFF\u2600-\u27BF\u200D\uFE0F]+")

type TriggerCallback = Callable[[NormalizedMessage], Awaitable[None]]
type RuntimeGateHook = Callable[[BotProfile, Sequence[NormalizedMessage]], Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class CoalesceStatus:
    tier: CoalesceTier
    inbound_rate_per_min: int
    rpm_utilization: float
    gate_deferred: bool


@dataclass(slots=True)
class _CoalesceBatch:
    first_at: float
    quiet_at: float
    deadline: float
    priority: int
    meaningful: int


class DynamicCoalescer:
    """Track the rate and pending batch of a single group."""

    def __init__(self, config: CoalesceConfig) -> None:
        self._config = config
        self._thresholds = {
            CoalesceTier.ACTIVE: config.calm_rate_max,
            CoalesceTier.BURST: config.active_rate_max,
        }
        self._settings = {
            CoalesceTier.CALM: (
                config.calm_quiet_seconds,
                config.calm_max_seconds,
                config.calm_max_batch,
            ),
            CoalesceTier.ACTIVE: (
                config.active_quiet_seconds,
                config.active_max_seconds,
                config.active_max_batch,
            ),
            CoalesceTier.BURST: (
                config.burst_quiet_seconds,
                config.burst_max_seconds,
                config.burst_max_batch,
            ),
            CoalesceTier.FAST: (config.fast_quiet_seconds, config.fast_max_seconds, None),
        }
        self._arrivals: deque[float] = deque()
        self._recent: deque[str] = deque(maxlen=3)
        self._below_since: dict[CoalesceTier, float] = {}
        self._rate_tier = CoalesceTier.CALM
        self._batch: _CoalesceBatch | None = None

    def _refresh_rate(self, now: float) -> None:
        while self._arrivals and self._arrivals[0] <= now - _RATE_WINDOW_SECONDS:
            rate = len(self._arrivals)
            expired_at = self._arrivals.popleft() + _RATE_WINDOW_SECONDS
            for tier, threshold in self._thresholds.items():
                if rate == threshold:
                    self._below_since[tier] = expired_at

        rate = len(self._arrivals)
        for tier, threshold in self._thresholds.items():
            if rate >= threshold:
                self._below_since.pop(tier, None)
        if rate >= self._config.active_rate_max:
            self._rate_tier = CoalesceTier.BURST
            return

        def cooled(tier: CoalesceTier) -> bool:
            below_since = self._below_since.get(tier)
            return (
                below_since is not None
                and now - below_since >= self._config.hysteresis_down_seconds
            )

        if self._rate_tier == CoalesceTier.BURST:
            if not cooled(CoalesceTier.BURST):
                return
            self._rate_tier = CoalesceTier.ACTIVE
        if rate >= self._config.calm_rate_max:
            self._rate_tier = CoalesceTier.ACTIVE
        elif cooled(CoalesceTier.ACTIVE):
            self._rate_tier = CoalesceTier.CALM

    def status(self, *, now: float | None = None, slot_utilization: float = 0.0) -> CoalesceStatus:
        self._refresh_rate(monotonic() if now is None else now)
        tier = self._rate_tier
        if self._batch is not None and self._batch.priority:
            tier = CoalesceTier.FAST
        elif slot_utilization >= self._config.rpm_soft_ratio:
            tier = CoalesceTier.ACTIVE if tier == CoalesceTier.CALM else CoalesceTier.BURST
        return CoalesceStatus(
            tier,
            len(self._arrivals),
            slot_utilization,
            slot_utilization >= self._config.rpm_hard_ratio,
        )

    def add_message(
        self, message: NormalizedMessage, *, now: float, slot_utilization: float = 0.0
    ) -> tuple[float, bool]:
        """Return the deadline and whether this arrival should replace the trigger."""
        self._refresh_rate(now)
        self._arrivals.append(now)
        priority = 2 if message.is_direct_trigger else int(message.is_reply_to_bot)
        text = message.content.strip()
        meaningful = bool(priority) or (text not in self._recent and not _is_noise(text))
        self._recent.append(text)
        batch = self._batch
        replace = batch is None or (meaningful and priority >= batch.priority)
        if batch is None:
            batch = self._batch = _CoalesceBatch(now, now, float("inf"), priority, 0)
        if meaningful:
            batch.quiet_at = now
            batch.priority = max(priority, batch.priority)
            batch.meaningful += 1

        status = self.status(now=now, slot_utilization=slot_utilization)
        if not meaningful and not replace:
            return batch.deadline, False
        quiet, maximum, max_batch = self._settings[status.tier]
        if (max_batch is not None and batch.meaningful >= max_batch) or batch.deadline <= now:
            batch.deadline = now
        else:
            batch.deadline = min(batch.quiet_at + quiet, batch.first_at + maximum)
        return batch.deadline, replace

    def finish_batch(self) -> None:
        self._batch = None


def _is_noise(text: str) -> bool:
    remaining = _MEDIA_MARKERS.sub("", text).replace(" ", "")
    return (
        not remaining
        or remaining in {"+1", "＋1"}
        or _EMOJI.fullmatch(remaining) is not None
        or (len(remaining) <= 4 and _FILLER.fullmatch(remaining) is not None)
    )


@dataclass(slots=True)
class _PendingTrigger:
    first_at: float
    deadline: float
    message: NormalizedMessage
    callback: TriggerCallback


class GroupSession:
    """Buffer group messages and debounce the serialized pipeline callbacks."""

    def __init__(
        self,
        profile: BotProfile,
        group_id: int,
        gate_hook: GateHook | RuntimeGateHook | None = None,
        *,
        adaptive: bool = False,
    ) -> None:
        self.profile = profile
        self.group_id = group_id
        self.llm_session_id = f"ses_{uuid4().hex}"
        self.gate_hook = gate_hook
        self._adaptive = adaptive
        self.coalescer = DynamicCoalescer(profile.coalesce)
        self.m2_enabled = (
            profile.gate.enabled or profile.compaction.enabled or profile.memory.enabled
        )
        self.thread_tracker = ThreadTracker() if self.m2_enabled else None
        self.summaries: list[ContextSummary] = []
        self.context_reset_at: datetime | None = None
        self.context_generation = 0
        self._reset_watermark: ContextSummary | None = None
        self._arrivals_during_reset: int | None = None
        self._latest_receipt: tuple[datetime, str] | None = None
        self.energy = profile.gate.energy_max
        self._energy_updated_at = monotonic()
        ring_limit = profile.ring_buffer_size
        if adaptive and profile.compaction.enabled:
            ring_limit = max(
                ring_limit,
                profile.compaction.epoch_trigger_messages + profile.coalesce.burst_max_batch,
            )
        self.buffer: deque[NormalizedMessage] = deque(maxlen=ring_limit)
        self.seq = 0
        self.alias_table = UidAliasTable()
        self.bot_msg_ids: deque[str] = deque(maxlen=100)
        self.pipeline_lock = Lock()
        self.last_bot_reply_at: float | None = None
        self.consecutive_peer_bot_turns = 0
        self._normalizer = MessageNormalizer(
            profile.bot_id,
            profile.self_id,
            self.alias_table,
            bot_name=profile.nickname if not adaptive and profile.preset is None else "",
            bot_names=profile.trigger_names,
        )
        self._pending: _PendingTrigger | None = None
        self._timer: TimerHandle | None = None
        self._trigger_task: Task[None] | None = None
        self._closed = False

    def warmup(
        self,
        history: Sequence[NormalizedMessage],
        summaries: Sequence[ContextSummary] = (),
        *,
        compactor: ContextCompactor | None = None,
        history_after_reset: bool = False,
    ) -> None:
        """Rebuild a fresh session from persisted individual arrivals in time order."""
        scoped = [
            message
            for message in history
            if message.bot_id == self.profile.bot_id
            and message.group_id == self.group_id
            and not message.is_kairos_notice
        ]
        replay = scoped
        if summaries:
            scoped_summaries = [
                summary
                for summary in summaries
                if summary.bot_id == self.profile.bot_id and summary.group_id == self.group_id
            ]
            marker = max(
                (summary for summary in scoped_summaries if not summary.summary_text),
                key=lambda summary: summary.created_at,
                default=None,
            )
            if marker is not None:
                self.context_reset_at = marker.created_at
                self._reset_watermark = marker
                scoped_summaries = [
                    summary
                    for summary in scoped_summaries
                    if summary.summary_text and summary.created_at > marker.created_at
                ]
                if not history_after_reset:
                    # The store returns tied timestamps in arrival order.
                    anchor = next(
                        (
                            index
                            for index, message in enumerate(scoped)
                            if message.last_msg_id == marker.covered_until_msg_id
                        ),
                        len(scoped),
                    )
                    anchor_matches_time = (
                        anchor < len(scoped) and scoped[anchor].latest_at == marker.covered_until_at
                    )
                    replay = [
                        message
                        for index, message in enumerate(scoped)
                        if message.latest_at > marker.covered_until_at
                        or (
                            anchor_matches_time
                            and index > anchor
                            and message.latest_at == marker.covered_until_at
                        )
                    ]
            if compactor is not None:
                self.summaries, replay = compactor.merge_restored_context(scoped_summaries, replay)
            # Covered messages still identify known speakers and earlier bot receipts.
            replay_ids = {message.msg_id for message in replay}
            for message in scoped:
                if message.msg_id not in replay_ids:
                    if message.is_bot:
                        self.bot_msg_ids.append(message.msg_id)
                    else:
                        self.alias_table.restore_alias(message.sender_qq, message.sender_alias)
        for message in replay:
            if not message.is_bot:
                self.alias_table.restore_alias(message.sender_qq, message.sender_alias)
            self._append_message(message)
        if scoped:
            self._latest_receipt = (scoped[-1].latest_at, scoped[-1].last_msg_id)

    def reset_context(self, keep_latest: int = 0) -> ContextSummary | None:
        """Drop the failed context and return the cutoff for the durable replay."""
        if self._arrivals_during_reset is not None:
            # An in-flight manual reset owns the boundary until its write finishes.
            return None
        keep_latest = max(0, keep_latest)
        split = max(0, len(self.buffer) - keep_latest)
        old = list(self.buffer)[:split]
        latest_receipt = self._latest_receipt if keep_latest == 0 else None
        marker = (
            self._make_reset_watermark(old, latest_receipt) if old or keep_latest == 0 else None
        )
        self._apply_context_reset(keep_latest, marker)
        return marker

    async def reset_context_durably(
        self, save_watermark: Callable[[ContextSummary], Awaitable[ContextSummary | None]]
    ) -> ContextSummary:
        """Persist the reset before applying it, preserving arrivals during the write."""
        if self._arrivals_during_reset is not None:
            raise RuntimeError("Context reset already in progress")
        marker = self._make_reset_watermark(list(self.buffer), self._latest_receipt)
        self._arrivals_during_reset = 0
        try:
            persisted_marker = await save_watermark(marker)
            marker = persisted_marker if persisted_marker is not None else marker
            self._apply_context_reset(self._arrivals_during_reset, marker)
        finally:
            self._arrivals_during_reset = None
        return marker

    def snapshot_for_manual_compaction(
        self,
    ) -> tuple[list[NormalizedMessage], list[ContextSummary]]:
        """Capture one view of the buffer and its summaries while holding pipeline_lock."""
        return list(self.buffer), list(self.summaries)

    def _apply_context_reset(self, keep_latest: int, marker: ContextSummary | None) -> None:
        retained = list(self.buffer)[-keep_latest:] if keep_latest else []
        self.summaries.clear()
        self.context_reset_at = marker.created_at if marker is not None else datetime.now(UTC)
        if marker is not None:
            self._reset_watermark = marker
        self.context_generation += 1
        self.llm_session_id = f"ses_{uuid4().hex}"
        self.buffer.clear()
        self.buffer.extend(retained)
        if self.thread_tracker is not None:
            self.thread_tracker = ThreadTracker()
            for message in retained:
                self.thread_tracker.observe(message)
        if self._pending is not None and all(
            message.msg_id != self._pending.message.msg_id for message in retained
        ):
            self._pending = None
            self.coalescer.finish_batch()
            self._arm_timer()

    def _make_reset_watermark(
        self, old: list[NormalizedMessage], latest_receipt: tuple[datetime, str] | None
    ) -> ContextSummary:
        boundaries = [
            (summary.covered_until_at, summary.covered_until_msg_id) for summary in self.summaries
        ]
        if self._reset_watermark is not None:
            boundaries.append(
                (self._reset_watermark.covered_until_at, self._reset_watermark.covered_until_msg_id)
            )
        boundaries.extend((message.latest_at, message.last_msg_id) for message in old)
        covered_at, covered_id = max(
            reversed(boundaries),
            key=lambda boundary: boundary[0],
            default=(datetime.min.replace(tzinfo=UTC), f"reset:{uuid4().hex}"),
        )
        # Timestamps can disagree with receipt order, such as after a bot reply
        # with microseconds. Retain the latest time for a missing-anchor fallback.
        if latest_receipt is not None:
            covered_at = max(covered_at, latest_receipt[0])
            covered_id = latest_receipt[1]
        elif old:
            covered_id = old[-1].last_msg_id
        return ContextSummary(
            bot_id=self.profile.bot_id,
            group_id=self.group_id,
            summary_text="",
            covered_until_msg_id=covered_id,
            covered_until_at=covered_at,
            token_estimate=0,
            created_at=datetime.now(UTC),
        )

    def ingest_event(
        self, event: RawGroupEvent, hosted_bot_ids: set[int]
    ) -> tuple[NormalizedMessage | None, bool]:
        """Ingest synchronously and return the individual row for persistence."""
        if event.self_id != self.profile.self_id or event.group_id != self.group_id:
            return None, False

        message = self._normalizer.normalize(event, self.bot_msg_ids, hosted_bot_ids)
        if message is None or message.is_kairos_notice:
            return None, False
        if not message.is_bot and not message.is_peer_bot:
            self.consecutive_peer_bot_turns = 0
        return message, self._append_message(message)

    def record_bot_message(
        self,
        msg_id: str,
        content: str,
        created_at: datetime,
        reply_to_msg_id: str | None = None,
    ) -> NormalizedMessage:
        message = NormalizedMessage(
            bot_id=self.profile.bot_id,
            group_id=self.group_id,
            msg_id=msg_id,
            last_msg_id=msg_id,
            sender_qq=self.profile.self_id,
            sender_alias=self.profile.nickname,
            content=content,
            reply_to_msg_id=reply_to_msg_id,
            is_bot=True,
            is_at_bot=False,
            is_reply_to_bot=False,
            is_peer_bot=False,
            created_at=created_at,
            latest_at=created_at,
        )
        self._append_message(message)
        self.last_bot_reply_at = monotonic()
        return message

    def evaluate_l1a_gate(
        self,
        latest_msg: NormalizedMessage,
        now_mono: float,
        *,
        fsm_state: BotFsmState = BotFsmState.CHATTING,
        slot_utilization: float = 0.0,
    ) -> tuple[bool, str]:
        """Apply group-level rules and count a peer turn on admission."""
        rate = self.profile.rate_limit
        addressed = latest_msg.is_direct_trigger if self._adaptive else latest_msg.addresses_bot
        allowed, reason = allows_reply_in_state(
            fsm_state,
            addressed=addressed,
            wake_on_direct_address=self.profile.schedule.wake_on_direct_address,
        )
        if not allowed:
            return allowed, reason
        if self._adaptive:
            if (
                not addressed
                and self.profile.gate.enabled
                and slot_utilization >= self.profile.coalesce.rpm_hard_ratio
            ):
                return False, "provider_rpm_limit"
        elif self.profile.gate.enabled:
            self._recover_energy(now_mono)
            gate = self.profile.gate
            if not addressed and self.energy < min(gate.energy_cost_reply, gate.energy_cost_react):
                return False, "low_energy"
        if latest_msg.is_peer_bot and self.consecutive_peer_bot_turns >= rate.peer_bot_max_turns:
            return False, "peer_bot_limit"
        if (
            not self._adaptive
            and not addressed
            and self.last_bot_reply_at is not None
            and now_mono - self.last_bot_reply_at < rate.cooldown_seconds
        ):
            return False, "cooldown"
        if not self._adaptive and not addressed and self.profile.trigger_mode != "all_with_veto":
            return False, self.profile.trigger_mode or "not_addressed"
        if latest_msg.is_peer_bot:
            self.consecutive_peer_bot_turns += 1
        return True, "pass"

    def consume_energy(self, cost: float) -> None:
        self._recover_energy(monotonic())
        self.energy = max(0.0, self.energy - cost)

    def _recover_energy(self, now_mono: float) -> None:
        elapsed = max(0.0, now_mono - self._energy_updated_at)
        gate = self.profile.gate
        self.energy = min(gate.energy_max, self.energy + elapsed * gate.energy_recover_per_min / 60)
        self._energy_updated_at = max(self._energy_updated_at, now_mono)

    def schedule_trigger(
        self,
        msg: NormalizedMessage,
        callback: TriggerCallback,
        *,
        buffered: NormalizedMessage | None = None,
        slot_utilization: float = 0.0,
    ) -> None:
        """Coalesce waiting work and preserve the earliest addressed-message deadline."""
        if self._closed:
            return

        now = monotonic()
        pending = self._pending
        if self._adaptive:
            deadline, replace = self.coalescer.add_message(
                msg, now=now, slot_utilization=slot_utilization
            )
            if pending is None or replace:
                first_at = pending.first_at if pending is not None else now
                self._pending = _PendingTrigger(first_at, deadline, msg, callback)
            else:
                if pending.deadline == deadline:
                    return
                pending.deadline = deadline
            self._arm_timer()
            return

        debounce = self.profile.debounce
        first_at = pending.first_at if pending is not None else now
        deadline = min(now + debounce.normal_seconds, first_at + debounce.max_wait_seconds)
        preset = self.profile.preset is not None
        addressed = msg.is_direct_trigger if preset else msg.addresses_bot
        message = (buffered or msg) if addressed else msg
        if addressed:
            deadline = min(deadline, now + debounce.mention_seconds)
        if pending is not None:
            pending_addressed = (
                pending.message.is_direct_trigger if preset else pending.message.addresses_bot
            )
            if addressed or pending_addressed or pending.deadline <= now:
                deadline = min(deadline, pending.deadline)
            if pending_addressed and not addressed:
                message = pending.message
                if buffered is not None and buffered.msg_id == message.msg_id:
                    message = buffered

        self._pending = _PendingTrigger(first_at, deadline, message, callback)
        self._arm_timer()

    def close(self) -> None:
        """Cancel waiting and running triggers so ingress can be shut down safely."""
        if self._closed:
            return
        self._closed = True
        self._pending = None
        self.coalescer.finish_batch()
        self._arm_timer()
        if self._trigger_task is not None:
            self._trigger_task.cancel()

    async def wait_closed(self) -> None:
        """Wait for cancellation cleanup after close()."""
        if self._trigger_task is not None:
            await gather(self._trigger_task, return_exceptions=True)

    def _append_message(self, incoming: NormalizedMessage) -> bool:
        self._latest_receipt = (incoming.latest_at, incoming.last_msg_id)
        if self.thread_tracker is not None:
            self.thread_tracker.observe(incoming)
        # A database write can suspend a reset while the gateway keeps ingesting.
        coalescible = self.buffer if not self._adaptive and self._arrivals_during_reset != 0 else ()
        message, merged = coalesce_message(coalescible, incoming)
        if merged:
            self.buffer[-1] = message
        else:
            self.buffer.append(message)
            if self._arrivals_during_reset is not None:
                self._arrivals_during_reset += 1
        if incoming.is_bot:
            self.bot_msg_ids.append(incoming.msg_id)
        self.seq += 1
        return merged

    def _arm_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        # An active pipeline needs only one waiting trigger, however long inference takes.
        if self._pending is not None and self._trigger_task is None:
            delay = max(0.0, self._pending.deadline - monotonic())
            self._timer = get_running_loop().call_later(delay, self._start_trigger)

    def _start_trigger(self) -> None:
        self._timer = None
        pending = self._pending
        if pending is None:
            return
        self._pending = None
        self.coalescer.finish_batch()
        task = create_task(self._run_trigger(pending))
        self._trigger_task = task
        task.add_done_callback(self._trigger_done)

    async def _run_trigger(self, pending: _PendingTrigger) -> None:
        await pending.callback(pending.message)

    def _trigger_done(self, task: Task[None]) -> None:
        self._trigger_task = None
        if not task.cancelled() and (error := task.exception()) is not None:
            _log.error(
                "group_trigger_failed",
                bot_id=self.profile.bot_id,
                group_id=self.group_id,
                error_type=type(error).__name__,
            )
        self._arm_timer()
