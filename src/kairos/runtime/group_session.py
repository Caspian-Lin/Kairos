"""Maintain one bot's conversation state in one group."""

import re
from asyncio import Lock, Task, TimerHandle, create_task, gather, get_running_loop
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from time import monotonic
from typing import Literal
from uuid import uuid4

import structlog

from kairos.config import BotProfile, CoalesceConfig
from kairos.harness.emoji_catalog import EmojiKey, ReactionTarget
from kairos.harness.normalizer import MessageNormalizer, UidAliasTable, clean_nickname
from kairos.harness.thread_tracker import ThreadTracker
from kairos.models import (
    BotFsmState,
    CoalesceTier,
    ContextSummary,
    EmojiLikeNoticeEvent,
    NormalizedMessage,
    RawGroupEvent,
)
from kairos.protocols import ContextCompactor, GateHook
from kairos.runtime.fsm import allows_reply_in_state

_log = structlog.get_logger(__name__)
_RATE_WINDOW_SECONDS = 60.0
_MEDIA_MARKERS = re.compile(r"\[(?:图片|表情|QQ表情|表情包)(?::[^\[\]]+)?\]")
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
    quiet_wait_seconds: float
    max_wait_seconds: float
    pending: bool


@dataclass(slots=True)
class _CoalesceBatch:
    first_at: float
    quiet_at: float
    deadline: float
    priority: int
    meaningful: int
    tier: CoalesceTier = CoalesceTier.CALM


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

    def status(
        self, *, now: float | None = None, slot_utilization: float = 0.0, scheduled: bool = False
    ) -> CoalesceStatus:
        self._refresh_rate(monotonic() if now is None else now)
        tier = self._rate_tier
        if scheduled and self._batch is not None:
            tier = self._batch.tier
        elif self._batch is not None and self._batch.priority:
            tier = CoalesceTier.FAST
        elif slot_utilization >= self._config.rpm_soft_ratio:
            tier = CoalesceTier.ACTIVE if tier == CoalesceTier.CALM else CoalesceTier.BURST
        quiet, maximum, _ = self._settings[tier]
        return CoalesceStatus(
            tier=tier,
            inbound_rate_per_min=len(self._arrivals),
            rpm_utilization=slot_utilization,
            gate_deferred=slot_utilization >= self._config.rpm_hard_ratio,
            quiet_wait_seconds=quiet,
            max_wait_seconds=maximum,
            pending=self._batch is not None,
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
        batch.tier = status.tier
        _, _, max_batch = self._settings[batch.tier]
        if (max_batch is not None and batch.meaningful >= max_batch) or batch.deadline <= now:
            batch.deadline = now
        else:
            batch.deadline = min(
                batch.quiet_at + status.quiet_wait_seconds, batch.first_at + status.max_wait_seconds
            )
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
    ) -> None:
        self.profile = profile
        self.group_id = group_id
        self.llm_session_id = f"ses_{uuid4().hex}"
        self.gate_hook = gate_hook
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
        ring_limit = profile.ring_buffer_size
        if profile.compaction.enabled:
            ring_limit = max(
                ring_limit,
                profile.compaction.epoch_trigger_messages + profile.coalesce.burst_max_batch,
            )
        self.buffer: deque[NormalizedMessage] = deque(maxlen=ring_limit)
        self.message_reactions: dict[str, dict[EmojiKey, set[int]]] = {}
        self.bot_reacted_targets: set[ReactionTarget] = set()
        self.human_messages_since_reaction = 0
        self._has_reacted = False
        self._recent_reaction_times: deque[float] = deque()
        self._recent_reaction_emojis: dict[EmojiKey, float] = {}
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
            bot_names=profile.trigger_names,
        )
        self._pending: _PendingTrigger | None = None
        self._timer: TimerHandle | None = None
        self._trigger_task: Task[None] | None = None
        self.running_window: CoalesceStatus | None = None
        self.recent_metadata_echo = False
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
                    if message.is_bot and message.event_kind == "message":
                        self.bot_msg_ids.append(message.msg_id)
                    elif not message.is_bot:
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
        self.prune_message_reactions()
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
            if event.sender_card.strip() or event.sender_nickname.strip():
                speaker_id, _, _ = message.sender_alias.partition(":")
                current = clean_nickname(event.sender_card, event.sender_nickname)
                alias = f"{speaker_id}:{current}"
                if alias != message.sender_alias:
                    self.alias_table.restore_alias(message.sender_qq, alias)
                    message = message.model_copy(update={"sender_alias": alias})
        self._append_message(message)
        return message, False

    def record_bot_message(
        self,
        msg_id: str,
        content: str,
        created_at: datetime,
        reply_to_msg_id: str | None = None,
        *,
        event_kind: Literal["message", "reaction"] = "message",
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
            event_kind=event_kind,
        )
        self._append_message(message)
        if event_kind == "message":
            self.last_bot_reply_at = monotonic()
        return message

    def has_message(self, msg_id: str) -> bool:
        return any(
            message.event_kind == "message" and msg_id in (message.msg_id, message.last_msg_id)
            for message in self.buffer
        )

    def observe_reaction(self, notice: EmojiLikeNoticeEvent) -> None:
        if notice.group_id != self.group_id or not self.has_message(notice.message_id):
            return
        key = notice.emoji_key
        if notice.is_add:
            self.message_reactions.setdefault(notice.message_id, {}).setdefault(key, set()).add(
                notice.user_qq
            )
        elif (reactions := self.message_reactions.get(notice.message_id)) and key in reactions:
            reactions[key].discard(notice.user_qq)
            if not reactions[key]:
                del reactions[key]
            if not reactions:
                del self.message_reactions[notice.message_id]

    def prune_message_reactions(self) -> None:
        message_ids = {
            msg_id
            for message in self.buffer
            if message.event_kind == "message"
            for msg_id in (message.msg_id, message.last_msg_id)
        }
        for msg_id in self.message_reactions.keys() - message_ids:
            del self.message_reactions[msg_id]
        self.bot_reacted_targets.intersection_update(
            target for target in self.bot_reacted_targets if target[0] in message_ids
        )

    def reaction_budget_available(self, *, now: float | None = None) -> bool:
        instant = monotonic() if now is None else now
        config = self.profile.reaction_cooldown
        while (
            self._recent_reaction_times
            and self._recent_reaction_times[0] <= instant - config.window_seconds
        ):
            self._recent_reaction_times.popleft()
        return len(self._recent_reaction_times) < config.max_per_window and (
            not self._has_reacted
            or self.human_messages_since_reaction >= config.min_human_messages_between
        )

    def cooling_reaction_emojis(self, *, now: float | None = None) -> set[EmojiKey]:
        instant = monotonic() if now is None else now
        cutoff = instant - self.profile.reaction_cooldown.same_emoji_cooldown_seconds
        self._recent_reaction_emojis = {
            key: used_at
            for key, used_at in self._recent_reaction_emojis.items()
            if used_at > cutoff
        }
        return set(self._recent_reaction_emojis)

    def remember_bot_reaction(
        self, target: str, key: EmojiKey, *, now: float | None = None
    ) -> None:
        instant = monotonic() if now is None else now
        self._has_reacted = True
        self._recent_reaction_times.append(instant)
        self._recent_reaction_emojis[key] = instant
        self.human_messages_since_reaction = 0
        if self.has_message(target):
            self.bot_reacted_targets.add((target, *key))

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
        addressed = latest_msg.is_direct_trigger
        allowed, reason = allows_reply_in_state(
            fsm_state,
            addressed=addressed,
            wake_on_direct_address=self.profile.schedule.wake_on_direct_address,
        )
        if not allowed:
            return allowed, reason
        if not addressed:
            if self.profile.gate.enabled:
                if slot_utilization >= self.profile.coalesce.rpm_hard_ratio:
                    return False, "provider_rpm_limit"
            elif self.profile.trigger_mode != "all_with_veto":
                return False, self.profile.trigger_mode or "not_addressed"
        if latest_msg.is_peer_bot and self.consecutive_peer_bot_turns >= rate.peer_bot_max_turns:
            return False, "peer_bot_limit"
        if latest_msg.is_peer_bot:
            self.consecutive_peer_bot_turns += 1
        return True, "pass"

    def schedule_trigger(
        self,
        msg: NormalizedMessage,
        callback: TriggerCallback,
        *,
        slot_utilization: float = 0.0,
    ) -> None:
        """Coalesce waiting work and preserve the highest-priority trigger."""
        if self._closed:
            return

        deadline, replace = self.coalescer.add_message(
            msg, now=monotonic(), slot_utilization=slot_utilization
        )
        pending = self._pending
        if pending is None or replace:
            self._pending = _PendingTrigger(deadline, msg, callback)
        elif pending.deadline == deadline:
            return
        else:
            pending.deadline = deadline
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

    def _append_message(self, incoming: NormalizedMessage) -> None:
        self._latest_receipt = (incoming.latest_at, incoming.last_msg_id)
        evicting = len(self.buffer) == self.buffer.maxlen
        self.buffer.append(incoming)
        if evicting and (self.message_reactions or self.bot_reacted_targets):
            self.prune_message_reactions()
        if self._arrivals_during_reset is not None:
            self._arrivals_during_reset += 1
        if incoming.event_kind == "reaction":
            return
        if self.thread_tracker is not None:
            self.thread_tracker.observe(incoming)
        if incoming.is_bot:
            self.bot_msg_ids.append(incoming.msg_id)
        elif not incoming.is_peer_bot:
            self.human_messages_since_reaction += 1
        self.seq += 1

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
        self.running_window = self.coalescer.status(scheduled=True)
        self.coalescer.finish_batch()
        task = create_task(self._run_trigger(pending))
        self._trigger_task = task
        task.add_done_callback(self._trigger_done)

    async def _run_trigger(self, pending: _PendingTrigger) -> None:
        await pending.callback(pending.message)

    def _trigger_done(self, task: Task[None]) -> None:
        self._trigger_task = None
        self.running_window = None
        if not task.cancelled() and (error := task.exception()) is not None:
            _log.error(
                "group_trigger_failed",
                bot_id=self.profile.bot_id,
                group_id=self.group_id,
                error_type=type(error).__name__,
            )
        self._arm_timer()
