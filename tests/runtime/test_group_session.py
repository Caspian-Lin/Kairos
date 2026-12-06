import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, CoalesceConfig
from kairos.harness.compactor import DefaultContextCompactor
from kairos.models import (
    BotFsmState,
    CoalesceTier,
    ContextSummary,
    EmojiLikeNoticeEvent,
    NormalizedMessage,
    RawGroupEvent,
)
from kairos.protocols import LLMClient
from kairos.runtime import group_session
from kairos.runtime.group_session import DynamicCoalescer, GroupSession

_NOW = datetime(2026, 10, 1, tzinfo=UTC)
_GROUP = 2468
_SELF = 10001
_PEER = 10002
_USER = 10003
_HOSTED = {_SELF, _PEER}


@pytest.fixture
async def session() -> AsyncIterator[GroupSession]:
    profile = runtime_config(
        BotProfile,
        bot_id="companion",
        self_id=_SELF,
        nickname="助手",
        persona_prompt="",
        chat_model_key="chat",
        trigger_mode="all_with_veto",
        ring_buffer_size=3,
    )
    group = GroupSession(profile, _GROUP)
    try:
        yield group
    finally:
        group.close()
        await group.wait_closed()


def _event(msg_id: int, text: str, sender: int = _USER) -> RawGroupEvent:
    return RawGroupEvent(
        self_id=_SELF,
        group_id=_GROUP,
        msg_id=str(msg_id),
        sender_qq=sender,
        sender_nickname="群友",
        sender_card="",
        segments=[],
        raw_message=text,
        timestamp=_NOW + timedelta(seconds=msg_id),
    )


def _ingest(
    session: GroupSession, msg_id: int, text: str, sender: int = _USER
) -> NormalizedMessage:
    result, _ = session.ingest_event(_event(msg_id, text, sender), _HOSTED)
    assert result is not None
    return result


def test_reaction_state_prunes_with_buffer_and_cooldown_ignores_bots(session: GroupSession):
    _ingest(session, 1, "群友开始聊天")
    notice = EmojiLikeNoticeEvent(
        group_id=_GROUP,
        message_id="1",
        user_qq=_USER,
        emoji_id="76",
        is_add=True,
    )
    session.observe_reaction(notice)
    assert session.message_reactions == {"1": {("76", "1"): {_USER}}}
    assert session.reaction_budget_available(now=0)
    session.remember_bot_reaction("1", ("76", "1"), now=0)
    session.record_bot_message("2", "收到", _NOW)
    _ingest(session, 3, "另一个机器人也来了", _PEER)
    assert session.human_messages_since_reaction == 0
    for msg_id in (4, 5, 6):
        _ingest(session, msg_id, f"第 {msg_id} 条消息")
    assert not session.message_reactions and not session.bot_reacted_targets
    assert session.reaction_budget_available(now=10)
    assert session.cooling_reaction_emojis(now=599) == {("76", "1")}
    assert not session.cooling_reaction_emojis(now=600)
    session.observe_reaction(notice.model_copy(update={"message_id": "6"}))
    session.reset_context()
    assert not session.message_reactions


def test_adaptive_window_preserves_the_first_arrival_and_folds_noise(
    session: GroupSession,
) -> None:
    window = DynamicCoalescer(runtime_config(CoalesceConfig, calm_rate_max=24, calm_max_batch=20))
    normal = _ingest(session, 1, "先来聊一件事")
    assert window.add_message(normal, now=0) == (2, True)
    for msg_id, text in enumerate(
        ("[CQ:face,id=13]", "[CQ:image,file=example]", normal.content, "+1", "嗯嗯"), 2
    ):
        assert window.add_message(_ingest(session, msg_id, text), now=msg_id / 4) == (2, False)
    assert window.add_message(_ingest(session, 7, "再讲个相关的事"), now=1.75) == (3.75, True)
    assert window.add_message(_ingest(session, 8, "这里还有新细节"), now=3.5) == (5, True)
    assert window.add_message(_ingest(session, 9, "最终结果是这样"), now=4.9) == (5, True)


def test_adaptive_window_releases_a_full_batch_without_counting_noise(
    session: GroupSession,
) -> None:
    window = DynamicCoalescer(runtime_config(CoalesceConfig))
    for index, text in enumerate(("开始测试", "讲一件事", "再说一个细节"), 1):
        deadline, _ = window.add_message(_ingest(session, index, text), now=index / 10)
        assert deadline == pytest.approx(index / 10 + 2)
    assert window.add_message(_ingest(session, 4, "哈哈"), now=0.4) == (2.3, False)
    assert window.add_message(_ingest(session, 5, "第四件有用的事"), now=0.5) == (0.5, True)
    window.finish_batch()
    assert window.add_message(_ingest(session, 6, "下一批新内容"), now=0.6) == (2.6, True)


def test_adaptive_rate_uses_sliding_minute_and_continuous_hysteresis(
    session: GroupSession,
) -> None:
    window = DynamicCoalescer(runtime_config(CoalesceConfig))
    for index in range(25):
        window.add_message(_ingest(session, index, f"第 {index} 条消息"), now=index)
    assert window.status(now=24).tier is CoalesceTier.BURST
    assert window.status(now=24).inbound_rate_per_min == 25
    assert window.status(now=60).inbound_rate_per_min == 24
    assert window.status(now=119.99).tier is CoalesceTier.BURST
    assert window.status(now=120).tier is CoalesceTier.ACTIVE
    assert window.status(now=136.99).tier is CoalesceTier.ACTIVE
    assert window.status(now=137).tier is CoalesceTier.CALM


def test_rpm_guard_promotes_ambient_batches_and_defers_model_gated_quotes(
    session: GroupSession,
) -> None:
    profile = session.profile
    profile.gate.enabled = True
    adaptive = GroupSession(profile, _GROUP)
    ordinary = _ingest(adaptive, 1, "群友分享了一条消息")
    assert adaptive.coalescer.add_message(ordinary, now=0, slot_utilization=0.7) == (4, True)
    assert adaptive.coalescer.status(now=0, slot_utilization=0.7).tier is CoalesceTier.ACTIVE
    scheduled = adaptive.coalescer.status(now=0, scheduled=True)
    assert scheduled.tier is CoalesceTier.ACTIVE and scheduled.pending
    assert (scheduled.quiet_wait_seconds, scheduled.max_wait_seconds) == (4, 12)

    adaptive.record_bot_message("-50", "这是一条回复", _NOW)
    quote = _ingest(adaptive, 2, "[CQ:reply,id=-50]给刚才补点信息")
    assert quote.is_reply_to_bot and not quote.is_direct_trigger
    assert adaptive.coalescer.add_message(quote, now=0.1, slot_utilization=0.9) == (0.6, True)
    status = adaptive.coalescer.status(now=0.2, slot_utilization=0.9)
    assert status.tier is CoalesceTier.FAST and status.gate_deferred
    assert (status.quiet_wait_seconds, status.max_wait_seconds) == (0.5, 1.5)
    assert adaptive.evaluate_l1a_gate(quote, 0.6, slot_utilization=0.9) == (
        False,
        "provider_rpm_limit",
    )
    direct = _ingest(adaptive, 3, f"[CQ:at,qq={_SELF}]请看这里")
    assert adaptive.evaluate_l1a_gate(direct, 0.6, slot_utilization=0.99) == (True, "pass")
    adaptive.close()


async def test_adaptive_fast_lane_preserves_direct_trigger_and_raw_epoch(
    session: GroupSession,
) -> None:
    profile = session.profile
    profile.compaction.enabled = True
    profile.coalesce = runtime_config(CoalesceConfig, fast_quiet_seconds=0)
    adaptive = GroupSession(profile, _GROUP)
    try:
        normal = _ingest(adaptive, 1, "这里有个问题")
        direct = _ingest(adaptive, 2, f"[CQ:at,qq={_SELF}]")
        continuation = _ingest(adaptive, 3, "这是要给你看的详情")
        assert list(adaptive.buffer) == [normal, direct, continuation]
        assert adaptive.buffer.maxlen is not None
        assert adaptive.buffer.maxlen > profile.compaction.epoch_trigger_messages

        seen = asyncio.Queue()
        callback = AsyncMock(side_effect=seen.put)
        adaptive.schedule_trigger(normal, callback)
        adaptive.schedule_trigger(direct, callback)
        adaptive.schedule_trigger(continuation, callback)
        assert await asyncio.wait_for(seen.get(), timeout=1) == direct
        callback.assert_awaited_once_with(direct)
    finally:
        adaptive.close()
        await adaptive.wait_closed()


def test_ingest_appends_rows_and_refreshes_only_the_current_alias(session: GroupSession) -> None:
    first = _ingest(session, 1, "继续")
    event = _event(2, "下一句").model_copy(update={"sender_card": "新名字"})
    second, merged = session.ingest_event(event, _HOSTED)

    assert not merged and second is not None
    assert list(session.buffer) == [first, second]
    assert second.content == "下一句" and second.msg_id == "2"
    assert first.sender_alias == "U1:群友"
    assert second.sender_alias == "U1:新名字"
    assert session.seq == 2


async def test_ingest_advances_while_pipeline_lock_is_held(session: GroupSession) -> None:
    async with session.pipeline_lock:
        _ingest(session, 1, "推理期间也收到消息")
        assert session.seq == 1


def test_warmup_restores_aliases_and_individual_rows(session: GroupSession) -> None:
    other = GroupSession(session.profile, _GROUP)
    first = _ingest(other, 1, "第一条").model_copy(update={"sender_alias": "U12:历史"})
    second = _ingest(other, 2, "第二条").model_copy(update={"sender_alias": "U12:历史"})
    sent = other.record_bot_message("sent-1", "回复", _NOW + timedelta(seconds=3))
    different_group = first.model_copy(update={"group_id": _GROUP + 1})
    session.warmup([different_group, first, second, sent])

    assert [message.content for message in session.buffer] == ["第一条", "第二条", "回复"]
    assert list(session.bot_msg_ids) == ["sent-1"]
    assert session.seq == 3
    reply = _ingest(session, 4, "[CQ:reply,id=sent-1]继续")
    assert reply.is_reply_to_bot
    assert reply.sender_alias == "U12:群友"
    assert _ingest(session, 5, "我是另一位", _USER + 1).sender_alias.startswith("U13:")


def test_record_bot_messages_bounds_history_and_echo_ids(session: GroupSession) -> None:
    for index in range(102):
        sent = session.record_bot_message(str(index), "已发出", _NOW, "previous")
        assert sent.is_bot and sent.reply_to_msg_id == "previous"

    assert session.seq == 102
    assert session.last_bot_reply_at is not None
    assert [message.msg_id for message in session.buffer] == ["99", "100", "101"]
    assert len(session.bot_msg_ids) == 100
    assert session.bot_msg_ids[0] == "2"
    assert session.bot_msg_ids[-1] == "101"


def test_disabled_gate_respects_addressing_mode(session: GroupSession) -> None:
    plain = _ingest(session, 1, "群聊")
    at_bot = _ingest(session, 2, f"[CQ:at,qq={_SELF}]你好")

    assert session.evaluate_l1a_gate(plain, 102) == (True, "pass")
    session.profile.trigger_mode = "mention_only"
    assert session.evaluate_l1a_gate(plain, 104) == (False, "mention_only")
    assert session.evaluate_l1a_gate(at_bot, 104) == (True, "pass")


def test_l1a_checks_sleep_before_ambient_gates_and_obeys_wake_setting(
    session: GroupSession,
) -> None:
    plain = _ingest(session, 1, "群聊")
    addressed = _ingest(session, 2, f"[CQ:at,qq={_SELF}]在吗")

    assert session.evaluate_l1a_gate(plain, 101, fsm_state=BotFsmState.SLEEPING) == (
        False,
        "fsm_sleeping",
    )
    assert session.evaluate_l1a_gate(addressed, 101, fsm_state=BotFsmState.SLEEPING) == (
        True,
        "pass",
    )
    session.profile.schedule.wake_on_direct_address = False
    assert session.evaluate_l1a_gate(addressed, 101, fsm_state=BotFsmState.SLEEPING) == (
        False,
        "fsm_sleeping",
    )
    assert session.evaluate_l1a_gate(plain, 101, fsm_state=BotFsmState.BROWSING) == (
        True,
        "pass",
    )


def test_l1a_caps_peer_turns_until_human_message(session: GroupSession) -> None:
    for index in (1, 2):
        peer = _ingest(session, index, "另一个机器人", _PEER)
        assert session.evaluate_l1a_gate(peer, 100 + index) == (True, "pass")
    blocked_peer = _ingest(session, 3, f"[CQ:at,qq={_SELF}]又来了", _PEER)
    assert session.evaluate_l1a_gate(blocked_peer, 103) == (False, "peer_bot_limit")

    session.record_bot_message("mine", "我也说了一句", _NOW)
    assert session.consecutive_peer_bot_turns == 2
    session.last_bot_reply_at = None
    _ingest(session, 4, "群友插话")
    assert session.consecutive_peer_bot_turns == 0
    peer_after_human = _ingest(session, 5, "继续", _PEER)
    assert session.evaluate_l1a_gate(peer_after_human, 105) == (True, "pass")


def test_warmup_replays_only_uncovered_messages_and_tracks_threads(session: GroupSession) -> None:
    profile = session.profile.model_copy(deep=True)
    profile.compaction.enabled = True
    source = GroupSession(profile, _GROUP)
    older = _ingest(source, 1, "已覆盖")
    covered_bot = source.record_bot_message("2", "已覆盖的回复", _NOW + timedelta(seconds=2))
    tail = _ingest(source, 3, "需要回放")
    later = _ingest(source, 4, "继续")

    def summary(message: NormalizedMessage) -> ContextSummary:
        return ContextSummary(
            bot_id=profile.bot_id,
            group_id=_GROUP,
            summary_text=message.content,
            covered_until_msg_id=message.last_msg_id,
            covered_until_at=message.latest_at,
            created_at=message.latest_at,
            token_estimate=6,
        )

    first, second = summary(older), summary(covered_bot)
    unrelated = summary(later).model_copy(update={"group_id": _GROUP + 1})
    group = GroupSession(profile, _GROUP)
    group.warmup(
        [later, tail, covered_bot, older, tail],
        [second, unrelated, first],
        compactor=DefaultContextCompactor(AsyncMock(spec=LLMClient)),
    )
    assert group.summaries == [first, second]
    assert [message.content for message in group.buffer] == ["需要回放", "继续"]
    assert list(group.bot_msg_ids) == ["2"]
    assert group.seq == 2
    reply = _ingest(group, 5, "[CQ:reply,id=2]好的")
    assert reply.is_reply_to_bot
    recorded = group.record_bot_message("6", "新回复", _NOW + timedelta(seconds=6), "5")
    assert group.thread_tracker is not None
    (thread,) = group.thread_tracker.active_threads(recorded.latest_at)
    assert (thread.root_msg_id, thread.latest_msg_id, thread.message_count) == ("3", "6", 4)


@pytest.mark.parametrize("direct_flag", ["is_at_bot", "is_reply_to_bot", "mentions_bot_name"])
async def test_fast_window_respects_the_batch_start(
    session: GroupSession, monkeypatch: pytest.MonkeyPatch, direct_flag: str
) -> None:
    # Keep real timer cancellation but advance a deterministic monotonic clock for assertions.
    loop = asyncio.get_running_loop()
    arm = Mock(wraps=loop.call_later)
    monkeypatch.setattr(group_session, "get_running_loop", lambda: SimpleNamespace(call_later=arm))
    now = 0.0
    monkeypatch.setattr(group_session, "monotonic", lambda: now)
    ordinary = _ingest(session, 1, "你好")
    addressed = ordinary.model_copy(update={direct_flag: True})

    async def callback(*_args: object) -> None:
        pass

    session.schedule_trigger(ordinary, callback)
    assert arm.call_args.args[0] == pytest.approx(2.0)
    now = 0.7
    session.schedule_trigger(_ingest(session, 2, "还有一条新消息"), callback)
    assert arm.call_args.args[0] == pytest.approx(2.0)
    now = 1.1
    session.schedule_trigger(addressed, callback)
    assert arm.call_args.args[0] == pytest.approx(0.4)
    now = 1.3
    session.schedule_trigger(_ingest(session, 3, "+1"), callback)
    assert arm.call_count == 3


async def test_window_fires_once_when_ordinary_stream_reaches_max_wait(
    session: GroupSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 0.0
    monkeypatch.setattr(group_session, "monotonic", lambda: now)
    session.coalescer = DynamicCoalescer(runtime_config(CoalesceConfig, calm_max_batch=20))
    triggered = asyncio.Event()
    calls: list[float] = []

    async def callback(*_args: object) -> None:
        calls.append(now)
        triggered.set()

    for index, now in enumerate((0.0, 1.5, 3.0, 4.5, 5.0), 1):
        session.schedule_trigger(_ingest(session, index, f"连续消息 {index}"), callback)
    await asyncio.wait_for(triggered.wait(), timeout=1)
    await asyncio.sleep(0)
    assert calls == [5.0]


async def test_active_callback_coalesces_waiters_into_one_latest_trigger(
    session: GroupSession,
) -> None:
    session.profile.coalesce = runtime_config(
        CoalesceConfig, calm_quiet_seconds=0, active_quiet_seconds=0
    )
    session.coalescer = DynamicCoalescer(session.profile.coalesce)
    msg = _ingest(session, 1, "触发推理")
    started = asyncio.Event()
    release = asyncio.Event()
    next_run = asyncio.Event()
    calls: list[str] = []

    async def first(*_args: object) -> None:
        calls.append("first")
        started.set()
        await release.wait()

    async def superseded(*_args: object) -> None:
        calls.append("superseded")

    async def latest(*_args: object) -> None:
        calls.append("latest")
        next_run.set()

    session.schedule_trigger(msg, first)
    await asyncio.wait_for(started.wait(), timeout=1)
    assert session.running_window is not None
    first_window = session.running_window
    for _ in range(10):
        session.schedule_trigger(msg, superseded)
        await asyncio.sleep(0)
    session.schedule_trigger(_ingest(session, 2, "最新的有效消息"), latest)
    assert calls == ["first"]
    assert session.running_window is first_window

    release.set()
    await asyncio.wait_for(next_run.wait(), timeout=1)
    assert calls == ["first", "latest"]


async def test_close_cancels_waiting_and_running_triggers(session: GroupSession) -> None:
    session.profile.coalesce = runtime_config(
        CoalesceConfig, calm_quiet_seconds=0, active_quiet_seconds=0
    )
    session.coalescer = DynamicCoalescer(session.profile.coalesce)
    msg = _ingest(session, 1, "触发后关闭")
    started = asyncio.Event()
    cleaned = asyncio.Event()

    async def running(*_args: object) -> None:
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            cleaned.set()

    unexpected = Mock()

    async def waiting(*_args: object) -> None:
        unexpected()

    without_active_callback = GroupSession(session.profile, _GROUP)
    without_active_callback.schedule_trigger(msg, waiting)
    without_active_callback.close()
    await without_active_callback.wait_closed()

    session.schedule_trigger(msg, running)
    await asyncio.wait_for(started.wait(), timeout=1)
    session.schedule_trigger(msg, waiting)
    session.close()
    session.close()
    await session.wait_closed()
    session.schedule_trigger(msg, waiting)
    await asyncio.sleep(0)
    assert cleaned.is_set()
    unexpected.assert_not_called()


def test_reset_keeps_only_newer_messages_in_memory_and_after_restore(session: GroupSession) -> None:
    profile = session.profile.model_copy(deep=True)
    profile.compaction.enabled = True
    group = GroupSession(profile, _GROUP)
    old = _ingest(group, 1, "旧上下文")
    latest = _ingest(group, 2, "新上下文", _USER + 1)
    historical = ContextSummary(
        bot_id=profile.bot_id,
        group_id=_GROUP,
        summary_text="旧摘要",
        covered_until_msg_id="0",
        covered_until_at=_NOW,
        created_at=_NOW,
        token_estimate=3,
    )
    group.summaries.append(historical)
    session_id = group.llm_session_id

    marker = group.reset_context(keep_latest=1)

    assert marker is not None and marker.covered_until_msg_id == old.msg_id
    assert group.summaries == [] and list(group.buffer) == [latest]
    assert group.llm_session_id != session_id
    assert group.context_generation == 1 and group.seq == 2
    rebuilt = GroupSession(profile, _GROUP)
    rebuilt.warmup(
        [old, latest],
        [historical, marker],
        compactor=DefaultContextCompactor(AsyncMock(spec=LLMClient)),
    )
    assert rebuilt.summaries == [] and list(rebuilt.buffer) == [latest]


async def test_durable_reset_preserves_arrivals_during_write_and_after_replay(
    session: GroupSession,
) -> None:
    old = _ingest(session, 1, "旧上下文")
    writing = asyncio.Event()
    persisted = asyncio.Event()
    writes: list[ContextSummary] = []

    async def save_watermark(summary: ContextSummary) -> None:
        writes.append(summary)
        writing.set()
        await persisted.wait()

    async def reset() -> ContextSummary:
        async with session.pipeline_lock:
            return await session.reset_context_durably(save_watermark)

    reset_task = asyncio.create_task(reset())
    try:
        await asyncio.wait_for(writing.wait(), timeout=1)
        incoming = _event(2, "持久化期间收到", _USER).model_copy(
            update={"timestamp": old.created_at}
        )
        new, merged = session.ingest_event(incoming, _HOSTED)
        assert new is not None and not merged
        assert list(session.buffer) == [old, new]
        assert session.context_generation == 0
    finally:
        persisted.set()
        marker = await asyncio.wait_for(reset_task, timeout=1)

    assert writes == [marker]
    assert marker.summary_text == "" and marker.covered_until_msg_id == old.last_msg_id
    assert session.context_generation == 1 and list(session.buffer) == [new]
    restored = GroupSession(session.profile, _GROUP)
    restored.warmup([old, new], [marker])
    assert restored.context_reset_at == marker.created_at
    assert list(restored.buffer) == [new]


async def test_failed_durable_reset_preserves_current_session(session: GroupSession) -> None:
    current = _ingest(session, 1, "当前上下文")
    before_id = session.llm_session_id
    save = AsyncMock(side_effect=OSError("store unavailable"))

    async with session.pipeline_lock:
        with pytest.raises(OSError, match="store unavailable"):
            await session.reset_context_durably(save)

    assert session.context_generation == 0
    assert session.llm_session_id == before_id
    assert list(session.buffer) == [current]


async def test_empty_durable_reset_saves_marker_and_snapshot_survives_live_changes(
    session: GroupSession,
) -> None:
    save = AsyncMock(return_value=None)
    async with session.pipeline_lock:
        marker = await session.reset_context_durably(save)
        save.assert_awaited_once_with(marker)
        assert marker.summary_text == ""
        assert session.context_reset_at == marker.created_at

        first = _ingest(session, 1, "第一条")
        messages, summaries = session.snapshot_for_manual_compaction()
        _ingest(session, 2, "合并进来的消息")
        session.reset_context()

    assert messages == [first] and summaries == []
    restored = GroupSession(session.profile, _GROUP)
    restored.warmup([first], [marker])
    assert list(restored.buffer) == [first]


async def test_durable_reset_anchors_latest_receipt_after_compaction_reorders_buffer(
    session: GroupSession,
) -> None:
    sent = session.record_bot_message("sent", "旧回复", _NOW + timedelta(microseconds=750_000))
    incoming = _event(1, "同秒后收到").model_copy(update={"timestamp": _NOW})
    arrival, _ = session.ingest_event(incoming, _HOSTED)
    assert arrival is not None

    # Compaction can rebuild its uncovered buffer in source-time order.
    session.buffer.clear()
    session.buffer.extend([arrival, sent])
    async with session.pipeline_lock:
        marker = await session.reset_context_durably(AsyncMock(return_value=None))

    assert marker.covered_until_msg_id == arrival.msg_id
    assert marker.covered_until_at == sent.created_at
