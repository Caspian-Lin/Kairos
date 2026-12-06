import asyncio
import json
import logging
import signal
import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from itertools import count
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from aiohttp import ClientSession
from conftest import FakeSender, FakeStore
from runtime_config_fixture import runtime_config
from structlog.testing import capture_logs

from kairos import main as entry_point
from kairos.activities.twitter_rss import TwitterRssActivity
from kairos.config import (
    BotProfile,
    CoalesceConfig,
    GlobalConfig,
    LLMModelConfig,
    ManagedLocalServiceConfig,
    OneBotWSConfig,
    PostgresConfig,
    ScheduleConfig,
    WorkspaceConfig,
)
from kairos.gateway.onebot_ws import OneBotSendError, OneBotWSGateway
from kairos.harness.tool_registry import ToolRegistry
from kairos.llm import LLMRequestError
from kairos.main import MultiBotManager
from kairos.models import (
    AuditRecord,
    BotFsmState,
    ContextSummary,
    EmojiLikeNoticeEvent,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    MemoryNote,
    MemoryScratchpadItem,
    MessageSegment,
    NormalizedMessage,
    RawGroupEvent,
    ToolCall,
    ToolDefinition,
    ToolSpec,
    WarmMemory,
)
from kairos.protocols import EmbeddingClient, InspirationStore, LLMClient
from kairos.runtime import bot_instance
from kairos.sandbox.workspace import BotWorkspaceSandbox
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.trace_store import PipelineTraceStore

_GROUP = 900
_TIME = datetime(2026, 1, 2, tzinfo=UTC)
_REPLY = "收到，下次见。"


@pytest.mark.parametrize(
    ("hour", "greeting"),
    [
        (0, "晚上好"),
        (4, "晚上好"),
        (5, "早上好"),
        (10, "早上好"),
        (11, "中午好"),
        (17, "中午好"),
        (18, "晚上好"),
        (23, "晚上好"),
    ],
)
def test_online_greeting_time_buckets(hour: int, greeting: str) -> None:
    assert bot_instance._online_greeting(hour, runtime_config(ScheduleConfig)) == greeting


def _profile(bot_id: str = "first", self_id: int = 1) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id=bot_id,
        self_id=self_id,
        nickname=f"昵称 {bot_id}",
        persona_prompt=f"独立人设 {bot_id}",
        chat_model_key=f"{bot_id}-model",
        trigger_mode="all_with_veto",
        coalesce=runtime_config(
            CoalesceConfig,
            calm_quiet_seconds=0,
            active_quiet_seconds=0,
            burst_quiet_seconds=0,
            fast_quiet_seconds=0,
        ),
    )


def _event(
    msg_id: str,
    *,
    self_id: int = 1,
    group_id: int = _GROUP,
    sender: int = 42,
    text: str = "周五见。",
    mention: bool = False,
) -> RawGroupEvent:
    segments = [MessageSegment(type="text", data={"text": text})]
    if mention:
        segments.insert(0, MessageSegment(type="at", data={"qq": str(self_id)}))
    return RawGroupEvent(
        self_id=self_id,
        group_id=group_id,
        msg_id=msg_id,
        sender_qq=sender,
        sender_nickname=f"群友{sender}",
        sender_card="",
        segments=segments,
        raw_message="",
        timestamp=_TIME,
    )


def _result(text: str = _REPLY) -> LLMResult:
    return LLMResult(
        content=text, model="mock", latency_ms=1, prompt_tokens=None, completion_tokens=None
    )


def _native_call(name: str, **arguments) -> ToolCall:
    return ToolCall(id=name, name=name, arguments=arguments)


def _native_result(text: str, *calls: ToolCall) -> LLMResult:
    return _result(text).model_copy(update={"tool_calls": list(calls)})


def _history(msg_id: str, sender: int, alias: str, text: str) -> NormalizedMessage:
    timestamp = _TIME - timedelta(seconds=5)
    return NormalizedMessage(
        bot_id="first",
        group_id=_GROUP,
        msg_id=msg_id,
        last_msg_id=msg_id,
        sender_qq=sender,
        sender_alias=alias,
        content=text,
        reply_to_msg_id=None,
        is_bot=sender == 1,
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=timestamp,
        latest_at=timestamp,
    )


class _RuntimeCase:
    def __init__(
        self,
        profiles: Sequence[BotProfile],
        bot_clients: Mapping[str, LLMClient] | None = None,
        *,
        registry: ToolRegistry | None = None,
        activity_http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.store = FakeStore()
        self.audit_records: asyncio.Queue[AuditRecord] = asyncio.Queue()
        self.store.save_audit_log.side_effect = self.audit_records.put_nowait
        self.llm = Mock(spec=LLMClient)
        self.llm.chat_completion.return_value = _result()
        self.sender = FakeSender()
        self.sends: asyncio.Queue[tuple[int, int, str, str | None]] = asyncio.Queue()
        echo_ids = count(1001)

        def acknowledge(
            self_id: int, group_id: int, text: str, reply_to_msg_id: str | None = None
        ) -> str:
            self.sends.put_nowait((self_id, group_id, text, reply_to_msg_id))
            return str(next(echo_ids))

        self.sender.send_group_msg.side_effect = acknowledge
        self.audit = AuditLogger(self.store)
        self.traces = PipelineTraceStore()
        self.manager = MultiBotManager(
            profiles,
            self.store,
            self.llm,
            self.sender,
            self.audit,
            bot_llm_clients=bot_clients,
            summary_store=self.store,
            memory_store=self.store,
            tool_registry=registry,
            trace_store=self.traces,
            activity_http_client=activity_http_client,
        )

    async def next_audit(self) -> AuditRecord:
        return await asyncio.wait_for(self.audit_records.get(), timeout=2)


@pytest.fixture
async def make_case() -> AsyncIterator[Callable[[Sequence[BotProfile]], _RuntimeCase]]:
    async with AsyncExitStack() as resources:

        def create(
            profiles: Sequence[BotProfile],
            bot_clients: Mapping[str, LLMClient] | None = None,
            *,
            registry: ToolRegistry | None = None,
            activity_http_client: httpx.AsyncClient | None = None,
        ) -> _RuntimeCase:
            case = _RuntimeCase(
                profiles, bot_clients, registry=registry, activity_http_client=activity_http_client
            )
            resources.push_async_callback(case.audit.drain)
            resources.push_async_callback(case.manager.shutdown)
            return case

        yield create


@pytest.mark.parametrize("greeting", ["在这里打招呼", ""])
async def test_online_only_sends_configured_greeting(make_case, greeting: str) -> None:
    profile = _profile()
    profile.allowed_groups = [_GROUP]
    settings = profile.schedule.online_greetings
    settings.morning = settings.midday = settings.evening = greeting
    case = make_case([profile])

    await case.manager.runtimes[1].handle_online()

    if greeting:
        assert case.sends.get_nowait() == (1, _GROUP, greeting, None)
    else:
        case.sender.send_group_msg.assert_not_awaited()


async def test_group_names_refresh_and_throttle_missing_groups(make_case, monkeypatch) -> None:
    profile = _profile()
    profile.group_names = {_GROUP: "静态测试群", 20: "离线群"}
    case = make_case([profile])
    runtime = case.manager.runtimes[1]
    clock = 10.0
    monkeypatch.setattr(bot_instance, "monotonic", lambda: clock)
    case.sender.get_group_list = AsyncMock(return_value={_GROUP: "当前测试群"})
    case.sender.get_group_info = AsyncMock(side_effect=["临时群", None, "后来找到的群"])

    runtime.ensure_group_name(21)
    assert runtime.group_names() == {str(_GROUP): "静态测试群", "20": "离线群"}
    case.sender.get_group_info.assert_not_called()
    await runtime.handle_online()
    await asyncio.gather(*runtime._background)
    case.sender.get_group_list.assert_awaited_once_with(1)
    assert runtime.group_names()[str(_GROUP)] == "当前测试群"
    for group_id in [21, 21, 22, 22, 20]:
        runtime.ensure_group_name(group_id)
    await asyncio.gather(*runtime._background)
    runtime.ensure_group_name(22)
    assert [call.args for call in case.sender.get_group_info.await_args_list] == [(1, 21), (1, 22)]
    clock += 301
    runtime.ensure_group_name(22)
    await asyncio.gather(*runtime._background)
    assert runtime.group_names()["22"] == "后来找到的群"
    await runtime._get_session(21)
    assert runtime.group_status()[0]["group_name"] == "临时群"


@pytest.mark.parametrize(
    ("call", "action", "expected_reactions"),
    [
        (_native_call("stay_silent"), "silent", 0),
        (
            _native_call("react_emoji", target_ref="#1", emoji_name="抱抱", react_only=True),
            "react",
            1,
        ),
    ],
)
async def test_native_silence_and_react_only_are_single_round(
    make_case, call, action, expected_reactions
) -> None:
    profile = _profile()
    profile.action_protocol = "native_tools"
    profile.system_reminders.l2 = "使用 <|act:silent|> 保持沉默。"
    case = make_case([profile])
    case.llm.chat_completion.return_value = _native_result("", call)
    await case.manager.handle_group_event(_event("10"))
    audit = await case.next_audit()
    assert audit.action_type == action and audit.main_vetoed == (action == "silent")
    case.llm.chat_completion.assert_awaited_once()
    case.sender.send_group_msg.assert_not_awaited()
    assert case.sender.set_msg_emoji_like.await_count == expected_reactions
    if expected_reactions:
        assert case.sender.set_msg_emoji_like.await_args.args[1] == "10"
    kwargs = case.llm.chat_completion.await_args.kwargs
    react = next(tool for tool in kwargs["tools"] if tool.name == "react_emoji")
    assert "抱抱" in react.description and "忌" in react.description
    tail = case.llm.chat_completion.await_args.args[1][-1].content
    assert "<回复 #34>" in tail and "<|act:" not in tail and "<|tool:" not in tail
    await case.manager.shutdown()
    (trace,) = case.traces.list_recent(limit=1)
    for step in trace.steps:
        if step.stage in {"postprocess", "L2_context_build"}:
            assert step.detail["action_protocol"] == "native_tools"


@pytest.mark.parametrize("side_effect_only", [False, True])
async def test_native_reply_with_note_and_reaction(
    make_case, monkeypatch, side_effect_only
) -> None:
    profile = _profile()
    profile.action_protocol = "native_tools"
    profile.memory.enabled = True
    case = make_case([profile])
    schedule_note = Mock()
    monkeypatch.setattr(case.manager.memory_worker, "schedule_note", schedule_note)
    first = _native_result(
        "" if side_effect_only else _REPLY,
        _native_call("save_note", content="周五回访"),
        _native_call("react_emoji", target_ref="#1", emoji_name="抱抱", react_only=False),
    )
    # Responses from the tool-free round cannot request additional side effects.
    followup = _native_result(_REPLY, _native_call("web_search", query="忽略"))
    case.llm.chat_completion.side_effect = [first, followup]
    await case.manager.handle_group_event(_event("10", mention=True))
    audit = await case.next_audit()
    await case.manager.shutdown()
    schedule_note.assert_called_once_with(profile, _GROUP, "周五回访")
    assert audit.final_reply == _REPLY
    case.sender.set_msg_emoji_like.assert_awaited_once()
    first_call, *followup_calls = case.llm.chat_completion.await_args_list
    assert "stay_silent" not in [tool.name for tool in first_call.kwargs["tools"]]
    assert len(followup_calls) == side_effect_only
    if side_effect_only:
        (call,) = followup_calls
        assert "tools" not in call.kwargs
        assert "<tool_facts>" in call.args[1][-1].content
        assert "已受理贴表情 / 记便签" in call.args[1][-1].content


@pytest.mark.parametrize("with_note", [False, True])
async def test_native_recall_updates_working_memory_and_unmounts_recall(
    make_case, monkeypatch, with_note
) -> None:
    profile = _profile()
    profile.action_protocol = "native_tools"
    profile.memory.enabled = True
    profile.memory.on_demand_recall_enabled = False
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    note = MemoryScratchpadItem(
        bot_id=profile.bot_id,
        scope_group_id=_GROUP,
        origin="m2_recalled",
        summary_text="聚餐在松林餐厅。",
    )

    async def recall(*args):
        assert args[2] == "聚餐 地点"
        worker._put_scratchpad(profile.bot_id, _GROUP, [note])
        return [note]

    search = AsyncMock(side_effect=recall)
    monkeypatch.setattr(worker, "recall_deep", search)
    schedule_note = Mock()
    monkeypatch.setattr(worker, "schedule_note", schedule_note)
    calls = [_native_call("recall_memory", query="聚餐   地点")]
    if with_note:
        calls.append(_native_call("save_note", content="聚餐安排待确认"))
    case.llm.chat_completion.side_effect = [
        _native_result("", *calls),
        _native_result(note.summary_text, _native_call("recall_memory", query="再试一次")),
    ]
    await case.manager.handle_group_event(_event("10", mention=True, text="聚餐地点？"))
    audit = await case.next_audit()
    first, second = case.llm.chat_completion.await_args_list
    assert "recall_memory" in {tool.name for tool in first.kwargs["tools"]}
    assert "recall_memory" not in {tool.name for tool in second.kwargs.get("tools", [])}
    if with_note:
        assert "tools" not in second.kwargs
        assert "已受理记便签" in second.args[1][-1].content
        schedule_note.assert_called_once_with(profile, _GROUP, "聚餐安排待确认")
    assert note.summary_text in second.args[1][-1].content
    assert audit.final_reply == note.summary_text
    search.assert_awaited_once()


async def test_native_and_sandbox_calls_share_one_tool_free_followup(
    make_case, monkeypatch
) -> None:
    profile = _profile()
    profile.action_protocol = "native_tools"
    profile.enabled_tools = ["current_time"]
    profile.memory.enabled = True
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    schedule_note = Mock()
    monkeypatch.setattr(worker, "schedule_note", schedule_note)
    case.llm.chat_completion.side_effect = [
        _native_result(
            "", _native_call("current_time"), _native_call("save_note", content="周五回访")
        ),
        _result("好，我记下啦。"),
    ]
    await case.manager.handle_group_event(_event("10", mention=True))
    assert (await case.next_audit()).final_reply == "好，我记下啦。"
    first, second = case.llm.chat_completion.await_args_list
    assert {"current_time", "save_note"} <= {tool.name for tool in first.kwargs["tools"]}
    assert "tools" not in second.kwargs
    assert "<tools>" not in second.args[1][0].content
    tail = second.args[1][-1].content
    assert "<tool_facts>" in tail and "已受理记便签" in tail and "current_time:" in tail
    schedule_note.assert_called_once_with(profile, _GROUP, "周五回访")


async def test_native_autonomous_draw_uses_shared_cooldown(make_case, tmp_path) -> None:
    from kairos.subagent.manager import AsyncToolManager

    profile = _profile()
    profile.action_protocol = "native_tools"
    profile.subagents.enabled = profile.subagents.draw.enabled = True
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    case = make_case([profile])
    runtime = case.manager.runtimes[1]
    started = asyncio.Event()

    async def draw(request):
        assert request.job.initiator == "bot_autonomous"
        assert request.job.request_text == "橘猫在雨夜"
        started.set()
        await asyncio.Future()

    runner = Mock(run=AsyncMock(side_effect=draw))
    profile.subagents.max_concurrent_draw_per_group = 2
    runtime.async_tool_manager = AsyncToolManager(
        profile.bot_id,
        profile.subagents,
        {"draw": runner},
        root=tmp_path,
    )
    action = _native_call("draw_artwork", prompt="橘猫在雨夜", initiator="bot_autonomous")
    case.llm.chat_completion.side_effect = [
        _native_result("", action),
        _result("我想把刚才那一幕画下来。"),
        _native_result("我再画一张。", action),
    ]
    await case.manager.handle_group_event(_event("10", mention=True))
    assert (await case.next_audit()).final_reply == "我想把刚才那一幕画下来。"
    await asyncio.wait_for(started.wait(), 2)
    assert not runtime.async_tool_manager.autonomous_draw_ready(_GROUP)
    await case.manager.handle_group_event(_event("11", mention=True))
    assert "等会儿再试吧" in (await case.next_audit()).final_reply
    runner.run.assert_awaited_once()
    first, followup, cooled = case.llm.chat_completion.await_args_list
    assert "tools" not in followup.kwargs
    [tool] = [item for item in first.kwargs["tools"] if item.name == "draw_artwork"]
    assert tool.parameters["properties"]["initiator"]["enum"] == ["user_request", "bot_autonomous"]
    assert all("自己主动创作分享" not in item.description for item in cooled.kwargs["tools"])


@pytest.mark.parametrize("fallback_text", ["听到啦。", ""])
async def test_addressed_empty_reply_only_sends_explicit_fallback(
    make_case, fallback_text: str
) -> None:
    profile = _profile()
    profile.empty_reply_fallback = fallback_text
    profile.debug_groups = [_GROUP]
    case = make_case([profile])
    case.llm.chat_completion.return_value = _result("")

    await case.manager.handle_group_event(_event("10", mention=True))
    audit = await case.next_audit()

    assert case.llm.chat_completion.await_count == 2
    if fallback_text:
        assert audit.final_reply == fallback_text
        assert case.sends.get_nowait() == (1, _GROUP, fallback_text, None)
    else:
        assert audit.stale_action == "VETOED"
        case.sender.send_group_msg.assert_not_awaited()


async def test_reply_echo_updates_history_store_and_audit(make_case) -> None:
    case = make_case([_profile()])
    await case.manager.handle_group_event(_event("10"))
    record = await case.next_audit()
    await case.manager.shutdown()

    case.sender.send_group_msg.assert_awaited_once_with(1, _GROUP, _REPLY, reply_to_msg_id=None)
    history = case.manager.runtimes[1].sessions[_GROUP].buffer
    assert [(m.msg_id, m.is_bot) for m in history] == [("10", False), ("1001", True)]
    assert [call.args[0] for call in case.store.save_message.await_args_list] == list(history)
    key, messages = case.llm.chat_completion.await_args.args
    assert key == "first-model"
    assert case.llm.chat_completion.await_args.kwargs["session_id"] == (
        case.manager.runtimes[1].sessions[_GROUP].llm_session_id
    )
    assert [message.role for message in messages] == ["system", "user", "user"]
    assert record.context_snapshot == [message.model_dump() for message in messages]
    assert (record.stale_action, record.final_reply, record.main_vetoed) == (
        "SEND_DIRECT",
        _REPLY,
        False,
    )
    assert record.latency_ms >= 0


async def test_veto_leaves_no_group_notice_outside_debug_groups(make_case) -> None:
    profile = _profile()
    profile.nickname = "asuka"
    profile.allowed_groups = [_GROUP, _GROUP + 1]
    profile.debug_groups = [_GROUP]
    case = make_case([profile])
    case.llm.chat_completion.return_value = _result("<|act:silent|>")

    await case.manager.handle_group_event(
        _event("10", text="AsUkA，你觉得呢？", group_id=_GROUP + 1)
    )
    assert (await case.next_audit()).main_vetoed
    case.sender.send_group_msg.assert_not_called()
    _, messages = case.llm.chat_completion.await_args.args
    assert "只输出 <|act:silent|>" in messages[-1].content


async def test_model_error_is_reported_even_when_group_debug_is_off(make_case) -> None:
    profile = _profile()
    profile.trigger_mode = None
    profile.nickname = "asuka"
    profile.trigger_names = ["asuka"]
    case = make_case([profile])
    case.llm.chat_completion.side_effect = LLMRequestError("private upstream diagnostic", 429)

    await case.manager.handle_group_event(_event("10", text="AsUkA，在吗？"))

    report = await asyncio.wait_for(case.sends.get(), timeout=2)
    assert report == (1, _GROUP, "【Kairos 错误】模型接口返回 HTTP 429。", "10")
    case.sender.send_group_msg.assert_awaited_once()
    assert [message.msg_id for message in case.manager.runtimes[1].sessions[_GROUP].buffer] == [
        "10"
    ]


async def test_concurrent_first_events_warm_up_once_and_resume_aliases(make_case) -> None:
    first = _profile()
    first.trigger_mode = "mention_only"
    case = make_case([first, _profile("second", 2)])
    loading = asyncio.Event()
    release = asyncio.Event()

    async def load(*_args, **_kwargs) -> list[NormalizedMessage]:
        loading.set()
        await release.wait()
        return [
            _history("old-1", 90, "U7:熟人", "可以"),
            _history("old-2", 90, "U7:熟人", "周五见"),
            _history("old-own", 1, "昵称 first", "我稍后看看"),
            _history("old-peer", 2, "U8:同伴", "好的"),
        ]

    case.store.load_recent_messages.side_effect = load
    async with asyncio.TaskGroup() as events:
        events.create_task(case.manager.handle_group_event(_event("new-1", sender=90)))
        await asyncio.wait_for(loading.wait(), timeout=2)
        events.create_task(case.manager.handle_group_event(_event("new-2", sender=91)))
        await asyncio.sleep(0)
        assert case.store.load_recent_messages.await_count == 1
        release.set()
    await case.manager.shutdown()

    case.store.load_recent_messages.assert_awaited_once_with("first", _GROUP, limit=40)
    session = case.manager.runtimes[1].sessions[_GROUP]
    assert [message.msg_id for message in session.buffer] == [
        "old-1",
        "old-2",
        "old-own",
        "old-peer",
        "new-1",
        "new-2",
    ]
    assert session.buffer[0].last_msg_id == "old-1"
    assert session.buffer[3].is_peer_bot
    assert list(session.bot_msg_ids) == ["old-own"]
    assert session.buffer[4].sender_alias.startswith("U7:")
    assert session.buffer[5].sender_alias.startswith("U9:")
    assert [call.args[0].msg_id for call in case.store.save_message.await_args_list] == [
        "new-1",
        "new-2",
    ]


async def test_bots_share_infrastructure_with_isolated_same_group_state(make_case) -> None:
    case = make_case([_profile(), _profile("second", 2)])
    await asyncio.gather(
        case.manager.handle_group_event(_event("a", self_id=1, sender=31, text="只有甲看到")),
        case.manager.handle_group_event(_event("b", self_id=2, sender=32, text="只有乙看到")),
    )
    records = {
        record.bot_id: record for record in [await case.next_audit(), await case.next_audit()]
    }
    await case.manager.shutdown()

    for self_id, bot_id, event_id, prompt_text in (
        (1, "first", "a", "只有甲看到"),
        (2, "second", "b", "只有乙看到"),
    ):
        runtime = case.manager.runtimes[self_id]
        history = runtime.sessions[_GROUP].buffer
        assert [message.bot_id for message in history] == [bot_id, bot_id]
        assert history[0].msg_id == event_id
        assert history[0].sender_alias.startswith("U1:")
        system_turn, user_turn, _stage = records[bot_id].context_snapshot
        assert f"独立人设 {bot_id}" in system_turn["content"]
        assert user_turn["content"].endswith(prompt_text)
    assert {call.args[0] for call in case.sender.send_group_msg.await_args_list} == {1, 2}


async def test_unknown_bot_disallowed_group_and_self_echo_do_not_create_sessions(make_case) -> None:
    profile = _profile()
    profile.allowed_groups = [_GROUP]
    case = make_case([profile])
    for event in (_event("1", self_id=2), _event("2", group_id=_GROUP + 1), _event("3", sender=1)):
        await case.manager.handle_group_event(event)

    assert not case.manager.runtimes[1].sessions
    case.store.load_recent_messages.assert_not_called()
    case.store.save_message.assert_not_called()
    case.llm.chat_completion.assert_not_called()


@pytest.mark.parametrize(
    ("generated", "expected_action", "veto"),
    [("<|act:silent|>", "VETOED", True), (_REPLY, "DROPPED_REPEAT", False)],
)
async def test_postprocess_stops_send_and_saves_audit(
    make_case, generated: str, expected_action: str, veto: bool
) -> None:
    case = make_case([_profile()])
    case.store.load_recent_messages.return_value = [_history("own", 1, "昵称 first", _REPLY)]
    case.llm.chat_completion.return_value = _result(generated)
    await case.manager.handle_group_event(_event("10"))
    record = await case.next_audit()

    case.sender.send_group_msg.assert_not_called()
    assert (record.stale_action, record.main_vetoed, record.final_reply) == (
        expected_action,
        veto,
        None,
    )


@pytest.mark.parametrize(
    ("delta", "reference", "action", "target"),
    [
        (0, "#1", "SEND_WITH_REPLY", "earlier"),
        (3, None, "SEND_WITH_REPLY", "first-part"),
        (3, "#1", "SEND_WITH_REPLY", "earlier"),
        (3, "#99", "SEND_WITH_REPLY", "first-part"),
        (6, "#1", "DROP_STALE", None),
    ],
)
async def test_ingress_during_inference_drives_stale_decision(
    make_case, delta: int, reference: str | None, action: str, target: str | None
) -> None:
    profile = _profile()
    profile.trigger_mode = "mention_only"
    case = make_case([profile])
    case.store.load_recent_messages.return_value = [_history("earlier", 41, "U1:群友", "先前消息")]
    inference_started = asyncio.Event()
    release_inference = asyncio.Event()
    generated = f"{_REPLY}\n\n我还有个想法。"
    if reference:
        generated = f"<回复 {reference}> {generated}"

    async def reply(*_args, **_kwargs) -> LLMResult:
        inference_started.set()
        await release_inference.wait()
        return _result(generated)

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("first-part", mention=True))
    await case.manager.handle_group_event(_event("last-part"))
    await asyncio.wait_for(inference_started.wait(), timeout=2)
    session = case.manager.runtimes[1].sessions[_GROUP]
    assert session.seq == 3
    assert session.buffer[-1].last_msg_id == "last-part"
    for index in range(delta):
        await asyncio.wait_for(
            case.manager.handle_group_event(_event(str(index), sender=100 + index)), timeout=2
        )
    assert session.seq == 3 + delta
    release_inference.set()
    record = await case.next_audit()
    await case.manager.shutdown()

    assert record.stale_action == action
    assert record.target_msg_id == target
    if target:
        assert case.sender.send_group_msg.await_args_list == [
            ((1, _GROUP, _REPLY), {"reply_to_msg_id": target}),
            ((1, _GROUP, "我还有个想法。"), {"reply_to_msg_id": None}),
        ]
        assert record.final_reply == f"{_REPLY}\n我还有个想法。"
        assert session.buffer[-2].reply_to_msg_id == target
        assert session.buffer[-1].reply_to_msg_id is None
    else:
        case.sender.send_group_msg.assert_not_called()
        assert record.final_reply is None
    assert [call.args[0].msg_id for call in case.store.save_message.await_args_list][:2] == [
        "first-part",
        "last-part",
    ]


async def test_follow_up_gates_on_latest_inbound_message_after_bot_sends(make_case) -> None:
    profile = _profile()
    profile.trigger_mode = "mention_only"
    case = make_case([profile])
    inference_started = asyncio.Event()
    release_inference = asyncio.Event()

    async def reply(*_args, **_kwargs) -> LLMResult:
        if case.llm.chat_completion.await_count == 1:
            inference_started.set()
            await release_inference.wait()
            return _result()
        return _result("下周我有空。")

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("10", mention=True))
    await asyncio.wait_for(inference_started.wait(), timeout=2)
    await case.manager.handle_group_event(_event("11", sender=99, mention=True))
    release_inference.set()
    assert (await case.next_audit()).final_reply == _REPLY
    assert (await case.next_audit()).final_reply == "下周我有空。"
    assert case.sender.send_group_msg.await_count == 2


async def test_slow_failing_audit_does_not_block_other_group_sends(make_case) -> None:
    case = make_case([_profile()])
    audit_started = asyncio.Event()
    release_audit = asyncio.Event()

    async def fail(_record: AuditRecord) -> None:
        audit_started.set()
        await release_audit.wait()
        raise OSError("private database diagnostic")

    case.store.save_audit_log.side_effect = fail
    with capture_logs() as logs:
        try:
            await case.manager.handle_group_event(_event("10"))
            assert (await asyncio.wait_for(case.sends.get(), timeout=2))[1] == _GROUP
            await asyncio.wait_for(audit_started.wait(), timeout=2)
            await case.manager.handle_group_event(_event("11", group_id=_GROUP + 1))
            assert (await asyncio.wait_for(case.sends.get(), timeout=2))[1] == _GROUP + 1
        finally:
            release_audit.set()
        await case.audit.drain()

    warnings = [log for log in logs if log["event"] == "decision_audit_write_failed"]
    assert len(warnings) == 2
    assert all(log["log_level"] == "warning" for log in warnings)
    assert "private database diagnostic" not in str(warnings)


def _gated_profile(*, enable_gate_reactions: bool = False) -> BotProfile:
    profile = _profile()
    profile.gate.enabled = True
    profile.gate.enable_gate_reactions = enable_gate_reactions
    profile.gate_model_key = "gate"
    profile.reaction_model_key = "reaction"
    return profile


def _gate_plan(speak: bool = True, target: str | None = None) -> LLMResult:
    return _result(
        json.dumps(
            {
                "speak": speak,
                "react_intents": [{"target_msg_id": target, "mood": "赞"}] if target else [],
                "reason": "初筛理由",
            },
            ensure_ascii=False,
        )
    )


def _gate_mapping(target: str) -> LLMResult:
    return _result(
        json.dumps(
            {
                "reactions": [{"target_msg_id": target, "emoji_id": "76", "emoji_type": "1"}],
            }
        )
    )


@pytest.mark.parametrize("target", [None, "9", "10", "999"])
async def test_model_gate_short_circuits_the_main_model_with_audit(make_case, target) -> None:
    case = make_case([_gated_profile(enable_gate_reactions=True)])
    case.store.load_recent_messages.return_value = [_history("9", 43, "U1", "另一条")]
    valid = target in {"9", "10"}
    reference = {"9": "#1", "10": "#2", "999": "#99"}.get(target)
    case.llm.chat_completion.side_effect = [
        _gate_plan(False, reference),
        *([_gate_mapping(reference)] if valid else []),
    ]
    await case.manager.handle_group_event(_event("10"))
    audit = await case.next_audit()
    await case.manager.shutdown()

    assert [call.args[0] for call in case.llm.chat_completion.await_args_list] == (
        ["gate", "reaction"] if valid else ["gate"]
    )
    assert audit.stale_action == ("GATE_REACT" if valid else "GATE_SILENT")
    assert audit.gate_output["reason"] == "初筛理由"
    assert audit.target_msg_id == (target if valid else None)
    case.sender.send_group_msg.assert_not_awaited()
    if valid:
        case.sender.set_msg_emoji_like.assert_awaited_once_with(1, target, "76", emoji_type="1")
    else:
        case.sender.set_msg_emoji_like.assert_not_awaited()
    session = case.manager.runtimes[1].sessions[_GROUP]
    assert [message.msg_id for message in session.buffer if message.event_kind == "message"] == [
        "9",
        "10",
    ]
    written = [call.args[0] for call in case.store.save_message.await_args_list]
    assert [message.event_kind for message in written] == (
        ["message", "reaction"] if valid else ["message"]
    )


@pytest.mark.parametrize(
    ("answer", "action", "outcome", "target"),
    [
        (_REPLY, "reply", "SEND_DIRECT", None),
        ("<|act:silent|>", "silent", "VETOED", None),
        ("<|act:react:#1:76|>", "react", "MAIN_REACT", "10"),
        ("<|act:react:#999:76|>", "react", "MAIN_REACT_INVALID", None),
    ],
)
async def test_gate_pass_keeps_the_main_models_action_choice(
    make_case, answer: str, action: str, outcome: str, target: str | None
) -> None:
    case = make_case([_gated_profile()])
    case.llm.chat_completion.side_effect = [
        _gate_plan(),
        _result(answer),
    ]
    await case.manager.handle_group_event(_event("10"))
    audit = await case.next_audit()
    await case.manager.shutdown()

    calls = case.llm.chat_completion.await_args_list
    assert [call.args[0] for call in calls] == ["gate", "first-model"]
    prompt = calls[1].args[1][-1].content
    assert "初筛理由" in prompt
    assert "<|act:think:线索|>" not in prompt
    assert calls[0].args[1][1:-1] == calls[1].args[1][1:-1]
    assert (audit.action_type, audit.stale_action, audit.target_msg_id) == (action, outcome, target)
    assert audit.main_vetoed is (action == "silent")
    messages = [call.args[0] for call in case.store.save_message.await_args_list]
    ids = [message.msg_id for message in messages if message.event_kind == "message"]
    assert ids == (["10", "1001"] if action == "reply" else ["10"])
    if outcome == "MAIN_REACT":
        case.sender.set_msg_emoji_like.assert_awaited_once_with(1, "10", "76", emoji_type="1")
        assert messages[-1].event_kind == "reaction" and messages[-1].reply_to_msg_id == "10"
    else:
        case.sender.set_msg_emoji_like.assert_not_awaited()


@pytest.mark.parametrize("legacy_intent", [False, True])
async def test_default_gate_is_speak_only_even_with_a_legacy_intent(make_case, legacy_intent):
    case = make_case([_gated_profile()])
    case.llm.chat_completion.return_value = (
        _gate_plan(False, "#1") if legacy_intent else _result('{"speak":false,"reason":"闲聊"}')
    )
    await case.manager.handle_group_event(_event("10"))
    assert (await case.next_audit()).stale_action == "GATE_SILENT"
    case.llm.chat_completion.assert_awaited_once()
    case.sender.set_msg_emoji_like.assert_not_awaited()
    prompt = case.llm.chat_completion.await_args.args[1][-1].content
    assert '"speak":true,"reason"' in prompt and "react_intents" not in prompt


async def test_l2_reaction_budget_and_group_notices_in_dialogue(make_case):
    case = make_case([_gated_profile()])
    runtime = case.manager.runtimes[1]

    async def turn(msg_id, output):
        case.llm.chat_completion.side_effect = [
            _result('{"speak":true,"reason":"朋友群"}'),
            _result(output),
        ]
        await case.manager.handle_group_event(_event(msg_id, text=f"群友发言 {msg_id}"))
        audit = await case.next_audit()
        return audit, case.llm.chat_completion.await_args.args[1]

    audit, messages = await turn("10", "<|act:react:#1:抱抱|>")
    assert audit.stale_action == "MAIN_REACT"
    assert "抱抱（张臂安慰 / 忌强求亲近）" in messages[-1].content
    case.sender.set_msg_emoji_like.assert_awaited_once_with(1, "10", "49", emoji_type="1")
    case.sender.send_group_msg.assert_not_awaited()

    notice = EmojiLikeNoticeEvent(
        self_id=1,
        group_id=_GROUP,
        message_id="10",
        user_qq=42,
        emoji_id="49",
        emoji_type="1",
        is_add=True,
    )
    await case.manager.handle_emoji_like_notice(notice)
    eyes = notice.model_copy(update={"emoji_id": "128064", "emoji_type": "2"})
    await case.manager.handle_emoji_like_notice(eyes)
    await case.manager.handle_emoji_like_notice(eyes.model_copy(update={"user_qq": 43}))

    audit, messages = await turn("11", "我也在听。<|act:react:#1:赞|>")
    assert audit.final_reply == "我也在听。"
    assert "<|act:react:" not in messages[-1].content
    assert "[我贴了:抱抱]" in messages[1].content
    assert "群友贴表情:" in messages[1].content and "暗中观察×2" in messages[1].content
    assert all(message.role != "assistant" for message in messages)
    assert case.sender.set_msg_emoji_like.await_count == 1

    bot_notice = notice.model_copy(update={"message_id": "1001", "emoji_id": "182"})
    await case.manager.handle_emoji_like_notice(bot_notice)
    await case.manager.handle_emoji_like_notice(notice.model_copy(update={"is_add": False}))
    _, messages = await turn("12", "<|act:silent|>")
    assert any(
        message.role == "assistant" and "[群友贴表情: 笑哭×1]" in message.content
        for message in messages
    )
    assert "抱抱×" not in messages[1].content

    audit, messages = await turn("13", "这个我也喜欢！<|act:react:#1:暗中观察|><|act:react:#4:赞|>")
    assert audit.final_reply == "这个我也喜欢！" and audit.target_msg_id is None
    assert "抱抱（" not in messages[-1].content
    assert case.sender.set_msg_emoji_like.await_count == 2
    case.sender.set_msg_emoji_like.assert_awaited_with(1, "10", "128064", emoji_type="2")
    assert runtime.sessions[_GROUP].bot_reacted_targets == {
        ("10", "49", "1"),
        ("10", "128064", "2"),
    }

    for msg_id in ("14", "15"):
        await turn(msg_id, "<|act:silent|>")
    audit, messages = await turn("16", "<|act:react:#1:赞|>")
    assert audit.stale_action == "MAIN_REACT_BLOCKED"
    assert "群表情白名单" not in messages[-1].content
    assert case.sender.set_msg_emoji_like.await_count == 2


async def test_duplicate_reaction_is_blocked_even_with_a_fresh_window(make_case):
    profile = _gated_profile()
    profile.reaction_cooldown.min_human_messages_between = 0
    profile.reaction_cooldown.same_emoji_cooldown_seconds = 0
    case = make_case([profile])
    for msg_id, expected in (("10", "MAIN_REACT"), ("11", "MAIN_REACT_BLOCKED")):
        case.llm.chat_completion.side_effect = [_gate_plan(), _result("<|act:react:m10:赞|>")]
        await case.manager.handle_group_event(_event(msg_id))
        assert (await case.next_audit()).stale_action == expected
    case.sender.set_msg_emoji_like.assert_awaited_once_with(1, "10", "76", emoji_type="1")


@pytest.mark.parametrize(
    ("responses", "expected_outcome"),
    [
        (
            [_gate_plan(False, "#1"), _gate_mapping("#1")],
            "GATE_REACT_FAILED",
        ),
        (
            [
                _gate_plan(),
                _result("<|act:react:#1:76|>"),
            ],
            "MAIN_REACT_FAILED",
        ),
    ],
)
async def test_failed_reaction_records_audit_without_group_error_notice(
    make_case, responses: list[LLMResult], expected_outcome: str
) -> None:
    case = make_case([_gated_profile(enable_gate_reactions=expected_outcome.startswith("GATE"))])
    case.llm.chat_completion.side_effect = responses
    case.sender.set_msg_emoji_like.side_effect = OneBotSendError("unsupported emoji")
    with capture_logs() as logs:
        await case.manager.handle_group_event(_event("10"))
        audit = await case.next_audit()
        await case.manager.shutdown()

    assert (audit.action_type, audit.stale_action, audit.target_msg_id, audit.emoji_id) == (
        "react",
        expected_outcome,
        "10",
        "76",
    )
    case.sender.send_group_msg.assert_not_awaited()
    assert any(log["event"] == "group_reaction_failed" for log in logs)


async def test_compacted_session_preserves_newer_same_timestamp_rows_after_warmup(
    make_case,
) -> None:
    profile = _profile()
    profile.compaction.enabled = True
    case = make_case([profile])
    earlier = _history("42", 43, "U1", "已被覆盖的原文")
    later = _history("5", 44, "U2", "同一秒续接的原文")
    summary = ContextSummary(
        bot_id=profile.bot_id,
        group_id=_GROUP,
        summary_text="恢复的持久化摘要",
        covered_until_msg_id="42",
        covered_until_at=earlier.latest_at,
        created_at=_TIME,
        token_estimate=10,
    )
    case.store.load_recent_messages.return_value = [earlier, later]
    case.store.load_recent_summaries.return_value = [summary]
    await case.manager.handle_group_event(_event("10"))
    audit = await case.next_audit()
    await case.manager.shutdown()

    system, *history = [turn["content"] for turn in audit.context_snapshot]
    user = "\n".join(history)
    assert "恢复的持久化摘要" in system
    assert "同一秒续接的原文" in user and "已被覆盖的原文" not in user
    assert case.manager.runtimes[1].sessions[_GROUP].summaries == [summary]
    case.store.load_recent_summaries.assert_awaited_once_with(profile.bot_id, _GROUP, limit=3)


async def test_main_uses_hot_memory_while_recall_is_blocked(make_case) -> None:
    profile = _profile()
    profile.trigger_mode = "mention_only"
    profile.memory.enabled = True
    profile.memory.on_demand_recall_enabled = False
    profile.memory.warm_trigger_messages = 1
    case = make_case([profile])
    note = MemoryNote(
        bot_id=profile.bot_id,
        scope_group_id=_GROUP,
        entity_qqs=[42],
        summary_text="上周约好周五见",
        keywords=["周五"],
        created_at=_TIME,
    )
    case.store.recall_memory_notes.return_value = [note]
    await case.manager.handle_group_event(_event("10"))
    worker = case.manager.memory_worker
    assert worker is not None
    async with asyncio.timeout(1):
        while not worker.get_warm_memory(profile.bot_id, _GROUP).notes:
            await asyncio.sleep(0)

    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def blocking_recall(*_args: object) -> list[MemoryNote]:
        entered.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()
        return []

    case.store.recall_memory_notes.side_effect = blocking_recall
    await case.manager.handle_group_event(_event("11", sender=43, mention=True))
    await asyncio.wait_for(entered.wait(), timeout=1)
    audit = await case.next_audit()
    assert audit.final_reply == _REPLY
    assert "上周约好周五见" in audit.context_snapshot[-1]["content"]
    assert not cancelled.is_set()
    await case.manager.shutdown()
    assert cancelled.is_set()


@pytest.mark.parametrize(("direct", "enabled"), [(True, True), (False, True), (True, False)])
async def test_on_demand_recall_refreshes_memory_before_gate_or_main(
    make_case, monkeypatch, direct: bool, enabled: bool
) -> None:
    profile = _gated_profile()
    profile.memory.enabled = True
    profile.memory.on_demand_recall_enabled = enabled
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    scratch = MemoryScratchpadItem(
        bot_id=profile.bot_id,
        scope_group_id=_GROUP,
        origin="m2_recalled",
        summary_text="聚餐在松林餐厅",
    )

    async def recall(profile_arg, group_id, trigger, recent) -> WarmMemory:
        assert profile_arg is profile and group_id == _GROUP
        assert trigger.msg_id == "10" and "聚餐地址在哪？" in trigger.content
        assert recent == [trigger]
        worker._put_scratchpad(profile.bot_id, group_id, [scratch])
        return worker.get_warm_memory(profile.bot_id, group_id)

    on_demand = AsyncMock(side_effect=recall)
    monkeypatch.setattr(worker, "recall_on_demand", on_demand)
    case.llm.chat_completion.side_effect = [_result()] if direct else [_gate_plan(), _result()]

    await case.manager.handle_group_event(_event("10", text="聚餐地址在哪？", mention=direct))
    assert (await case.next_audit()).final_reply == _REPLY
    await case.manager.shutdown()

    assert on_demand.await_count == int(enabled)
    calls = case.llm.chat_completion.await_args_list
    assert [call.args[0] for call in calls] == (
        ["first-model"] if direct else ["gate", "first-model"]
    )
    requests = [call.args[1] for call in calls]
    memory_sections = [
        request[-1].content.partition("</working_memory>")[0] for request in requests
    ]
    assert all((scratch.summary_text in section) is enabled for section in memory_sections)
    if not direct:
        gate, main = requests
        assert (
            gate[0].content.split("</system_rules>", 1)[1]
            == main[0].content.split("</system_rules>", 1)[1]
        )
        assert gate[1:-1] == main[1:-1]
        assert memory_sections[0] == memory_sections[1]
    (trace,) = case.traces.list_recent()
    hot_memory = next(step for step in trace.steps if step.stage == "hot_memory_and_tools")
    assert hot_memory.detail["on_demand_recalled"] is enabled


@pytest.mark.parametrize(
    ("scenario", "error_type"),
    [
        ("reply", None),
        ("mixed", None),
        ("repeat", None),
        ("retry", None),
        ("failure", "OSError"),
        ("timeout", "TimeoutError"),
    ],
)
async def test_deep_recall_action_uses_one_search_and_refreshes_l2(
    make_case, monkeypatch, scenario: str, error_type: str | None
) -> None:
    profile = _profile()
    profile.memory.enabled = True
    profile.memory.deep_recall_mode = "action"
    profile.memory.associative_timeout_seconds = 0.01
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    scratch = MemoryScratchpadItem(
        bot_id=profile.bot_id,
        scope_group_id=_GROUP,
        origin="m2_recalled",
        summary_text="聚餐在松林餐厅，七点集合。",
    )

    async def recall(profile_arg, group_id, query, recent) -> list[MemoryScratchpadItem]:
        assert (profile_arg, group_id, query) == (profile, _GROUP, "聚餐 地址")
        assert [message.msg_id for message in recent] == ["10"]
        if scenario == "failure":
            raise OSError("storage unavailable")
        if scenario == "timeout":
            await asyncio.Future()
        worker._put_scratchpad(profile.bot_id, _GROUP, [scratch])
        return [scratch]

    deep_recall = AsyncMock(side_effect=recall)
    monkeypatch.setattr(worker, "recall_deep", deep_recall)
    reply = scratch.summary_text if error_type is None else "暂时查不到聚餐地址。"
    repeat = "<|tool:recall:再查一次|>"
    follow_up = {
        "mixed": repeat + reply,
        "repeat": repeat,
        "retry": repeat,
    }.get(scenario, reply)
    responses = [_result("<|tool:recall:聚餐   地址|>"), _result(follow_up)]
    if scenario == "retry":
        responses.append(_result(reply))
    case.llm.chat_completion.side_effect = responses

    await case.manager.handle_group_event(
        _event("10", text="聚餐地址在哪？", mention=scenario != "repeat")
    )
    audit = await case.next_audit()
    await case.manager.shutdown()

    deep_recall.assert_awaited_once()
    calls = case.llm.chat_completion.await_args_list
    assert len(calls) == len(responses)
    first, second, *retry = [call.args[1] for call in calls]
    assert {call.kwargs["session_id"] for call in calls} == {
        case.manager.runtimes[1].sessions[_GROUP].llm_session_id
    }
    assert first[:-1] == second[:-1]
    assert "<|tool:recall:检索词|>" in first[-1].content
    assert scratch.summary_text not in first[-1].content
    assert "<|tool:recall:检索词|>" not in second[-1].content
    assert "禁止再次输出 <|tool:recall:...|>" in second[-1].content
    assert (scratch.summary_text in second[-1].content) is (error_type is None)
    assert ("深度记忆检索失败" in second[-1].content) is (error_type is not None)
    if retry:
        assert "上一次没有可发送内容" in retry[0][-1].content
        assert "<|tool:recall:检索词|>" not in retry[0][-1].content
    if scenario == "repeat":
        assert audit.stale_action == "RECALL_IGNORED"
        case.sender.send_group_msg.assert_not_awaited()
    else:
        case.sender.send_group_msg.assert_awaited_once_with(1, _GROUP, reply, reply_to_msg_id=None)
        assert audit.final_reply == reply
    (trace,) = case.traces.list_recent()
    detail = next(step.detail for step in trace.steps if step.stage == "main_llm")
    assert detail["deep_recall_action_query"] == "聚餐 地址"
    assert detail["deep_recall_action_hits"] == int(error_type is None)
    assert detail["deep_recall_action_error"] == error_type
    assert detail["deep_recall_reinvoked"] is True
    operation = next(item for item in trace.operations if item["name"] == "deep_recall_action")
    assert operation["status"] == ("ok" if error_type is None else "error")
    assert trace.request_context is not None
    memory_zone, runtime_zone = trace.request_context["zones"][-2:]
    final_tail = calls[-1].args[1][-1].content
    assert runtime_zone["content"] == final_tail.removeprefix(memory_zone["content"]).strip()
    assert audit.context_snapshot[-1]["content"] == final_tail


@pytest.mark.parametrize("during", ["on_demand", "deep"])
async def test_reset_supersedes_recall_before_next_model_call(
    make_case, monkeypatch, during
) -> None:
    profile = _profile()
    profile.memory.enabled = True
    profile.memory.deep_recall_mode = "action"
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    entered, release = asyncio.Event(), asyncio.Event()

    async def wait_for_reset(*_args: object):
        entered.set()
        await release.wait()
        return [] if during == "deep" else WarmMemory()

    monkeypatch.setattr(worker, f"recall_{during}", wait_for_reset)
    case.llm.chat_completion.return_value = _result("<|act:recall:聚餐|>")
    await case.manager.handle_group_event(_event("10", mention=True))
    await asyncio.wait_for(entered.wait(), 1)
    runtime = case.manager.get_runtime(profile.bot_id)
    reset = asyncio.create_task(case.manager.manual_reset_group_context(profile.bot_id, _GROUP))
    try:
        async with asyncio.timeout(1):
            while _GROUP not in runtime._pending_resets:
                await asyncio.sleep(0)
    finally:
        release.set()
    assert (await asyncio.wait_for(reset, 1)).status == "succeeded"
    assert (await case.next_audit()).stale_action == "CONTEXT_RESET"
    assert case.llm.chat_completion.await_count == int(during == "deep")
    case.sender.send_group_msg.assert_not_awaited()


@pytest.mark.parametrize("mode", ["tool", "off"])
async def test_deep_recall_tool_is_attached_only_in_tool_mode(make_case, monkeypatch, mode) -> None:
    profile = _gated_profile()
    profile.memory.enabled = True
    profile.memory.deep_recall_mode = mode
    case = make_case([profile])
    worker = case.manager.memory_worker
    assert worker is not None
    deep_recall = AsyncMock(return_value=[])
    monkeypatch.setattr(worker, "recall_deep", deep_recall)
    result = _result("<|act:recall:聚餐地址|>" + _REPLY)
    if mode == "tool":
        tool_call = ToolCall(id="1", name="deep_recall_memory", arguments={"query": "聚餐地址"})
        first = _result("").model_copy(update={"tool_calls": [tool_call]})
        case.llm.chat_completion.side_effect = [_gate_plan(), first, result]
    else:
        case.llm.chat_completion.side_effect = [_gate_plan(), result]

    await case.manager.handle_group_event(_event("10", text="聚餐地址在哪？"))
    assert (await case.next_audit()).final_reply == _REPLY
    calls = case.llm.chat_completion.await_args_list
    gate, main, *follow_ups = calls
    assert len(follow_ups) == deep_recall.await_count == int(mode == "tool")
    assert gate.kwargs.get("tools") == main.kwargs.get("tools")
    for call in calls[:2]:
        assert [tool.name for tool in call.kwargs.get("tools", [])] == (
            ["deep_recall_memory"] if mode == "tool" else []
        )
        assert ("deep_recall_memory" in call.args[1][0].content) is (mode == "tool")
        assert "<|tool:recall:" not in call.args[1][-1].content


async def test_shared_memory_worker_uses_each_bots_own_llm_client(make_case) -> None:
    first, second = _profile(), _profile("second", 2)
    for profile in (first, second):
        profile.trigger_mode = "mention_only"
        profile.memory.enabled = True
        profile.compaction.enabled = True
        profile.compaction.epoch_soft_messages = 1
        profile.compaction.epoch_trigger_messages = 2
        profile.worker_model_key = "worker"
    clients = {profile.bot_id: Mock(spec=LLMClient) for profile in (first, second)}
    for bot_id, client in clients.items():
        client.chat_completion.return_value = _result(f"{bot_id} 的纪元摘要")
    case = make_case([first, second], clients)
    for self_id in (1, 2):
        await case.manager.handle_group_event(_event("10", self_id=self_id, text="要压缩的旧消息"))
        await case.manager.handle_group_event(_event("11", self_id=self_id, text="继续当前话题"))
    async with asyncio.timeout(2):
        while case.store.save_summary.await_count < 2:
            await asyncio.sleep(0)
    for bot_id, client in clients.items():
        client.chat_completion.assert_awaited_once()
        assert (
            client.chat_completion.await_args.kwargs["session_id"] == f"{bot_id}:{_GROUP}:summary"
        )
    assert {
        call.args[0].bot_id: call.args[0].summary_text
        for call in case.store.save_summary.await_args_list
    } == {bot_id: f"{bot_id} 的纪元摘要" for bot_id in clients}


async def test_m1_restores_reset_boundary_and_accepts_legacy_reaction_target(make_case) -> None:
    case = make_case([_profile()])
    marker = "<|act:react:10:76|>"
    case.llm.chat_completion.return_value = _result(marker)
    await case.manager.handle_group_event(_event("10"))
    audit = await case.next_audit()
    assert case.manager.memory_worker is None
    assert audit.stale_action == "MAIN_REACT" and audit.action_type == "react"
    case.llm.chat_completion.assert_awaited_once()
    case.store.load_recent_messages.assert_awaited_once()
    case.store.load_recent_summaries.assert_awaited_once_with("first", _GROUP, limit=3)
    case.store.recall_memory_notes.assert_not_awaited()
    case.store.load_user_impressions.assert_not_awaited()
    case.sender.set_msg_emoji_like.assert_awaited_once_with(1, "10", "76", emoji_type="1")


async def test_manual_reset_persists_before_erasing_context_with_compaction_disabled(
    make_case,
) -> None:
    case = make_case([_profile()])
    await case.manager.handle_group_event(_event("10", text="清理前的消息"))
    await case.next_audit()
    session = case.manager.get_runtime("first").sessions[_GROUP]
    before_id = session.llm_session_id

    case.store.save_summary.side_effect = OSError("store unavailable")
    with pytest.raises(OSError, match="store unavailable"):
        await case.manager.manual_reset_group_context("first", _GROUP)
    assert session.llm_session_id == before_id
    assert any("清理前的消息" in msg.content for msg in session.buffer)

    case.store.save_summary.side_effect = None
    result = await case.manager.manual_reset_group_context("first", _GROUP)
    assert result.status == "succeeded"
    assert result.context_generation == 1
    assert result.before_tokens > 0 and result.after_tokens == 0
    assert not session.buffer and session.llm_session_id != before_id
    marker = case.store.save_summary.await_args.args[0]
    assert marker.summary_text == "" and marker.covered_until_msg_id == "1001"


async def test_cancelled_admin_reset_finishes_the_persisted_change(make_case) -> None:
    case = make_case([_profile()])
    await case.manager.handle_group_event(_event("10"))
    await case.next_audit()
    session = case.manager.get_runtime("first").sessions[_GROUP]
    entered, release = asyncio.Event(), asyncio.Event()

    async def persist(_marker: ContextSummary) -> None:
        entered.set()
        await release.wait()

    case.store.save_summary.side_effect = persist
    task = asyncio.create_task(case.manager.manual_reset_group_context("first", _GROUP))
    await asyncio.wait_for(entered.wait(), 1)
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert session.context_generation == 1
    assert not session.buffer


async def test_admin_reset_discards_the_active_model_response(make_case) -> None:
    case = make_case([_profile()])
    entered, release = asyncio.Event(), asyncio.Event()

    async def waiting_model(*_args: object, **_kwargs: object) -> LLMResult:
        entered.set()
        await release.wait()
        return _result("已经被重置的旧回答")

    case.llm.chat_completion.side_effect = waiting_model
    await case.manager.handle_group_event(_event("10", mention=True))
    await asyncio.wait_for(entered.wait(), 1)
    runtime = case.manager.get_runtime("first")
    reset = asyncio.create_task(case.manager.manual_reset_group_context("first", _GROUP))
    try:
        async with asyncio.timeout(1):
            while _GROUP not in runtime._pending_resets:
                await asyncio.sleep(0)
    finally:
        release.set()
    result = await asyncio.wait_for(reset, 1)
    assert result.status == "succeeded"
    case.sender.send_group_msg.assert_not_awaited()
    assert case.traces.list_recent(limit=1)[0].outcome == "CONTEXT_RESET"


async def test_admin_reset_cutoff_sits_between_old_and_new_message_writes(make_case) -> None:
    profile = _profile()
    profile.trigger_mode = "mention_only"
    case = make_case([profile])
    first_started, release_first, new_written = asyncio.Event(), asyncio.Event(), asyncio.Event()
    writes: list[str] = []

    async def write_message(message: NormalizedMessage) -> None:
        if message.msg_id == "10":
            first_started.set()
            await release_first.wait()
        writes.append(message.msg_id)
        if message.msg_id == "12":
            new_written.set()

    async def resolve_watermark(marker: ContextSummary) -> ContextSummary:
        assert writes == ["10", "11"]
        return marker.model_copy(update={"covered_until_msg_id": writes[-1]})

    case.store.save_message.side_effect = write_message
    case.store.save_summary.side_effect = lambda _marker: writes.append("watermark")
    case.store.load_recent_messages_after_reset = AsyncMock(return_value=[])
    case.store.resolve_reset_watermark = AsyncMock(side_effect=resolve_watermark)

    await case.manager.handle_group_event(_event("10"))
    await asyncio.wait_for(first_started.wait(), 1)
    await case.manager.handle_group_event(_event("11", sender=43))
    session = case.manager.get_runtime("first").sessions[_GROUP]
    reset = asyncio.create_task(case.manager.manual_reset_group_context("first", _GROUP))
    try:
        async with asyncio.timeout(1):
            while session._arrivals_during_reset is None:
                await asyncio.sleep(0)
        await case.manager.handle_group_event(_event("12", sender=44))
    finally:
        release_first.set()
    assert (await reset).status == "succeeded"
    await asyncio.wait_for(new_written.wait(), 1)
    assert writes == ["10", "11", "watermark", "12"]
    assert [message.msg_id for message in session.buffer] == ["12"]


async def test_manual_compaction_preserves_model_context_with_automatic_features_off(
    make_case,
) -> None:
    profile = _profile()
    profile.worker_model_key = profile.chat_model_key
    case = make_case([profile])
    case.store.load_recent_messages.return_value = [
        _history("1", 42, "U1", "已经商量过周五的安排"),
        _history("2", 43, "U2", "第二件事"),
        _history("3", 44, "U3", "最近消息"),
    ]
    summary = "大家决定周五见"
    case.llm.chat_completion.side_effect = [_result(summary), _result()]
    result = await case.manager.manual_compact_group_context("first", _GROUP)
    assert result.status == "succeeded" and result.summary_preview == summary
    assert case.manager.memory_worker is None
    await case.manager.handle_group_event(_event("10", text="接着聊", mention=True))
    audit = await case.next_audit()
    context = " ".join(turn["content"] for turn in audit.context_snapshot)
    assert summary in context
    assert "已经商量过周五的安排" not in context


@pytest.mark.parametrize("automatic", [False, True])
async def test_epoch_trace_contains_summary_and_llm_operations(
    make_case, trace_router, automatic
) -> None:
    profile = _profile()
    profile.worker_model_key = "worker"
    profile.compaction.enabled = automatic
    profile.compaction.epoch_soft_messages = 1
    profile.compaction.epoch_trigger_messages = 2
    profile.compaction.keep_recent_messages = 1
    summary = "大家决定周五见"
    router = trace_router("worker", summary)
    case = make_case([profile], {profile.bot_id: router})
    case.store.load_recent_messages.return_value = [
        _history("1", 42, "U1", "已经商量过周五的安排"),
        _history("2", 43, "U2", "第二件事"),
        _history("3", 44, "U3", "最近消息"),
    ]
    if automatic:
        runtime = case.manager.runtimes[1]
        session = await runtime._get_session(_GROUP)
        assert session is not None
        runtime._queue_epoch(session)
        await runtime._epoch_tasks[_GROUP]
    else:
        result = await case.manager.manual_compact_group_context("first", _GROUP)
        assert result.status == "succeeded"
    (trace,) = case.traces.list_recent(event_type="epoch")
    compact, commit = trace.steps
    assert compact.detail["summary_preview"] == commit.detail["summary_preview"] == summary
    assert compact.detail["summary_tokens"] > 0 and compact.detail["model_slot"] == "worker"
    assert compact.detail["evicted_preview"][0] == {
        "msg_id": "1",
        "sender": "U1",
        "text": "已经商量过周五的安排",
    }
    assert compact.detail["evicted_count"] == commit.detail["evicted"] == 2
    assert commit.detail["remaining_messages"] == 1
    (operation,) = [item for item in trace.operations if item["kind"] == "llm"]
    assert operation["stage"] == "epoch_compact" and operation["output"] == summary
    assert "已经商量过周五的安排" in operation["request_context"]["turns"][-1]["content"]
    assert (operation["prompt_tokens"], operation["completion_tokens"]) == (27, 13)
    assert operation["attempts"][0]["response_json"]["choices"]


async def test_cold_context_load_retries_before_replaying_history_if_watermark_query_fails(
    make_case,
) -> None:
    case = make_case([_profile()])
    old = _history("8", 42, "U1", "重置前的历史")
    case.store.load_recent_messages.return_value = [old]
    marker = ContextSummary(
        bot_id="first",
        group_id=_GROUP,
        summary_text="",
        covered_until_msg_id=old.msg_id,
        covered_until_at=old.latest_at,
        token_estimate=0,
        created_at=_TIME,
    )
    case.store.load_recent_summaries.side_effect = [OSError("summary read failed"), [marker]]

    with pytest.raises(OSError, match="summary read failed"):
        await case.manager.handle_group_event(_event("9"))
    assert _GROUP not in case.manager.get_runtime("first").sessions
    case.store.load_recent_messages.assert_not_awaited()
    case.llm.chat_completion.assert_not_awaited()

    await case.manager.handle_group_event(_event("10", text="重置后的消息", mention=True))
    audit = await case.next_audit()
    rendered = " ".join(turn["content"] for turn in audit.context_snapshot)
    assert "重置后的消息" in rendered
    assert "重置前的历史" not in rendered


async def test_proactive_receipt_does_not_block_next_chat_turn(tmp_path: Path, make_case) -> None:
    profile = _profile()
    profile.workspace = runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path))
    profile.activity.enabled = True
    profile.activity.quiet_window_minutes = (0, 5)
    case = make_case([_profile()])
    store = Mock(spec=InspirationStore)
    now = datetime.now(UTC)
    store.pick_shareable_inspiration.return_value = InspirationItem(
        id=7,
        bot_id=profile.bot_id,
        source="rss",
        external_id="inspiration",
        summary="一件很有意思的事",
        score=9.5,
        created_at=now,
        expires_at=now + timedelta(hours=1),
    )
    store.reserve_proactive_share.return_value = True
    store.mark_inspiration_status.return_value = True
    runtime = bot_instance.BotRuntime(
        profile,
        {1},
        case.store,
        case.llm,
        case.sender,
        case.audit,
        inspiration_store=store,
        workspace=BotWorkspaceSandbox(profile.bot_id, profile.workspace),
    )
    runtime.fsm.override(BotFsmState.CHATTING)
    runtime._last_inbound[_GROUP] = bot_instance.monotonic()
    await runtime._get_session(_GROUP)
    assert runtime.slow_brain is not None
    proactive_started, release = asyncio.Event(), asyncio.Event()
    case.llm.chat_completion.side_effect = lambda *args, **kwargs: _result(
        "刚想起这事" if kwargs["session_id"].endswith(":proactive_share") else _REPLY
    )

    async def send(_self_id: int, _group_id: int, text: str, **_kwargs: object) -> str:
        if text == "刚想起这事":
            proactive_started.set()
            await release.wait()
            return "proactive"
        return "fast"

    case.sender.send_group_msg.side_effect = send
    job = asyncio.create_task(runtime.slow_brain.run_cycle())
    try:
        await asyncio.wait_for(proactive_started.wait(), 1)
        await runtime.handle_group_event(_event("10", mention=True))
        assert (await case.next_audit()).final_reply == _REPLY
        assert not job.done()
    finally:
        release.set()
        await job
        await runtime.shutdown()
    store.mark_inspiration_status.assert_awaited_once_with(
        "first", 7, InspirationStatus.SHARED, group_id=_GROUP
    )


@pytest.mark.parametrize("start_fails, restart", [(False, False), (True, False), (False, True)])
async def test_main_cleans_up_in_order_after_signal_or_start_failure(
    monkeypatch: pytest.MonkeyPatch, start_fails: bool, restart: bool
) -> None:
    order: list[str] = []
    signals: dict[signal.Signals, Callable[[], None]] = {}
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", signals.__setitem__)
    monkeypatch.setattr(loop, "remove_signal_handler", signals.pop)
    monkeypatch.setattr(entry_point.os, "name", "posix")

    def operation(name: str) -> AsyncMock:
        mock = AsyncMock(side_effect=lambda: order.append(name))
        return mock

    controller = entry_point.RestartController(lambda: order.append("restart"))

    def start() -> None:
        order.append("ws.start")
        if start_fails:
            raise OSError("Cannot bind mock gateway")
        if restart:
            controller.request_restart()
        else:
            signals[signal.SIGTERM]()

    def router(*_args, client: httpx.AsyncClient | None = None) -> Mock:
        order.append("llm.create" if client is None else "slow_llm.create")
        return Mock(aclose=operation("llm.close"), client=client)

    def manager(_profiles, _store, llm, *_args, **options) -> Mock:
        assert llm.client is None
        assert options["slow_llm_clients"]["first"].client is options["activity_http_client"]
        order.append("manager.create")
        return Mock(runtimes={1: Mock()}, shutdown=operation("manager.shutdown"))

    monkeypatch.setattr(
        entry_point,
        "PgStore",
        Mock(return_value=Mock(connect=operation("pg.connect"), close=operation("pg.close"))),
    )
    monkeypatch.setattr(entry_point, "LLMRouter", router)
    monkeypatch.setattr(entry_point, "MultiBotManager", manager)
    monkeypatch.setattr(
        entry_point, "AuditLogger", Mock(return_value=Mock(drain=operation("audit.drain")))
    )
    monkeypatch.setattr(
        entry_point,
        "OneBotWSGateway",
        Mock(
            return_value=Mock(
                start=AsyncMock(side_effect=start), stop=operation("ws.stop"), port=8080
            )
        ),
    )
    config = GlobalConfig(postgres=PostgresConfig(dsn="postgresql://mock"), llm_models={})

    if start_fails:
        with pytest.raises(OSError, match="Cannot bind mock gateway"):
            await entry_point.run(config, [_profile()], restart_controller=controller)
    else:
        await entry_point.run(config, [_profile()], restart_controller=controller)

    assert order == [
        "pg.connect",
        "llm.create",
        "slow_llm.create",
        "manager.create",
        "ws.start",
        "ws.stop",
        "manager.shutdown",
        "audit.drain",
        "llm.close",
        "pg.close",
    ] + (["restart"] if restart else [])
    assert not signals


async def test_main_keeps_private_rss_urls_out_of_httpx_request_logs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    subscription = "synthetic-rss-subscription"
    profile = _profile()
    profile.workspace = runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path))
    profile.activity.enabled = True
    profile.activity.rss_feeds = [f"https://feeds.invalid/rss?subscription={subscription}"]
    profile.activity_model_key = "worker"
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    controller = entry_point.RestartController()
    received = []

    def respond(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response(403)

    async def start() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            activity = TwitterRssActivity(client, Mock(spec=LLMClient))
            assert await activity.run(profile, workspace) == []
        controller.stop.set()

    logger = logging.getLogger("httpx")
    monkeypatch.setattr(logger, "filters", [])
    store = Mock(connect=AsyncMock(), close=AsyncMock())
    monkeypatch.setattr(entry_point, "PgStore", Mock(return_value=store))
    monkeypatch.setattr(
        entry_point,
        "OneBotWSGateway",
        Mock(return_value=Mock(port=8080, start=AsyncMock(side_effect=start), stop=AsyncMock())),
    )
    config = GlobalConfig(postgres=PostgresConfig(dsn="postgresql://mock"))
    with caplog.at_level(logging.INFO, logger="httpx"), capture_logs() as events:
        await entry_point.run(config, [profile], restart_controller=controller)
        assert logger.level == logging.INFO

    assert len(received) == 1 and received[0].url.params["subscription"] == subscription
    assert "HTTP Request:" not in caplog.text and subscription not in caplog.text
    assert any(
        entry["event"] == "slow_brain_activity_failed" and entry["error_type"] == "HTTPStatusError"
        for entry in events
    )
    assert subscription not in repr(events)


async def test_enabled_tools_share_the_gate_and_main_snapshot(make_case) -> None:
    profile = _gated_profile()
    profile.enabled_tools = ["lookup"]
    tool = ToolDefinition(
        name="lookup", description="Look up a note", parameters={"type": "object"}
    )
    registry = ToolRegistry([ToolSpec(definition=tool, catalog_hint="Find a stored note")])
    case = make_case([profile], registry=registry)
    case.llm.chat_completion.side_effect = [_gate_plan(), _result()]
    await case.manager.handle_group_event(_event("10"))
    await case.next_audit()
    calls = case.llm.chat_completion.await_args_list
    assert calls[0].kwargs["tools"] == calls[1].kwargs["tools"] == [tool]
    assert calls[0].kwargs["tool_choice"] == "none"
    gate, main = [call.args[1] for call in calls]
    assert gate[1:-1] == main[1:-1]
    assert (
        gate[0].content.partition("</system_rules>")[2]
        == main[0].content.partition("</system_rules>")[2]
    )
    (trace,) = case.traces.list_recent()
    assert trace.outcome == "SEND_DIRECT"
    assert [step.stage for step in trace.steps] == list(bot_instance._TRACE_STAGES)
    assert all(step.status in {"ok", "skipped"} and step.latency_ms >= 0 for step in trace.steps)
    assert trace.request_context is not None
    assert trace.request_context["attached_tools"] == [tool.model_dump()]
    assert trace.request_context["turns"][0]["role"] == "user"
    by_stage = {step.stage: step.detail for step in trace.steps}
    assert by_stage["L0_ingest"]["msg_id"] == "10"
    assert by_stage["L1a_rule_gate"]["allowed"] is True
    assert by_stage["L1a_rule_gate"]["rpm_utilization"] == 0.0
    assert by_stage["L1b_model_gate"]["model_slot"] == "gate"
    assert isinstance(by_stage["L2_context_build"]["estimated_usage"], int)
    assert by_stage["main_llm"]["raw_output_preview"] == _REPLY
    assert by_stage["postprocess"]["max_similarity"] == 0.0
    assert by_stage["L3_stale_check"]["delta"] == 0
    assert by_stage["dispatch"]["sent_preview"] == _REPLY


@pytest.mark.parametrize("mode", ["filtered", "silent", "react", "error"])
async def test_tracing_keeps_short_circuits_and_errors(make_case, mode: str) -> None:
    profile = _gated_profile(enable_gate_reactions=mode == "react")
    if mode == "filtered":
        profile.trigger_mode = "mention_only"
        profile.gate.enabled = False
    case = make_case([profile])
    if mode == "silent":
        case.llm.chat_completion.return_value = _gate_plan(False)
    if mode == "react":
        case.llm.chat_completion.side_effect = [_gate_plan(False, "#1"), _gate_mapping("#1")]
    if mode == "error":
        case.llm.chat_completion.side_effect = [_gate_plan(), OSError("offline")]
    await case.manager.handle_group_event(_event("10"))
    async with asyncio.timeout(2):
        while not case.traces.list_recent():
            await asyncio.sleep(0)
    (trace,) = case.traces.list_recent()
    assert (
        trace.outcome
        == {
            "filtered": "FILTERED",
            "silent": "GATE_SILENT",
            "react": "GATE_REACT",
            "error": "ERROR",
        }[mode]
    )
    assert [step.stage for step in trace.steps] == list(bot_instance._TRACE_STAGES)
    assert (trace.request_context is not None) is (mode == "error")


async def test_reload_switches_profile_on_same_websocket_and_rolls_back(
    make_case, tmp_path: Path
) -> None:
    old, new = _profile(), _profile("second", 1)
    old.allowed_groups = new.allowed_groups = [_GROUP]
    new.workspace = runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path))
    case = make_case([old])
    gateway = OneBotWSGateway(OneBotWSConfig(port=0), case.manager.handle_group_event)
    gateway.on_bot_online = case.manager.handle_bot_online
    await gateway.start()
    try:
        async with (
            ClientSession() as client,
            client.ws_connect(
                f"http://127.0.0.1:{gateway.port}{gateway.config.path}",
                headers={"X-Self-ID": "1"},
            ) as socket,
        ):
            original = case.manager.runtimes[1]
            status = await socket.receive_json(timeout=1)
            assert status["action"] == "get_status"
            await socket.send_json(
                {"echo": status["echo"], "status": "ok", "data": {"online": True}}
            )
            greeted, group, _, _ = await asyncio.wait_for(case.sends.get(), timeout=1)
            assert (greeted, group) == (1, _GROUP)
            assert original.background_started and original.slow_brain is None
            with pytest.raises(ValueError, match="distinct"):
                await case.manager.reload_profiles([old, new], {})
            assert case.manager.runtimes[1] is original
            await case.manager.reload_profiles([new], {})
            replacement = case.manager.runtimes[1]
            assert replacement.profile.bot_id == "second"
            assert replacement.slow_brain is not None and replacement.slow_brain._task is not None
            case.sender.send_group_msg.assert_awaited_once()
            assert gateway.connected_self_ids == {1}
            await socket.send_json(
                {
                    "post_type": "message",
                    "message_type": "group",
                    "group_id": _GROUP,
                    "message_id": 10,
                    "user_id": 42,
                    "time": int(_TIME.timestamp()),
                    "message": "你好",
                }
            )
            audit = await case.next_audit()
            assert audit.bot_id == "second" and audit.stale_action == "SEND_DIRECT"
            assert not socket.closed
    finally:
        await gateway.stop()


async def test_embedding_clients_are_per_bot_and_close_after_their_workers(
    make_case, monkeypatch
) -> None:
    first, second, disabled = _profile(), _profile("second", 2), _profile("disabled", 3)
    for profile in (first, second, disabled):
        profile.memory.enabled = profile is not disabled
        profile.memory.embedding.enabled = True
        profile.memory.embedding.model = profile.bot_id
    replacement = first.model_copy(deep=True)
    replacement.memory.embedding.model = "replacement"
    without_embedding = second.model_copy(deep=True)
    without_embedding.memory.embedding.enabled = False
    clients = {model: Mock(spec=EmbeddingClient) for model in ("first", "second", "replacement")}
    factory = Mock(side_effect=lambda config: clients[config.model])
    monkeypatch.setattr(entry_point, "build_embedding_client", factory)

    manager = make_case([first, second, disabled]).manager
    old_worker = manager.memory_worker
    assert old_worker is not None
    assert manager._embedding_clients == {"first": clients["first"], "second": clients["second"]}
    assert old_worker._embedding_clients == manager._embedding_clients
    for bot_id, provider in old_worker._adaptive_providers.items():
        assert provider._embedding_client is clients[bot_id]

    async def close_old_client() -> None:
        assert old_worker._closed

    clients["first"].aclose.side_effect = close_old_client
    clients["second"].aclose.side_effect = close_old_client
    await manager.reload_profiles([replacement, without_embedding], {})

    clients["first"].aclose.assert_awaited_once()
    clients["second"].aclose.assert_awaited_once()
    clients["replacement"].aclose.assert_not_awaited()
    assert [call.args[0].model for call in factory.call_args_list] == [
        "first",
        "second",
        "replacement",
    ]
    new_worker = manager.memory_worker
    assert new_worker is not None and new_worker is not old_worker
    assert (
        new_worker._embedding_clients
        == manager._embedding_clients
        == {"first": clients["replacement"]}
    )
    assert new_worker._adaptive_providers["first"]._embedding_client is clients["replacement"]
    assert new_worker._adaptive_providers["second"]._embedding_client is None

    async def close_new_client() -> None:
        assert new_worker._closed

    clients["replacement"].aclose.side_effect = close_new_client
    await manager.shutdown()
    await manager.shutdown()
    clients["replacement"].aclose.assert_awaited_once()
    assert manager._embedding_clients == {}


async def test_failed_embedding_reload_closes_only_candidate_clients(
    make_case, monkeypatch
) -> None:
    first, second = _profile(), _profile("second", 2)
    for profile in (first, second):
        profile.memory.enabled = profile.memory.embedding.enabled = True
    old_client, candidate = Mock(spec=EmbeddingClient), Mock(spec=EmbeddingClient)
    monkeypatch.setattr(
        entry_point,
        "build_embedding_client",
        Mock(side_effect=[old_client, candidate, RuntimeError("failed to create second client")]),
    )
    manager = make_case([first]).manager
    old_worker = manager.memory_worker

    with pytest.raises(RuntimeError, match="failed to create second client"):
        await manager.reload_profiles([first, second], {})

    candidate.aclose.assert_awaited_once()
    old_client.aclose.assert_not_awaited()
    assert manager.memory_worker is old_worker
    assert manager._embedding_clients == {"first": old_client}


@pytest.mark.parametrize("shared_slot", ["", "reasoning"])
async def test_subagent_slots_keep_text_web_and_vision_draw_independent(
    make_case, tmp_path, shared_slot
) -> None:
    profile = _profile()
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    profile.llm = {
        profile.chat_model_key: LLMModelConfig(provider="openai", api_key="test", model="gpt-4o"),
        "reasoning": LLMModelConfig(
            provider="opencode_go",
            api_key="test",
            model="deepseek-v4.1-flash",
            reasoning_model=True,
        ),
    }
    profile.subagents.enabled = profile.subagents.web.enabled = profile.subagents.draw.enabled = (
        True
    )
    profile.subagents.model = shared_slot
    profile.subagents.web.model = "reasoning" if not shared_slot else ""
    profile.subagents.draw.model = profile.chat_model_key if shared_slot else ""
    async with httpx.AsyncClient() as http:
        manager = make_case([profile], activity_http_client=http).manager
        tools = manager.runtimes[1].async_tool_manager
        assert tools.has_capacity(_GROUP, "web") and tools.has_capacity(_GROUP, "draw")
        assert tools._runners["web"]._loop._model == "reasoning"
        assert tools._runners["draw"]._loop._model == profile.chat_model_key

        for runner in ("web", "draw"):
            invalid = profile.model_copy(deep=True)
            getattr(invalid.subagents, runner).model = "unknown-slot"
            with pytest.raises(
                ValueError, match=rf"Unknown model slot 'unknown-slot' for subagents_{runner}"
            ):
                await manager.reload_profiles([invalid], {})
            assert manager.runtimes[1].async_tool_manager is tools


async def test_reload_and_shutdown_reap_owned_inference_processes(make_case, monkeypatch, tmp_path):
    profile = _profile()
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    profile.subagents.enabled = profile.subagents.draw.enabled = True
    profile.memory.enabled = profile.memory.embedding.enabled = True
    profile.memory.embedding.base_url = "http://127.0.0.1:18081/v1"
    profile.memory.embedding.dimensions = 2
    commands = [sys.executable, "-c", "import time; time.sleep(60)"]
    embedding = ManagedLocalServiceConfig(
        enabled=True,
        command=commands,
        health_url="http://127.0.0.1:18081/health",
        idle_shutdown_seconds=0,
    )
    draw = ManagedLocalServiceConfig(
        enabled=True,
        command=commands,
        health_url="http://127.0.0.1:17860/health",
        idle_shutdown_seconds=0,
    )
    profile.memory.embedding.managed_service = embedding
    profile.subagents.draw.managed_service = draw
    ready = set()

    async def respond(_transport, request):
        if request.url.path == "/health":
            status = 200 if request.url.port in ready else 503
            ready.add(request.url.port)
            return httpx.Response(status)
        assert request.url.path == "/v1/embeddings"
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0]}]})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", respond)
    manager = make_case([profile]).manager
    for close in (lambda: manager.reload_profiles([profile], {}), manager.shutdown):
        embedding_service = manager._local_services[embedding.health_url]
        draw_service = manager._local_services[draw.health_url]
        assert embedding_service._process is draw_service._process is None
        runners = manager.runtimes[1].async_tool_manager._runners
        assert runners["draw"]._backend._service is draw_service
        assert await manager._embedding_clients[profile.bot_id].embed(["hello"]) == [[1.0, 0.0]]
        async with draw_service.use():
            processes = [embedding_service._process, draw_service._process]
            assert all(process is not None and process.returncode is None for process in processes)
        await close()
        assert all(process.returncode == -signal.SIGTERM for process in processes)
        assert embedding_service._client.is_closed and draw_service._client.is_closed
        ready.clear()


async def test_three_compaction_failures_reset_the_runtime_context(make_case) -> None:
    profile = _profile()
    profile.trigger_mode = "mention_only"
    profile.ring_buffer_size = 2
    profile.worker_model_key = "worker"
    profile.compaction.enabled = True
    profile.compaction.epoch_soft_messages = 1
    profile.compaction.epoch_trigger_messages = 2
    case = make_case([profile])

    async def reply(model: str, *_args: object, **_kwargs: object) -> LLMResult:
        return _result("") if model == "worker" else _result()

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("11", text="旧对话甲"))
    await case.manager.handle_group_event(_event("12", sender=43, text="旧对话乙"))
    async with asyncio.timeout(2):
        while not case.store.save_summary.await_count:
            await asyncio.sleep(0)
    session = case.manager.runtimes[1].sessions[_GROUP]
    assert session.context_generation == 1 and not session.buffer and not session.summaries
    (marker,) = case.store.save_summary.await_args.args
    assert marker.covered_until_msg_id == "12" and marker.summary_text == ""
    assert [call.args[0] for call in case.llm.chat_completion.await_args_list] == ["worker"] * 3

    await case.manager.handle_group_event(_event("13", mention=True, text="新对话"))
    audit = await case.next_audit()
    assert audit.final_reply == _REPLY
    assert any("新对话" in turn["content"] for turn in audit.context_snapshot)
    assert all("旧对话" not in turn["content"] for turn in audit.context_snapshot)


async def test_reply_split_sends_multiple_bubbles_and_quotes_only_first(make_case) -> None:
    profile = _gated_profile()
    case = make_case([profile])
    inference_started = asyncio.Event()
    release_inference = asyncio.Event()

    async def reply(model_key: str, *_args: object, **_kwargs: object) -> LLMResult:
        if model_key == "gate":
            return _gate_plan()
        inference_started.set()
        await release_inference.wait()
        return _result("第一句 || 第二句")

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("10"))
    await asyncio.wait_for(inference_started.wait(), timeout=2)
    for idx in range(2):
        await case.manager.handle_group_event(_event(f"extra-{idx}", sender=100 + idx))
    release_inference.set()
    audit = await case.next_audit()
    await case.manager.shutdown()

    assert audit.stale_action == "SEND_WITH_REPLY"
    assert audit.final_reply == "第一句\n第二句"
    assert case.sender.send_group_msg.await_args_list == [
        ((1, _GROUP, "第一句"), {"reply_to_msg_id": "10"}),
        ((1, _GROUP, "第二句"), {"reply_to_msg_id": None}),
    ]
    session = case.manager.runtimes[1].sessions[_GROUP]
    assert [m.content for m in session.buffer if m.is_bot] == ["第一句", "第二句"]
    saved_bot_msgs = [
        call.args[0].content
        for call in case.store.save_message.await_args_list
        if call.args[0].is_bot
    ]
    assert saved_bot_msgs == ["第一句", "第二句"]
    (trace,) = case.traces.list_recent(limit=1)
    dispatch = next(step for step in trace.steps if step.stage == "dispatch")
    assert dispatch.detail["sent_bubbles"] == 2
    assert dispatch.detail["message_ids"] == ["1001", "1002"]


@pytest.mark.parametrize(("poke_reply", "expected"), [("", None), ("？", "？")])
async def test_configurable_poke_reply(make_case, poke_reply: str, expected: str | None) -> None:
    profile = _profile()
    profile.poke_reply = poke_reply
    case = make_case([profile])
    await case.manager.handle_group_poke(1, _GROUP)
    if expected is None:
        case.sender.send_group_msg.assert_not_awaited()
    else:
        case.sender.send_group_msg.assert_awaited_once_with(
            1, _GROUP, expected, reply_to_msg_id=None
        )


@pytest.mark.parametrize("reset", [False, True])
async def test_async_tool_callback_keeps_group_live_and_does_not_reenter(
    make_case,
    tmp_path,
    reset,
) -> None:
    from unittest.mock import AsyncMock

    from kairos.subagent.manager import AsyncToolManager
    from kairos.subagent.types import SubAgentRunResult

    profile = _profile()
    profile.trigger_mode = "mention_only"
    profile.subagents.enabled = True
    profile.subagents.web.enabled = True
    profile.subagents.max_concurrent_web_per_group = 1
    case = make_case([profile])
    runtime = case.manager.runtimes[1]
    started = asyncio.Event()
    resolve = asyncio.Event()
    callback_done = asyncio.Event()
    waiting_job = None

    async def run(request):
        nonlocal waiting_job
        waiting_job = request.job
        assert request.workspace.root.is_dir()
        assert request.job.request_text == "促销日期"
        assert "能帮我查一下促销吗" in request.group_excerpt
        started.set()
        await resolve.wait()
        return SubAgentRunResult(
            "六月开始",
            {"sources": ["https://example.com/sale"], "caveats": "时区另计"},
        )

    actual_callback = runtime.handle_tool_completion

    async def capture(job):
        await actual_callback(job)
        callback_done.set()

    runtime.handle_tool_completion = capture
    runner = Mock(run=AsyncMock(side_effect=run))
    runtime.async_tool_manager = AsyncToolManager(
        profile.bot_id,
        profile.subagents,
        {"web": runner},
        root=tmp_path,
        trace_store=case.traces,
    )
    observed = []

    async def reply(_slot, messages, **_overrides):
        observed.append(messages)
        if "<tool_callback " in messages[-1].content:
            assert "<|tool:web:任务描述|>" not in messages[-1].content
            assert "六月开始" in messages[-1].content
            assert "https://example.com/sale" in messages[-1].content
            assert "能帮我查一下促销吗" in messages[-1].content
            assert any("群聊继续 11" in message.content for message in messages)
            return _result("查到了，六月开始。<|tool:web:不要再次发起|><|tool:draw:也不要|>")
        assert "<|tool:web:任务描述|>" in messages[-1].content
        return _result("<|tool:web:促销日期|>" if reset else "行，我查一下。 <|tool:web:促销日期|>")

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("origin", mention=True, text="能帮我查一下促销吗"))
    opening = await asyncio.wait_for(case.sends.get(), timeout=2)
    assert opening == (1, _GROUP, "我去查一下，稍等。" if reset else "行，我查一下。", None)
    await asyncio.wait_for(started.wait(), timeout=2)
    session = runtime.sessions[_GROUP]
    assert not session.pipeline_lock.locked()
    for index in range(12):
        await case.manager.handle_group_event(
            _event(f"chat-{index}", sender=100 + index, text=f"群聊继续 {index}")
        )
    # A second addressed turn proceeds while the first job waits and gets a clean busy reply.
    await case.manager.handle_group_event(_event("second", mention=True, text="还能继续查吗"))
    second = await asyncio.wait_for(case.sends.get(), timeout=2)
    assert second[2] == "这个任务现在排满了，等会儿再试吧。"
    if reset:
        await runtime.manual_reset_group_context(_GROUP)
    resolve.set()
    await asyncio.wait_for(callback_done.wait(), timeout=2)
    assert waiting_job is not None
    job_traces = {trace.event_type: trace for trace in case.traces.list_recent()}
    assert job_traces["tool_job"].outcome == "succeeded"
    if reset:
        assert len(observed) == 2 and case.sends.empty()
        assert waiting_job.status == "cancelled"
        assert job_traces["tool_callback"].outcome == "CANCELLED"
    else:
        assert len(observed) == 3
        assert case.sends.get_nowait() == (1, _GROUP, "查到了，六月开始。", "origin")
        assert session.buffer[-1].reply_to_msg_id == "origin"
        assert waiting_job.delivered_msg_id == session.buffer[-1].msg_id
        callback_trace = job_traces["tool_callback"]
        assert callback_trace.outcome == "DELIVERED"
        assert [step.stage for step in callback_trace.steps] == [
            "callback_context",
            "callback_llm",
            "callback_dispatch",
        ]
        assert callback_trace.request_context is not None
        origin_traces = [
            trace
            for trace in case.traces.list_recent()
            if trace.event_type == "message" and trace.msg_id == "origin"
        ]
        assert origin_traces
        origin_steps = {step.stage: step for step in origin_traces[0].steps}
        assert origin_steps["postprocess"].detail["async_tools"] == [
            {"name": "web", "text": "促销日期", "initiator": "user_request", "status": "admitted"}
        ]
        assert origin_steps["postprocess"].detail["submitted_jobs"][0]["job_id"] == waiting_job.id
        assert origin_steps["dispatch"].detail["submitted_jobs"][0]["job_id"] == waiting_job.id
        assert (
            job_traces["tool_job"].steps[-1].detail["origin_trace_id"] == origin_traces[0].trace_id
        )
        assert callback_trace.steps[0].detail["origin_trace_id"] == origin_traces[0].trace_id
        await runtime.handle_tool_completion(waiting_job)
        assert case.sends.empty()
    runner.run.assert_awaited_once()


async def test_draw_callback_passes_approved_artwork_to_l2_and_sends_image(
    make_case, tmp_path, monkeypatch
):
    from base64 import b64encode
    from io import BytesIO

    from PIL import Image

    from kairos.config import LLMModelConfig
    from kairos.llm.vision import prepare_images

    profile = _profile()
    profile.trigger_mode = "mention_only"
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    profile.subagents.enabled = True
    profile.subagents.draw.enabled = True
    profile.subagents.model = "draw-vision"
    generation_started = asyncio.Event()
    group_caught_up = asyncio.Event()
    receipt = asyncio.Event()
    prompts = []
    vision_config = LLMModelConfig(provider="openai", model="gpt-4o", api_key="test")
    profile.llm = {profile.chat_model_key: vision_config, "draw-vision": vision_config}

    def png(color):
        buffer = BytesIO()
        Image.new("RGB", (32, 32), color).save(buffer, format="PNG")
        return buffer.getvalue()

    drafts = [png("red"), png("blue")]

    async def sd_cpp(_transport, request):
        assert request.url.host == "127.0.0.1"
        if request.url.path == "/sdapi/v1/loras":
            return httpx.Response(200, json=[])
        if request.url.path == "/v1/models":
            return httpx.Response(200, json={"data": [{"id": "sd-cpp-local"}]})
        assert request.url.path == "/v1/images/generations"
        body = json.loads(request.content)
        draft = drafts[len(prompts)]
        prompts.append(body["prompt"])
        generation_started.set()
        await group_caught_up.wait()
        return httpx.Response(200, json={"data": [{"b64_json": b64encode(draft).decode()}]})

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", sd_cpp)
    case = make_case([profile])
    runtime = case.manager.runtimes[1]
    assert runtime.async_tool_manager.has_capacity(_GROUP, "draw")
    assert case.manager._draw_http_client.trust_env is False
    root = runtime.workspace.root

    async def send_image(*_args, **_kwargs):
        receipt.set()
        return "artwork-receipt"

    case.sender.send_group_image = AsyncMock(side_effect=send_image)

    def call(name, **arguments):
        return _result().model_copy(
            update={"tool_calls": [ToolCall(id=name, name=name, arguments=arguments)]}
        )

    async def reply(slot, messages, **_overrides):
        tail = messages[-1]
        if slot == "draw-vision":
            assert profile.persona_prompt in messages[0].content
            if not prompts:
                return call("sd_generate", prompt="雨中的小猫")
            [draft] = tail.images
            assert draft.max_edge == 1024
            assert draft.local_path.read_bytes() == drafts[len(prompts) - 1]
            vision = await prepare_images(
                case.manager._draw_http_client, vision_config, messages, asyncio.Semaphore(1)
            )
            assert vision[len(messages) - 1][0].msg_id == draft.msg_id
            assert runtime.workspace.list_files() == []
            if len(prompts) == 1:
                return call("sd_generate", prompt="雨中全身小猫，四爪完整", rationale="首稿裁脚")
            return call(
                "finalize_artwork",
                draft_path="drafts/draft_02.png",
                caption="雨中小猫",
                tags=["小猫"],
                creative_notes="雨线衬托猫的暖色。",
                review_notes="小猫数量、全身轮廓和雨景检查通过。",
            )
        if "<tool_callback " in tail.content:
            [image] = tail.images
            assert image.allowed_root == root
            assert image.local_path.read_bytes() == drafts[1]
            vision = await prepare_images(
                case.manager._draw_http_client, vision_config, messages, asyncio.Semaphore(1)
            )
            assert vision[len(messages) - 1][0].msg_id == image.msg_id
            assert "小猫数量、全身轮廓和雨景检查通过" in tail.content
            assert any("群聊继续 2" in message.content for message in messages)
            return _result("小猫来了。")
        return _result("我先画一稿。<|tool:draw:雨中的小猫|>")

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("origin", mention=True, text="画一只雨中的小猫"))
    opening = await asyncio.wait_for(case.sends.get(), timeout=2)
    assert opening[2] == "我先画一稿。"
    await asyncio.wait_for(generation_started.wait(), timeout=2)
    assert not runtime.sessions[_GROUP].pipeline_lock.locked()
    for index in range(3):
        await case.manager.handle_group_event(
            _event(f"chat-{index}", sender=100 + index, text=f"群聊继续 {index}")
        )
    group_caught_up.set()
    await asyncio.wait_for(receipt.wait(), timeout=2)
    assert prompts == ["雨中的小猫", "雨中全身小猫，四爪完整"]
    [entry] = runtime.workspace.list_files()
    artwork = runtime.workspace.resolve_path(entry.rel_path)
    case.sender.send_group_image.assert_awaited_once_with(
        1,
        _GROUP,
        artwork,
        workspace_root=root,
        caption="小猫来了。",
        reply_to_msg_id="origin",
    )
    assert runtime.sessions[_GROUP].buffer[-1].reply_to_msg_id == "origin"
    await case.manager.shutdown()
    assert case.manager._draw_http_client.is_closed


def test_draw_is_not_registered_when_workspace_is_disabled(make_case) -> None:
    profile = _profile()
    profile.subagents.enabled = True
    profile.subagents.draw.enabled = True
    assert not profile.workspace.enabled
    with capture_logs() as logs:
        case = make_case([profile])
    runtime = case.manager.runtimes[1]
    assert not runtime.async_tool_manager.has_capacity(_GROUP, "draw")
    assert any(record["event"] == "draw_workspace_required" for record in logs)
    assert case.manager._draw_http_client is None


@pytest.mark.parametrize(
    ("autonomous", "explicit_quote", "expected_quote"),
    [(False, False, None), (True, False, None), (True, True, "origin")],
)
@pytest.mark.parametrize("protocol", ["text_tags", "native_tools"])
async def test_draw_callback_auto_attaches_artwork_when_l2_omits_image_tag(
    make_case,
    tmp_path,
    autonomous,
    explicit_quote,
    expected_quote,
    protocol,
    monkeypatch,
) -> None:
    from unittest.mock import AsyncMock

    from PIL import Image

    from kairos.subagent.manager import AsyncToolManager
    from kairos.subagent.types import SubAgentRunResult

    profile = _profile()
    profile.action_protocol = protocol
    profile.memory.enabled = protocol == "native_tools"
    profile.trigger_mode = "mention_only"
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    profile.subagents.enabled = True
    profile.subagents.draw.enabled = True
    case = make_case([profile])
    note_recorded = asyncio.Event()
    schedule_note = Mock(side_effect=lambda *_: note_recorded.set())
    if case.manager.memory_worker is not None:
        monkeypatch.setattr(case.manager.memory_worker, "schedule_note", schedule_note)
    runtime = case.manager.runtimes[1]
    root = runtime.workspace.root
    artwork = root / "artworks" / "moss-1234abcd.png"
    artwork.parent.mkdir(parents=True)
    Image.new("RGB", (32, 32)).save(artwork)
    receipt = asyncio.Event()
    prepared = asyncio.Event()
    finish = asyncio.Event()
    media_id = None

    async def send_image(*_args, **_kwargs):
        receipt.set()
        return "artwork-auto"

    case.sender.send_group_image = AsyncMock(side_effect=send_image)

    async def draw(request):
        nonlocal media_id
        assert request.job.initiator == ("bot_autonomous" if autonomous else "user_request")
        assert request.job.request_text == "雨夜小猫"
        prepared.set()
        await finish.wait()
        asset = await runtime.media_service.ingest_artwork(
            profile.bot_id,
            artwork.read_bytes(),
            ".png",
            caption="雨夜小猫",
            tags=["小猫"],
            origin_source="draw_subagent",
            group_id=request.job.group_id,
            legacy_rel_path="artworks/moss-1234abcd.png",
        )
        media_id = asset.id
        return SubAgentRunResult(
            "雨夜小猫画好了", {"artwork_path": asset.rel_path, "media_asset_id": asset.id}
        )

    runner = Mock(run=AsyncMock(side_effect=draw))
    runtime.async_tool_manager = AsyncToolManager(
        profile.bot_id,
        profile.subagents,
        {"draw": runner},
        root=tmp_path,
    )

    async def reply(_slot, messages, **overrides):
        tail = messages[-1].content
        if "<tool_callback " in tail:
            assert "作品媒体 ID" in tail
            if protocol == "native_tools":
                assert "<|act:" not in tail and "<|tool:" not in tail
                if tools := overrides.get("tools"):
                    assert {tool.name for tool in tools} == {"send_media", "save_note"}
                    return _native_result(
                        "",
                        _native_call("send_media", asset_id=media_id),
                        _native_call("save_note", content="画完雨夜小猫"),
                        _native_call("draw_artwork", prompt="禁止循环", initiator="bot_autonomous"),
                    )
                assert "<tool_facts>" in tail
            else:
                assert "<|act:media:ID|>" in tail
            if autonomous:
                assert "主动想画" in tail and "请求者" not in tail and "原消息" not in tail
            else:
                assert "请求者" in tail and "原消息 origin" in tail
            return _result(
                ("<回复 #1> " if explicit_quote else "") + "画好啦，我把背景调暖了一点。"
            )
        if protocol == "native_tools":
            initiator = "bot_autonomous" if autonomous else "user_request"
            return _native_result(
                "行，我去画。", _native_call("draw_artwork", prompt="雨夜小猫", initiator=initiator)
            )
        return _result("行，我去画。<|tool:draw:" + ("self:" if autonomous else "") + "雨夜小猫|>")

    case.llm.chat_completion.side_effect = reply
    await case.manager.handle_group_event(_event("origin", mention=True, text="画张雨夜小猫"))
    await asyncio.wait_for(case.sends.get(), timeout=2)
    await asyncio.wait_for(prepared.wait(), timeout=2)
    if autonomous:
        await case.manager.handle_group_event(_event("next1", text="群友继续聊"))
        await case.manager.handle_group_event(_event("next2", text="群友又聊了一句"))
    finish.set()
    await asyncio.wait_for(receipt.wait(), timeout=2)
    case.sender.send_group_image.assert_awaited_once_with(
        1,
        _GROUP,
        artwork,
        workspace_root=root,
        caption="画好啦，我把背景调暖了一点。",
        reply_to_msg_id=expected_quote,
    )
    if protocol == "native_tools":
        await asyncio.wait_for(note_recorded.wait(), timeout=2)
        schedule_note.assert_called_once_with(profile, _GROUP, "画完雨夜小猫")
    runner.run.assert_awaited_once()


@pytest.mark.parametrize("protocol", ["text_tags", "native_tools"])
async def test_l2_media_actions_recall_and_dispatch_only_within_origin_group(
    tmp_path, make_case, protocol
) -> None:
    from io import BytesIO

    from PIL import Image

    profile = _profile()
    profile.action_protocol = protocol
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    case = make_case([profile])
    runtime = case.manager.runtimes[1]
    service = runtime.media_service
    assert service is not None
    image = BytesIO()
    Image.new("RGB", (32, 32), "green").save(image, format="PNG")
    asset = await service.ingest_artwork(
        profile.bot_id,
        image.getvalue(),
        ".png",
        caption="雨夜小猫",
        tags=["雨夜"],
        origin_source="draw_subagent",
        group_id=_GROUP,
        legacy_rel_path="artworks/moss-00112233.png",
    )
    sticker = BytesIO()
    Image.new("RGB", (32, 32), "blue").save(sticker, format="PNG")
    sticker_asset = await service.collect_group_sticker(
        profile, _GROUP, 42, sticker.getvalue(), summary="雨夜小猫表情", is_mface=True
    )
    assert asset.id is not None and sticker_asset is not None and sticker_asset.id is not None
    case.sender.send_group_image = AsyncMock(return_value="9000")
    case.llm.chat_completion.side_effect = [
        _result(f"<|act:media:{asset.id}|>"),
        _result(f"换个话题 <|act:media:{asset.id}|>"),
        _result(f"就不发啦 <|act:image:{asset.rel_path}|>"),
        _result(f"看看文字 <|act:media:{sticker_asset.id}|>"),
    ]
    if protocol == "native_tools":
        # Give the foreign group one candidate so send_media is attached there too.
        public = await service.ingest_artwork(
            profile.bot_id,
            sticker.getvalue(),
            ".png",
            caption="雨夜也能看的公开图片",
            tags=["雨夜"],
            origin_source="image_gen",
        )
        case.llm.chat_completion.side_effect = [
            _native_result("雨夜小猫。", _native_call("send_media", asset_id=asset.id)),
            _native_result("换个话题", _native_call("send_media", asset_id=asset.id)),
            _result(f"就不发啦 <|act:image:{asset.rel_path}|>"),
            _native_result("看看文字", _native_call("send_media", asset_id=sticker_asset.id)),
        ]
    for turn, group_id in enumerate([_GROUP, _GROUP + 1, _GROUP + 1, _GROUP + 1], 10):
        await case.manager.handle_group_event(
            _event(str(turn), group_id=group_id, mention=True, text="雨夜小猫")
        )
        await case.next_audit()
    case.sender.send_group_image.assert_awaited_once()
    assert case.sender.send_group_image.await_args.args[1] == _GROUP
    assert case.sender.send_group_msg.await_count == 3
    first, *foreign = [
        call.args[1][-1].content for call in case.llm.chat_completion.await_args_list
    ]
    assert f"[media:{asset.id}]" in first
    assert ("<|act:media:ID|>" in first) == (protocol == "text_tags")
    assert f"[media:{sticker_asset.id}]" in first
    assert all(f"[media:{asset.id}]" not in tail and asset.rel_path not in tail for tail in foreign)
    if protocol == "native_tools":
        assert all(f"[media:{public.id}]" in tail for tail in foreign)
        for call in case.llm.chat_completion.await_args_list:
            assert "send_media" in {tool.name for tool in call.kwargs["tools"]}
    await runtime.shutdown()
    recalled = await service.recall_for_group(
        profile.bot_id, _GROUP, [_history("new", 42, "U1:客人", "雨夜小猫")]
    )
    assert next(item.share_count for item in recalled if item.id == asset.id) == 1


async def test_sticker_collection_does_not_block_chat_or_repeat_within_cooldown(
    tmp_path, make_case, monkeypatch
) -> None:
    profile = _profile()
    profile.workspace.enabled = True
    profile.workspace.root_dir = str(tmp_path)
    profile.workspace.media.sticker_collect_enabled = True
    case = make_case([profile])
    service = case.manager.runtimes[1].media_service
    assert service is not None
    started, release = asyncio.Event(), asyncio.Event()

    async def hold(*_args, **_kwargs):
        started.set()
        await release.wait()

    collect = AsyncMock(side_effect=hold)
    monkeypatch.setattr(service, "collect_group_sticker", collect)
    case.llm.chat_completion.side_effect = [_result("第一条已收到"), _result("第二条已收到")]
    try:
        for msg_id, expected in (("10", "第一条已收到"), ("11", "第二条已收到")):
            event = _event(msg_id, mention=True)
            event.segments.append(
                MessageSegment(type="mface", data={"url": "https://gchat.qpic.cn/example"})
            )
            await case.manager.handle_group_event(event)
            await asyncio.wait_for(started.wait(), 1)
            assert (await case.next_audit()).final_reply == expected
        collect.assert_awaited_once()
    finally:
        release.set()
