import asyncio
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from runtime_config_fixture import preset_settings, runtime_config

from kairos.config import BotProfile, EmojiCatalogConfig, GateConfig
from kairos.harness.emoji_catalog import EmojiCatalogManager, load_emoji_index, parse_emoji_index
from kairos.harness.gate import ModelGate
from kairos.llm.router import CompletionDeadlines
from kairos.models import (
    ChatMessage,
    EmojiCatalogEntry,
    EmojiLikeNoticeEvent,
    GateAction,
    GateReactIntent,
    GateReactionReceipt,
    LLMResult,
    MessageImage,
    NormalizedMessage,
    ThreadSummary,
)
from kairos.protocols import EmojiCatalogStore, LLMClient

_AT = datetime(2026, 11, 27, tzinfo=UTC)


def _profile(*, fail_open: bool = False) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="bot",
        self_id=100,
        nickname="小满",
        persona_prompt="完整人设" * 300,
        gate_model_key="gate",
        reaction_model_key="reaction",
        gate=runtime_config(GateConfig, enabled=True, timeout_seconds=0.01, fail_open=fail_open),
    )


def _message(msg_id: int, content: str, **updates: bool) -> NormalizedMessage:
    return NormalizedMessage(
        bot_id="bot",
        group_id=1,
        msg_id=str(msg_id),
        last_msg_id=str(msg_id),
        sender_qq=101,
        sender_alias="U1",
        content=content,
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=updates.get("is_at_bot", False),
        is_reply_to_bot=updates.get("is_reply_to_bot", False),
        mentions_bot_name=updates.get("mentions_bot_name", False),
        created_at=_AT,
        latest_at=_AT,
    )


def _llm(content: str) -> AsyncMock:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = LLMResult(
        content=content, model="gate", latency_ms=1, prompt_tokens=None, completion_tokens=None
    )
    return llm


async def test_prepared_gate_keeps_shared_context_and_routes_the_quote_in_one_request() -> None:
    profile = _profile()
    profile.gate.first_text_timeout_seconds = 12.5
    quoted = _message(-123, "对，就是这条", is_reply_to_bot=True)
    other = _message(124, "这是另一则消息")
    prefix = [
        ChatMessage(role="system", content="Zone A\nZone B"),
        ChatMessage(
            role="user", content="Zone C", images=(MessageImage("-123", "https://img.test/1"),)
        ),
    ]
    tail = ChatMessage(role="user", content='Zone D-1 M1工作台\nZone D-2 {"is_reply_to_bot":true}')
    prepared = [*prefix, tail]
    client = _llm(
        '{"speak":true,"react_intents":[{"target_msg_id":"m-123","mood":"笑哭"},'
        '{"target_msg_id":"m124","mood":"点赞"}],"reason":"继续讨论"}'
    )
    gate = ModelGate(client)
    plan = await gate.evaluate(
        profile, [other, quoted], latest_msg=quoted, prepared_context=prepared, session_id="shared"
    )
    assert plan.speak and plan.action is GateAction.PASS
    assert [(intent.target_msg_id, intent.mood) for intent in plan.react_intents] == [
        ("-123", "笑哭"),
        ("124", "点赞"),
    ]
    client.chat_completion.assert_awaited_once_with(
        "gate",
        prepared,
        session_id="shared",
        response_format={"type": "json_object"},
        deadlines=CompletionDeadlines(0.01, 2, 12.5),
    )
    passed = client.chat_completion.await_args.args[1]
    assert all(actual is expected for actual, expected in zip(passed, prepared, strict=True))


async def test_prepared_gate_filters_out_of_group_targets_without_changing_speak() -> None:
    quoted = _message(-123, "继续", is_reply_to_bot=True)
    other_group = _message(555, "另一群消息").model_copy(update={"group_id": 7})
    client = _llm(
        '{"speak":false,"react_intents":[{"target_msg_id":"m555","mood":"赞"},'
        '{"target_msg_id":"m-123","mood":"笑哭"}],"reason":"简短回应"}'
    )
    plan = await ModelGate(client).evaluate(
        _profile(),
        [other_group, quoted],
        latest_msg=quoted,
        prepared_context=[ChatMessage(role="user", content="共享上下文")],
    )
    assert not plan.speak and plan.action is GateAction.REACT
    assert [intent.target_msg_id for intent in plan.react_intents] == ["-123"]


@pytest.mark.parametrize(
    "response",
    (
        '{"speak":"false","react_intents":[],"reason":"类型错误"}',
        '{"speak":false,"speak":true,"react_intents":[],"reason":"重复字段"}',
        (
            '{"speak":false,"react_intents":[{"target_msg_id":"1","mood":"赞"},'
            '{"target_msg_id":"2","mood":"赞"},{"target_msg_id":"3","mood":"赞"}],"reason":"意图过多"}'
        ),
    ),
)
async def test_prepared_gate_rejects_invalid_json_plans(response: str) -> None:
    plan = await ModelGate(_llm(response)).evaluate(
        _profile(fail_open=True),
        [_message(1, "你好")],
        prepared_context=[ChatMessage(role="user", content="共享上下文")],
    )
    assert plan.speak and not plan.react_intents
    assert plan.reason == "gate_fallback_open" and plan.error_type == "invalid_json"
    assert plan.error_detail


async def test_reaction_plan_maps_both_approved_targets_in_a_single_call() -> None:
    intents = [
        GateReactIntent(target_msg_id="-123", mood="笑哭"),
        GateReactIntent(target_msg_id="124", mood="赞"),
    ]
    catalog = [
        EmojiCatalogEntry(emoji_id="128514", emoji_type="2", name="😂 笑哭", verified=True),
        EmojiCatalogEntry(emoji_id="76", name="👍 赞", verified=True),
    ]
    client = _llm(
        '{"reactions":[{"target_msg_id":"m-123","emoji_id":"128514","emoji_type":"2"},'
        '{"target_msg_id":"m124","emoji_id":"76","emoji_type":"1"}]}'
    )
    selected = await ModelGate(client).select_reactions(
        _profile(), intents, {"-123", "124", "125"}, catalog
    )
    assert [
        (choice.target_msg_id, choice.emoji_id, choice.emoji_type, choice.preview)
        for choice in selected
    ] == [("-123", "128514", "2", "😂 笑哭"), ("124", "76", "1", "👍 赞")]
    client.chat_completion.assert_awaited_once()
    assert client.chat_completion.await_args.args[0] == "reaction"
    sent = json.loads(client.chat_completion.await_args.args[1][-1].content)
    assert [item["target_msg_id"] for item in sent["react_intents"]] == ["m-123", "m124"]
    assert {item["emoji_id"] for item in sent["candidate_emojis"]} == {"128514", "76"}

    client = _llm(
        '{"reactions":[{"target_msg_id":"m125","emoji_id":"76","emoji_type":"1"},'
        '{"target_msg_id":"m124","emoji_id":"76","emoji_type":"2"}]}'
    )
    assert not await ModelGate(client).select_reactions(
        _profile(), intents, {"-123", "124", "125"}, catalog
    )
    client.chat_completion.assert_awaited_once()


async def test_missing_stage_model_does_not_call_another_slot() -> None:
    profile = _profile()
    profile.gate_model_key = profile.reaction_model_key = None
    client = _llm("{}")
    gate = ModelGate(client)
    message = _message(123, "最近的发言")
    plan = await gate.evaluate(profile, [message], prepared_context=[])
    assert not plan.speak and plan.reason == "gate_model_unconfigured"
    assert not await gate.select_reactions(
        profile,
        [GateReactIntent(target_msg_id="123", mood="赞")],
        {"123"},
        [EmojiCatalogEntry(emoji_id="76", name="赞", verified=True)],
    )
    client.chat_completion.assert_not_awaited()


async def test_group_whitelist_learns_human_usage_and_ranks_feedback(tmp_path: Path) -> None:
    config = runtime_config(EmojiCatalogConfig, qface_index_path=str(tmp_path / "missing.json"))
    catalog = EmojiCatalogManager("bot", config)
    core = catalog.group_whitelist(1)
    assert len(core) == 14 and all(entry.alias and entry.caption and entry.avoid for entry in core)
    hug = catalog.resolve_reaction_token(1, "抱抱")
    assert hug is not None and hug.emoji_id == "49"
    assert (
        catalog.resolve_reaction_token(1, "49") == catalog.resolve_reaction_token(1, "拥抱") == hug
    )

    for emoji_id, count in (("53", 3), ("285", 2), ("63", 2), ("444", 5), ("14", 5), ("39", 5)):
        for index in range(count):
            notice = EmojiLikeNoticeEvent(
                self_id=100,
                group_id=1,
                message_id=str(index),
                user_qq=101,
                emoji_id=emoji_id,
                emoji_type="1",
                is_add=True,
            )
            await catalog.observe_group_reaction(1, notice, bot_reacted_targets={("0", "285", "1")})
    await catalog.record_reaction_feedback(1, "63", "1", positive=False)
    await catalog.record_reaction_feedback(1, "63", "1", positive=False)
    for count in range(3):
        await catalog.record_bot_reaction(1, "20", "1")
    learned = [entry.emoji_id for entry in catalog.group_whitelist(1) if entry not in core]
    assert learned == ["285", "53"]
    assert catalog.group_whitelist(2) == core
    assert "285" not in {
        entry.emoji_id for entry in catalog.group_whitelist(1, excluded_keys={("285", "1")})
    }
    await catalog.record_result("285", "1", success=False)
    await catalog.record_result("285", "1", success=False)
    assert "285" not in {entry.emoji_id for entry in catalog.group_whitelist(1)}


@pytest.mark.parametrize("mapped", [False, True])
async def test_catalog_excludes_removed_faces_and_learns_verified_notices(
    tmp_path: Path, mapped: bool
) -> None:
    removed = {"emojiId": "76", "describe": "/赞", "removed": True}
    usable = {"emojiId": "402", "describe": "/新表情", "emojiType": 0}
    unicode_face = {"emojiId": "〽", "qcid": 12349, "describe": "/股票", "emojiType": 0}
    payload = {
        "emojis": (
            {"76": removed, "402": usable, "〽": unicode_face}
            if mapped
            else [removed, usable, unicode_face]
        )
    }
    indexed = parse_emoji_index(payload)
    assert [(entry.emoji_id, entry.emoji_type, entry.name) for entry in indexed.entries] == [
        ("402", "1", "新表情"),
        ("12349", "2", "股票"),
    ]
    path = tmp_path / "qface.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    config = runtime_config(EmojiCatalogConfig, qface_index_path=str(path))
    store = AsyncMock(spec=EmojiCatalogStore)
    store.load_emoji_catalog.return_value = [
        EmojiCatalogEntry(emoji_id="76", name="历史点赞", verified=True)
    ]
    catalog = EmojiCatalogManager("bot", config, store)
    await catalog.initialize()

    def available(when: datetime = _AT) -> dict[str, EmojiCatalogEntry]:
        return {entry.emoji_id: entry for entry in catalog.candidates(now=when)}

    cold = available()
    assert len(cold) == config.inject_limit
    assert len({entry.mood for entry in cold.values()}) >= 5
    assert "76" not in cold and "402" not in cold
    notice = EmojiLikeNoticeEvent(
        self_id=100,
        group_id=1,
        message_id="-123",
        user_qq=101,
        emoji_id="402",
        is_add=True,
    )
    await catalog.observe(notice.model_copy(update={"user_qq": 100}), now=_AT)
    await catalog.observe(notice.model_copy(update={"is_add": False}), now=_AT)
    await catalog.observe(notice.model_copy(update={"emoji_id": "76"}), now=_AT)
    store.save_emoji_catalog_entry.assert_not_awaited()
    await catalog.observe(notice, now=_AT)
    assert available()["402"].verified and available()["402"].name == "新表情"

    order = tuple(available())
    await catalog.record_result("402", "1", success=True, now=_AT + timedelta(minutes=1))
    assert tuple(available(_AT + timedelta(minutes=1))) == order
    await catalog.record_result("402", "1", success=False, now=_AT + timedelta(minutes=2))
    assert available(_AT + timedelta(minutes=2))["402"].consecutive_failures == 1
    rejected_at = _AT + timedelta(minutes=3)
    await catalog.record_result("402", "1", success=False, now=rejected_at)
    assert "402" not in available(rejected_at)

    stored = store.save_emoji_catalog_entry.await_args.args[1]
    assert stored.cooldown_until == rejected_at + timedelta(days=7)
    store.load_emoji_catalog.return_value = [stored]
    catalog = EmojiCatalogManager("bot", config, store)
    await catalog.initialize()
    assert "402" not in available(stored.cooldown_until - timedelta(seconds=1))
    assert "402" in available(stored.cooldown_until)


def test_sync_catalog_merges_local_faces_without_restoring_removed_qface_ids(
    tmp_path: Path,
) -> None:
    script = Path(__file__).resolve().parents[2] / "scripts/sync_qq_emojis.py"
    qface, napcat, output = (
        tmp_path / "qface.json",
        tmp_path / "face_config.json",
        tmp_path / "catalog.json",
    )
    qface.write_text(
        json.dumps(
            {
                "emojis": [
                    {"emojiId": "76", "removed": True},
                    {"emojiId": "400", "describe": "/上游表情"},
                ]
            }
        ),
        encoding="utf-8",
    )
    napcat.write_text(
        json.dumps(
            {"sysface": [{"QSid": "76", "QDes": "旧表情"}, {"QSid": "401", "QDes": "本机表情"}]}
        ),
        encoding="utf-8",
    )

    subprocess.run(
        [
            sys.executable,
            str(script),
            "--output",
            str(output),
            "--qface-index",
            str(qface),
            "--napcat",
            str(napcat),
        ],
        check=True,
        capture_output=True,
    )
    napcat.write_text(
        json.dumps({"sysface": [{"QSid": "402", "QDes": "新增本机表情"}]}), encoding="utf-8"
    )
    settings = preset_settings()
    settings["l1c"]["catalog"]["qface_index_path"] = str(output)
    slots = {
        stage["model"]
        for stage in settings.values()
        if isinstance(stage, dict) and stage.get("model")
    }
    config = tmp_path / "config" / "global.yaml"
    config.parent.mkdir()
    config.write_text(
        json.dumps(
            {
                "postgres": {"dsn": "postgresql://fixture"},
                "llm_models": {
                    slot: {"provider": "openai", "model": "test", "api_key": "test"}
                    for slot in slots
                },
                "bot": {"preset": "anya", "self_id": 1, "anya": settings},
            }
        ),
        encoding="utf-8",
    )
    subprocess.run(
        [
            sys.executable,
            str(script),
            "--offline",
            "--napcat",
            str(napcat),
        ],
        cwd=tmp_path,
        check=True,
        capture_output=True,
    )
    cached = load_emoji_index(output)
    assert [(entry.emoji_id, entry.source) for entry in cached.entries] == [
        ("400", "qface"),
        ("401", "napcat"),
        ("402", "napcat"),
    ]
    assert cached.removed == {("76", "1")}


@pytest.mark.parametrize(
    ("response", "action", "target", "emoji", "reason"),
    [
        (
            '{"action":"pass","candidate_target":"m123","reason":"接着聊"}',
            GateAction.PASS,
            "123",
            None,
            "接着聊",
        ),
        ('{"action":"silent"}', GateAction.SILENT, None, None, ""),
        (
            '门控结果\n```json\n{"action":"REACT","candidate_target":"m-123","emoji_id":76}\n```\n完毕',
            GateAction.REACT,
            "-123",
            "76",
            "",
        ),
        (
            '{"action":"react","emoji_id":""}',
            GateAction.SILENT,
            None,
            None,
            "gate_invalid_reaction",
        ),
    ],
)
async def test_gate_parses_actions_and_requests_small_json(
    response: str, action: GateAction, target: str | None, emoji: str | None, reason: str
) -> None:
    llm = _llm(response)
    decision = await ModelGate(llm).evaluate(_profile(), [_message(123, "你好")])
    assert (decision.action, decision.candidate_target, decision.emoji_id, decision.reason) == (
        action,
        target,
        emoji,
        reason,
    )
    assert decision.latency_ms >= 0
    assert llm.chat_completion.await_args.args[0] == "gate"
    assert llm.chat_completion.await_args.kwargs == {
        "session_id": "bot:1:gate",
        "response_format": {"type": "json_object"},
    }


@pytest.mark.parametrize("fail_open", [False, True])
@pytest.mark.parametrize("failure", ["timeout", "request", "parse"])
async def test_gate_failures_use_configured_fallback(fail_open: bool, failure: str) -> None:
    llm = _llm("前缀 {无法解析}")

    async def wait_forever(*_args: object, **_kwargs: object) -> None:
        await asyncio.Future()

    if failure == "timeout":
        llm.chat_completion.side_effect = wait_forever
    elif failure == "request":
        llm.chat_completion.side_effect = OSError("request failed")
    result = await ModelGate(llm).evaluate(_profile(fail_open=fail_open), [_message(1, "聊天")])
    assert result.action is (GateAction.PASS if fail_open else GateAction.SILENT)
    assert result.reason == ("gate_fallback_open" if fail_open else "gate_fallback_closed")


@pytest.mark.parametrize("flag", ["is_at_bot", "is_reply_to_bot", "mentions_bot_name"])
async def test_direct_address_does_not_call_gate_model(flag: str) -> None:
    llm = _llm('{"action":"silent"}')
    message = _message(123, "在吗", **{flag: True})
    decision = await ModelGate(llm).evaluate(_profile(), [], latest_msg=message)
    assert decision.action is GateAction.PASS
    assert decision.candidate_target == "123"
    llm.chat_completion.assert_not_awaited()


@pytest.mark.parametrize("missing_key", [False, True])
async def test_disabled_gate_returns_pass_without_llm(missing_key: bool) -> None:
    llm = _llm('{"action":"silent"}')
    profile = _profile()
    if missing_key:
        profile.gate_model_key = None
    else:
        profile.gate.enabled = False
    decision = await ModelGate(llm).evaluate(profile, [])
    assert decision.action is GateAction.PASS and decision.reason == "gate_disabled"
    llm.chat_completion.assert_not_awaited()


async def test_gate_sends_recent_messages_shared_persona_and_threads() -> None:
    profile = _profile()
    profile.gate.recent_messages_limit = 2
    messages = [_message(1, "旧消息"), _message(2, "新话题"), _message(3, "拉面" * 2000)]
    thread = ThreadSummary(
        thread_id="2",
        root_msg_id="2",
        latest_msg_id="3",
        message_count=2,
        participants=["U1"],
        heat=2,
        last_active_at=_AT,
    )
    llm = _llm('{"action":"pass"}')
    await ModelGate(llm).evaluate(profile, messages, [thread])
    system, user = llm.chat_completion.await_args.args[1]
    assert profile.persona_prompt in system.content
    assert "新话题" in user.content and "m3(2)" in user.content
    assert "旧消息" not in user.content and len(user.content) < 250


async def test_gate_includes_only_a_compact_catalog_and_parses_tool_requests() -> None:
    profile = _profile()
    llm = _llm('{"action":"pass","need_tools":["status","notes","status",4," "]}')
    gate = ModelGate(llm)
    messages = [_message(123, "查看状态。")]

    unassisted = await gate.evaluate(profile, messages)
    unassisted_prompt = llm.chat_completion.await_args.args[1][0].content
    assisted = await gate.evaluate(profile, messages, tool_catalog="status: 查询当前状态")
    assisted_prompt = llm.chat_completion.await_args.args[1][0].content

    assert unassisted.need_tools == []
    assert "need_tools" not in unassisted_prompt and "可用工具" not in unassisted_prompt
    assert assisted.need_tools == ["status", "notes"]
    assert assisted_prompt.startswith(unassisted_prompt)
    assert "status: 查询当前状态" in assisted_prompt
    assert "need_tools" in assisted_prompt
    assert "tools" not in llm.chat_completion.await_args.kwargs


@pytest.mark.parametrize(
    ("response", "need_tools"),
    [
        ('{"action":"pass","need_tools":["status"]}', ["status"]),
        ('{"action":"silent","need_tools":["status"]}', []),
        ('{"action":"react","candidate_target":"m123","emoji_id":"76"}', []),
        ("invalid", []),
    ],
)
async def test_direct_address_with_catalog_can_route_tools_and_still_pass(
    response: str, need_tools: list[str]
) -> None:
    llm = _llm(response)
    gate = ModelGate(llm)
    message = _message(123, "查一下状态。", is_at_bot=True)
    decision = await gate.evaluate(
        _profile(), [message], latest_msg=message, tool_catalog="status: 查询状态"
    )

    llm.chat_completion.assert_awaited_once()
    assert "直接提问" in llm.chat_completion.await_args.args[1][0].content
    assert (decision.action, decision.reason, decision.candidate_target) == (
        GateAction.PASS,
        "direct_address",
        message.last_msg_id,
    )
    assert decision.need_tools == need_tools


async def test_gate_counts_effective_actions_tool_requests_and_fallbacks_per_bot() -> None:
    llm = _llm('{"action":"need_tools","need_tools":["status"]}')
    gate = ModelGate(llm)
    profile = _profile()
    ambient = [_message(123, "查查状态。")]

    tool_request = await gate.evaluate(profile, ambient, tool_catalog="status: 当前状态")
    assert tool_request.action is GateAction.PASS and tool_request.need_tools == ["status"]
    rejected_without_catalog = await gate.evaluate(profile, ambient)
    assert rejected_without_catalog.reason == "gate_fallback_closed"

    llm.chat_completion.return_value.content = '{"action":"react","emoji_id":"76"}'
    await gate.evaluate(profile, ambient)
    await gate.evaluate(profile, [_message(124, "小满在吗", mentions_bot_name=True)])
    await gate.evaluate(profile.model_copy(update={"bot_id": "other"}), ambient)

    assert gate.stats(profile.bot_id) == {
        "pass_count": 2,
        "silent_count": 1,
        "react_count": 1,
        "fallback_count": 1,
        "direct_address_count": 1,
        "need_tools_count": 1,
    }
    assert gate.stats("other")["react_count"] == 1
    assert gate.stats("other")["pass_count"] == 0


async def test_preset_gate_receives_configured_criteria_recent_context_and_reaction_receipts() -> (
    None
):
    profile = _profile()
    profile.gate.decision_prompt = "明确回应我之前的话就放行。"
    profile.gate.recent_messages_limit = 1
    llm = _llm('{"action":"pass","reason":"对方在回应我"}')
    latest = _message(123, '"请继续解释"', is_reply_to_bot=True)
    receipt = GateReactionReceipt(
        round=1,
        status="sent",
        target_msg_id="122",
        emoji_id="76",
        preview="👍 赞",
        summary="已点赞",
    )
    decision = await ModelGate(llm).decide(
        profile,
        [_message(122, "更早的消息"), latest],
        latest_msg=latest,
        reactions=[receipt],
        remaining_reactions=1,
        session_id="ses_gate_fixture:gate",
    )
    assert decision.action is GateAction.PASS and decision.error_type is None
    key, prompt = llm.chat_completion.await_args.args
    assert key == "gate"
    assert profile.gate.decision_prompt in prompt[0].content
    assert "本轮剩余反馈次数为 1" in prompt[0].content
    context = json.loads(prompt[1].content)
    assert context["recent_messages"] == [context["trigger_message"]]
    assert context["trigger_message"]["is_reply_to_bot"] is True
    assert context["trigger_message"]["text"] == '"请继续解释"'
    assert context["reaction_receipts"] == [receipt.model_dump(exclude_none=True)]
    assert llm.chat_completion.await_args.kwargs == {
        "session_id": "ses_gate_fixture:gate",
        "response_format": {"type": "json_object"},
    }


@pytest.mark.parametrize(
    "output",
    [
        '{"action":"pass"}',
        '{"action":"pass","reason":7}',
        '{"action":"pass","reason":"  "}',
        '{"action":"pass","reason":"有关","emoji_id":"76"}',
        '{"action":"react","action":"silent","reason":"无关"}',
        'prefix {"action":"silent","reason":"无关"}',
        '{"action":"silent","reason":"无关"}\n{"action":"pass","reason":"有关"}',
    ],
)
async def test_preset_gate_rejects_invalid_json_shape_without_dispatching(output: str) -> None:
    gate = ModelGate(_llm(output))
    latest = _message(123, "聊天")
    decision = await gate.decide(
        _profile(), [latest], latest_msg=latest, reactions=[], remaining_reactions=3
    )
    assert decision.action is GateAction.SILENT
    assert decision.reason == "gate_fallback_closed"
    assert decision.error_type == "invalid_json"
    assert gate.stats("bot")["fallback_count"] == 1


@pytest.mark.parametrize(
    ("error", "error_type"), [(TimeoutError(), "timeout"), (OSError(), "provider_error")]
)
async def test_preset_gate_uses_fail_open_on_request_failures(
    error: Exception, error_type: str
) -> None:
    llm = _llm("")
    llm.chat_completion.side_effect = error
    latest = _message(123, "聊天")
    decision = await ModelGate(llm).decide(
        _profile(fail_open=True), [latest], latest_msg=latest, reactions=[], remaining_reactions=3
    )
    assert decision.action is GateAction.PASS
    assert decision.reason == "gate_fallback_open" and decision.error_type == error_type


async def test_preset_gate_rejects_reaction_after_turn_budget() -> None:
    llm = _llm('{"action":"react","reason":"适合点赞"}')
    latest = _message(123, "聊天")
    decision = await ModelGate(llm).decide(
        _profile(), [latest], latest_msg=latest, reactions=[], remaining_reactions=0
    )
    assert decision.action is GateAction.SILENT and decision.error_type == "invalid_json"
    assert "action 必须选 pass 或 silent" in llm.chat_completion.await_args.args[1][0].content


@pytest.mark.parametrize("target", ["123", "m123"])
async def test_reaction_model_selects_allowed_message_and_emoji_and_returns_preview(
    target: str,
) -> None:
    profile = _profile()
    profile.reaction_model_key = "emoji"
    latest = _message(123, "旅行照片很好看")
    llm = _llm(json.dumps({"target_msg_id": target, "emoji_id": "76"}))
    gate = ModelGate(llm)
    selected = await gate.select_reaction(
        profile,
        [latest],
        latest_msg=latest,
        reason="点赞即可",
        targets=["123"],
        reactions=[],
        session_id="ses_gate_fixture:reaction",
    )
    assert selected is not None
    assert (selected.target_msg_id, selected.emoji_id, selected.preview) == ("123", "76", "👍 赞")
    key, prompt = llm.chat_completion.await_args.args
    assert key == "emoji"
    context = json.loads(prompt[1].content)
    assert context["candidate_message_ids"] == ["m123"]
    assert context["candidate_emojis"]["76"] == "👍 赞"
    assert context["gate_reason"] == "点赞即可"
    assert llm.chat_completion.await_args.kwargs == {
        "session_id": "ses_gate_fixture:reaction",
        "response_format": {"type": "json_object"},
    }


@pytest.mark.parametrize(
    "output",
    [
        '{"target_msg_id":"m999","emoji_id":"76"}',
        '{"target_msg_id":"123","emoji_id":"999"}',
        '{"target_msg_id":"123","emoji_id":76}',
        '{"target_msg_id":"123","emoji_id":"76","action":"send"}',
    ],
)
async def test_reaction_model_rejects_unknown_targets_emoji_and_bad_json_shape(output: str) -> None:
    llm = _llm(output)
    latest = _message(123, "聊天")
    selected = await ModelGate(llm).select_reaction(
        _profile(), [latest], latest_msg=latest, reason="反馈", targets=["123"], reactions=[]
    )
    assert selected is None
    assert llm.chat_completion.await_args.args[0] == "reaction"
