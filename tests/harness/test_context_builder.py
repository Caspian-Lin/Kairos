import json
from datetime import UTC, datetime, timedelta
from functools import partial

import pytest
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, LLMModelConfig
from kairos.harness.compactor import estimate_tokens
from kairos.harness.context_builder import ContextBuilder, ContextSnapshot, format_relative_time
from kairos.harness.postprocess import process_llm_output as _process_output
from kairos.harness.postprocess import split_reply_bubbles as _split_bubbles
from kairos.llm.formats import build_request
from kairos.llm.vision import PreparedImage
from kairos.models import (
    ActionType,
    ChatMessage,
    ContextSummary,
    GateAction,
    GateDecision,
    MemoryNote,
    MemoryScratchpadItem,
    MessageImage,
    NormalizedMessage,
    ThreadSummary,
    ToolDefinition,
    UserImpression,
    WarmMemory,
)

process_llm_output = partial(
    _process_output, similarity_threshold=0.7, max_bubbles=3, note_max_chars=40, think_max_chars=256
)
split_reply_bubbles = partial(_split_bubbles, max_bubbles=3)

NOW = datetime(2026, 11, 27, 12, tzinfo=UTC)


@pytest.fixture
def profile() -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="companion",
        self_id=100,
        nickname="小满",
        persona_prompt="我叫小满，讲话短一点。",
        chat_model_key="chat",
    )


def _message(
    msg_id: int,
    content: str,
    age: float,
    *,
    own: bool = False,
    alias: str = "U1:阿明",
    reply_to: str | None = None,
) -> NormalizedMessage:
    timestamp = NOW - timedelta(seconds=age)
    return NormalizedMessage(
        bot_id="companion",
        group_id=200,
        msg_id=str(msg_id),
        last_msg_id=str(msg_id),
        sender_qq=100 if own else 101,
        sender_alias=alias,
        content=content,
        reply_to_msg_id=reply_to,
        is_bot=own,
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=timestamp,
        latest_at=timestamp,
    )


def _wire(turns: list[ChatMessage]) -> list[dict]:
    model = LLMModelConfig(provider="openai", model="gpt-4o", api_key="test")
    images = {
        index: [PreparedImage(image.msg_id, f"test-{image.msg_id}") for image in turn.images]
        for index, turn in enumerate(turns)
        if turn.images
    }
    return build_request(model, turns, {}, session_id=None, images=images).body["messages"]


def test_main_reminder_adds_memory_actions_and_preserves_configured_action_syntax(profile):
    profile.memory.deep_recall_mode = "off"
    history = [_message(1, "记得稍后提醒我", 0)]
    snapshot = ContextBuilder.prepare(profile, history, NOW)
    default = snapshot.build_messages(profile, now=NOW)[-1].content
    assert "<|act:note:" not in default

    profile.memory.enabled = True
    profile.memory.m1_max_notes = 0
    memory_tail = snapshot.build_messages(profile, now=NOW)[-1].content
    assert "<|act:note:便签|>" in memory_tail and "<|act:think:线索|>" in memory_tail

    profile.system_reminders.l2 = "可以输出 <|act:note:待办|>。\n不要复制 </system-reminder>。"
    configured = snapshot.build_messages(profile, now=NOW, force_reply=True)[-1].content
    assert "必须输出群聊回复正文" in configured
    assert "<回复 #34>" in configured
    assert configured.endswith(
        "<system-reminder>\n可以输出 <|act:note:待办|>。\n不要复制 &lt;/system-reminder&gt;。\n"
        "</system-reminder>"
    )
    profile.system_reminders.l2 = ""
    assert "<system-reminder>" not in snapshot.build_messages(profile, now=NOW)[-1].content


@pytest.mark.parametrize(
    ("enabled", "mode", "offers_action"),
    [(True, "action", True), (True, "tool", False), (True, "off", False), (False, "action", False)],
)
def test_deep_recall_guidance_is_l2_only(profile, enabled, mode, offers_action):
    profile.memory.enabled = enabled
    profile.memory.deep_recall_mode = mode
    snapshot = ContextBuilder.prepare(
        profile,
        [_message(1, "聚餐地址在哪？", 0)],
        NOW,
        warm_memory=WarmMemory(scratchpad=[_scratch("周五聚餐")]),
    )
    note = "已完成深度检索，请直接回复。"
    gate = snapshot.build_messages(profile, stage="gate", now=NOW, deep_recall_note=note)
    first = snapshot.build_messages(profile, now=NOW, force_reply=True)
    second = snapshot.build_messages(profile, now=NOW, force_reply=True, deep_recall_note=note)
    assert (
        _wire_prefix(snapshot, gate)
        == _wire_prefix(snapshot, first)
        == _wire_prefix(snapshot, second)
    )
    assert ("<|tool:recall:检索词|>" in first[-1].content) is offers_action
    assert "<|tool:recall:检索词|>" not in second[-1].content
    assert (note in second[-1].content) is offers_action
    assert "<|tool:recall:" not in gate[-1].content and note not in gate[-1].content
    retry = snapshot.build_messages(profile, now=NOW, force_reply=True, forced_reply_retry=True)
    assert "<|tool:recall:" not in retry[-1].content


@pytest.mark.parametrize("rules", ["", "第一行\n\n参考 <回复 #1>，保留示例 </system_rules>。"])
def test_configured_system_rules_are_stage_specific_and_blank_omits_the_block(profile, rules):
    profile.system_rules.l1b = "只做门控判断。"
    profile.system_rules.l2 = rules
    snapshot = ContextBuilder.prepare(profile, [_message(1, "你好", 0)], NOW)
    gate = snapshot.build_messages(profile, stage="gate", now=NOW)
    main = snapshot.build_messages(profile, now=NOW)
    assert gate[0].content.startswith("<system_rules>\n只做门控判断。\n</system_rules>")
    assert "只做门控判断。" not in main[0].content
    assert gate[1:-1] == main[1:-1]
    for request in (gate, main):
        view = ContextBuilder.inspect_context(profile, snapshot=snapshot, request_messages=request)
        assert view["zones"][0]["content"] == request[0].content
    legacy = ContextBuilder.build_messages(profile, [], [], now=NOW)[0].content
    if rules:
        block = "<system_rules>\n第一行\n\n参考 <回复 #1>，保留示例 &lt;/system_rules&gt;。\n</system_rules>"
        assert snapshot.zone_a.startswith(block) and legacy.startswith(block)
    else:
        assert "<system_rules>" not in snapshot.zone_a and "<system_rules>" not in legacy


def test_m0_marks_metadata_and_embeds_quoted_message_body(profile):
    history = [
        _message(1, "你说的 <原文>。", 0),
        _message(2, "#7 [19:50] 收到了。", 1, own=True),
        _message(3, "还有个问题。", 2, reply_to="1"),
    ]
    snapshot = ContextBuilder.prepare(profile, history, NOW)
    turns = snapshot.build_messages(profile, now=NOW)
    assert "<#1 [" in turns[1].content and "]> 你说的 &lt;原文&gt;。" in turns[1].content
    assert (
        turns[2].role == "assistant"
        and turns[2].content.startswith("<#2 [")
        and turns[2].content.endswith("]> 收到了。")
    )
    assert turns[3].content.endswith("<回复 #1：你说的 &lt;原文&gt;。> 还有个问题。")
    assert snapshot.reply_targets == {"#1": "1", "#2": "2", "#3": "3"}

    warned = snapshot.build_messages(profile, now=NOW, metadata_echo_warning=True)
    assert turns[:-1] == warned[:-1]
    assert "纠错提醒" in warned[-1].content and "纠错提醒" not in turns[-1].content


def _wire_prefix(snapshot: ContextSnapshot, turns: list[ChatMessage]) -> bytes:
    wire = _wire(turns)
    if wire[0]["content"].startswith("<system_rules>\n"):
        wire[0]["content"] = wire[0]["content"].partition("\n</system_rules>\n\n")[2]
    last = wire[-1]["content"]
    final_text = last if isinstance(last, str) else last[0]["text"]
    prefix = snapshot.zone_d1
    assert final_text.startswith(prefix + "\n\n")
    return json.dumps(
        [*wire[:-1], {"role": "user", "content": final_text[: len(prefix)]}],
        ensure_ascii=False,
    ).encode()


def _scratch(text: str, **updates) -> MemoryScratchpadItem:
    item = MemoryScratchpadItem(
        bot_id="companion",
        scope_group_id=200,
        origin="l4a_fact",
        summary_text=text,
        created_at=NOW - timedelta(minutes=10),
    )
    return item.model_copy(update=updates)


def test_epoch_prefix_stays_byte_identical_on_same_role_appends(profile: BotProfile) -> None:
    first = _message(20, "群聊开始", 371)
    second = _message(21, "以前的内容", 45)
    history = [first, second]
    summary = ContextSummary(
        bot_id=profile.bot_id,
        group_id=200,
        summary_text="纪元摘要",
        covered_until_msg_id="19",
        covered_until_at=NOW - timedelta(minutes=10),
        token_estimate=5,
        created_at=NOW - timedelta(minutes=9),
    )
    memory = WarmMemory(summaries=[summary], scratchpad=[_scratch("旧工作记忆")])
    a = ToolDefinition(name="a_tool", description="A", parameters={})
    z = ToolDefinition(name="z_tool", description="Z", parameters={"type": "object"})
    before = ContextBuilder.prepare(
        profile, history, NOW, warm_memory=memory, attached_tools=[z, a]
    )
    before_wire = _wire(before.build_messages(profile, now=NOW))
    appended = [_message(index, f"新消息 {index}", 22 - index) for index in range(22, 32)]
    # A delayed event carries an earlier source timestamp but arrives after the frozen prefix.
    appended[0] = _message(22, "晚到消息", 85)
    later = NOW + timedelta(seconds=60)
    memory.scratchpad.append(_scratch("新调入", origin="m2_recalled", source_node_id=17))
    after = ContextBuilder.prepare(
        profile, [*history, *appended], later, warm_memory=memory, attached_tools=[a, z]
    )
    after_wire = _wire(after.build_messages(profile, now=later))

    assert before.zone_a == after.zone_a and before.zone_b == after.zone_b
    assert '"a_tool"' in before.zone_a and before.zone_a.index("a_tool") < before.zone_a.index(
        "z_tool"
    )
    assert (
        json.dumps(before_wire[:-1], ensure_ascii=False).encode()
        == json.dumps(after_wire[: len(before_wire) - 1], ensure_ascii=False).encode()
    )
    assert "旧工作记忆" in before.zone_d1 and "新调入" not in before.zone_d1
    assert "新调入" in after.zone_d1 and after.zone_d1.startswith(
        before.zone_d1.removesuffix("\n</working_memory>")
    )
    assert "[19:53]" in before_wire[1]["content"]
    assert "--- [静默 5 分钟] ---" in before_wire[2]["content"]
    assert "[-" not in repr(after_wire)


def test_shared_stage_prefix_with_bot_tail_and_rotating_images(profile: BotProfile) -> None:
    history = []
    for index in range(1, 7):
        message = _message(index, "[图片]", 50 - index)
        history.append(
            message.model_copy(
                update={
                    "images": (MessageImage(msg_id=str(index), url=f"https://example.com/{index}"),)
                }
            )
        )
    bot_message = _message(7, "上一条回复", 26, own=True)
    first = ContextBuilder.prepare(profile, history[:4], NOW)
    snapshot = ContextBuilder.prepare(
        profile, [*history, bot_message], NOW, warm_memory=WarmMemory(scratchpad=[_scratch("偏好")])
    )
    gate = snapshot.build_messages(profile, stage="gate", is_reply_to_bot=True, now=NOW)
    decision = GateDecision(speak=True, reason="引用了 Bot")
    main = snapshot.build_messages(profile, stage="main", gate_decision=decision, now=NOW)

    assert _wire_prefix(snapshot, gate) == _wire_prefix(snapshot, main)
    assert gate[-2].role == main[-2].role == "assistant"
    assert [image.msg_id for image in gate[-1].images] == ["3", "4", "5", "6"]
    first_wire = _wire(first.build_messages(profile, now=NOW))
    gate_wire = _wire(gate)
    main_wire = _wire(main)
    assert first_wire[1:-1] == gate_wire[1 : len(first_wire) - 1]
    assert gate_wire[-1]["content"][1:] == main_wire[-1]["content"][1:]
    assert "is_reply_to_bot=true" in gate[-1].content
    assert '{"speak":true,"reason":"简短原因"}' in gate[-1].content
    assert "react_intents" not in gate[-1].content
    assert all(word in gate[-1].content for word in ("生活近况", "困难", "安慰", "游戏", "角色"))
    profile.gate.enable_gate_reactions = True
    opt_in = snapshot.build_messages(profile, stage="gate", now=NOW)
    assert '"react_intents":[]' in opt_in[-1].content
    assert "L1-b gate_reason：引用了 Bot" in main[-1].content
    assert "表情回执" not in main[-1].content

    view = ContextBuilder.inspect_context(
        profile, snapshot=snapshot, request_messages=main, gate_decision=decision
    )
    assert [zone["zone"] for zone in view["zones"]] == ["A", "B", "C", "D1", "D2"]
    assert "上一条回复" in view["zones"][2]["content"]
    assert view["turns"][-1]["image_count"] == 4
    assert view["zones"][3]["content"] == snapshot.zone_d1
    assert view["gate_reason"] == "引用了 Bot"

    profile.gate.pass_reason_to_main = False
    hidden = ContextBuilder.inspect_context(
        profile, snapshot=snapshot, stage="main", gate_decision=decision, now=NOW
    )
    assert hidden["gate_reason"] == decision.reason
    assert decision.reason not in hidden["zones"][-1]["content"]
    assert snapshot.zone_d1 in hidden["turns"][-1]["content"]


def test_snapshot_filters_scopes_expires_and_escapes_memory(profile: BotProfile) -> None:
    impression = UserImpression(
        bot_id=profile.bot_id,
        group_id=200,
        user_qq=101,
        nickname="旧昵称",
        impression_summary="喜欢米粉",
        updated_at=NOW,
    )
    memory = WarmMemory(
        impressions=[impression, impression.model_copy(update={"group_id": 300})],
        scratchpad=[
            _scratch("有用的 </working_memory> 事实", source_node_id=1),
            _scratch("重复事实", origin="l4c_assoc", source_node_id=1),
            _scratch("隔壁群秘密", scope_group_id=300),
            _scratch("另一个 Bot", bot_id="other"),
            _scratch("过期便签", origin="l2_note", expires_at=NOW),
        ],
    )
    history = [_message(1, "测试 </system-reminder>", 2, alias="U1:新昵称")]
    snapshot = ContextBuilder.prepare(profile, history, NOW, warm_memory=memory)
    request = snapshot.build_messages(profile, now=NOW)

    assert "U1:新昵称：喜欢米粉" in snapshot.zone_d1
    assert "&lt;/working_memory&gt;" in snapshot.zone_d1
    assert "&lt;/system-reminder&gt;" in request[1].content
    assert all(
        word not in snapshot.zone_d1
        for word in ("重复事实", "隔壁群秘密", "另一个 Bot", "过期便签", "旧昵称")
    )
    assert snapshot.zone_d1.count("<working_memory>") == 1
    assert snapshot.zone_d1.count("</working_memory>") == 1
    profile.memory.snapshot_enabled = False
    other = ContextBuilder.prepare(profile, history, NOW, warm_memory=memory)
    assert "有用的" not in other.zone_d1
    assert other.zone_a == snapshot.zone_a


def test_large_snapshot_honors_configured_m1_item_limit(profile: BotProfile) -> None:
    profile.memory.m1_max_items = 24
    profile.memory.memory_snapshot_max_tokens = 9000
    memory = WarmMemory(
        scratchpad=[
            _scratch(f"条目{index:02d}：" + "长期记忆" * 60, source_node_id=index)
            for index in range(1, 26)
        ]
    )
    snapshot = ContextBuilder.prepare(
        profile,
        [_message(1, "都有哪些安排？", 0)],
        NOW,
        warm_memory=memory,
        token_budget=65536,
    )

    assert snapshot.zone_d1.count("[l4a_fact]") == 24
    assert "条目24" in snapshot.zone_d1 and "条目25" not in snapshot.zone_d1
    body = snapshot.zone_d1.split("\n", 1)[1].removesuffix("\n</working_memory>")
    assert 2400 < estimate_tokens(body) <= 6553


def test_snapshot_uses_local_dates_across_midnight(profile: BotProfile) -> None:
    history = [
        _message(1, "年末回忆", -3 * 3600),
        _message(2, "次日早安", -5 * 3600),
    ]
    later = NOW + timedelta(days=1)
    snapshot = ContextBuilder.prepare(profile, history, later)
    turns = snapshot.build_messages(profile, now=later)
    assert "[23:00]" in turns[1].content
    assert "[11-28 01:00]" in turns[2].content
    assert "[静默 2 小时 0 分钟]" in turns[2].content


def test_snapshot_remains_bounded_if_epoch_could_not_compact(profile: BotProfile) -> None:
    profile.persona_prompt = "甲" * 700
    history = [_message(1, "较早内容" * 150, 7), _message(2, "最新消息" * 150, 5)]
    snapshot = ContextBuilder.prepare(
        profile,
        history,
        NOW,
        token_budget=512,
        warm_memory=WarmMemory(scratchpad=[_scratch("印象" * 400)]),
    )
    gate = snapshot.build_messages(profile, stage="gate", now=NOW)
    main = snapshot.build_messages(profile, stage="main", now=NOW)
    assert _wire_prefix(snapshot, gate) == _wire_prefix(snapshot, main)
    assert "最新消息" in main[1].content and main[1].role == "user"
    for request in (gate, main):
        view = ContextBuilder.inspect_context(profile, snapshot=snapshot, request_messages=request)
        assert view["total_tokens"] <= 512


def test_growing_m1_cannot_shift_c_at_budget_boundary(profile: BotProfile) -> None:
    profile.persona_prompt = "甲" * 700
    history = [_message(index, "一句普通的群聊消息" * 2, 20 - index) for index in range(1, 7)]
    first = ContextBuilder.prepare(profile, history, NOW, token_budget=512)
    second = ContextBuilder.prepare(
        profile,
        history,
        NOW + timedelta(minutes=1),
        token_budget=512,
        warm_memory=WarmMemory(scratchpad=[_scratch("新记忆" * 60)]),
    )
    assert (
        _wire(first.build_messages(profile, now=NOW))[:-1]
        == _wire(second.build_messages(profile, now=NOW))[:-1]
    )
    assert "新记忆" in second.zone_d1 and "新记忆" not in first.zone_d1


def test_group_history_keeps_group_and_assistant_turns_separate(profile: BotProfile) -> None:
    first_user = _message(1, "晚上吃啥", 13)
    bot = _message(3, "我想吃粉", 8, own=True, alias="小满")
    peer_bot = _message(2, "还没定", 10, alias="U2:咪咪").model_copy(update={"is_peer_bot": True})
    last_user = _message(4, "那就米粉", 2, reply_to="3")

    turns = ContextBuilder.build_messages(
        profile, [last_user, bot, first_user, peer_bot], ["U1:阿明", "U2:咪咪"], now=NOW
    )

    assert [turn.role for turn in turns] == ["system", "user", "assistant", "user"]
    assert profile.persona_prompt in turns[0].content
    assert "U1:阿明、U2:咪咪" in turns[0].content
    for marker in ("[mID]", "[-Xs]", "[U1:昵称]", "<|act:silent|>", "第一人称"):
        assert marker in turns[0].content
    assert "<|reason|>" not in turns[0].content
    assert turns[1].content == "[m1] [-13s] [U1:阿明]: 晚上吃啥\n[m2] [-10s] [U2:咪咪]: 还没定"
    assert turns[2].content == "我想吃粉"
    assert turns[3].content == "[m4] [-2s] [U1:阿明] (回复 m3): 那就米粉"


def test_leading_assistant_is_omitted_and_consecutive_replies_share_a_turn(
    profile: BotProfile,
) -> None:
    history = [
        _message(1, "孤立回复", 32, own=True),
        _message(2, "另一条孤立回复", 31, own=True),
        _message(3, "在吗", 30),
        _message(4, "在呀", 20, own=True),
        _message(5, "我马上来了", 10, own=True),
        _message(6, "好", 9),
    ]

    turns = ContextBuilder.build_messages(profile, history, [], now=NOW)

    assert [turn.role for turn in turns] == ["system", "user", "assistant", "user"]
    assert turns[2].content == "在呀\n我马上来了"
    assert all("孤立回复" not in turn.content for turn in turns)


def test_only_leading_assistant_leaves_system_turn(profile: BotProfile) -> None:
    turns = ContextBuilder.build_messages(profile, [_message(1, "我在", 2, own=True)], [], now=NOW)

    assert [turn.role for turn in turns] == ["system"]


@pytest.mark.parametrize(
    ("age", "expected"),
    [
        (-1.0, "[-0s]"),
        (0.0, "[-0s]"),
        (59.9, "[-59s]"),
        (60.0, "[-1m]"),
        (3599.9, "[-59m]"),
        (3600.0, "[-1h]"),
        (86399.9, "[-23h]"),
        (86400.0, "[-1d]"),
        (172800.0, "[-2d]"),
    ],
)
def test_relative_time_rendering(age: float, expected: str) -> None:
    assert format_relative_time(age) == expected


def test_user_block_has_quiet_break_only_after_five_minutes(profile: BotProfile) -> None:
    history = [
        _message(1, "早啊", 601),
        _message(2, "醒了吗", 301),
        _message(3, "有人吗", 0),
    ]

    turns = ContextBuilder.build_messages(profile, history, [], now=NOW)

    assert turns[1].content.splitlines() == [
        "[m1] [-10m] [U1:阿明]: 早啊",
        "[m2] [-5m] [U1:阿明]: 醒了吗",
        "--- [静默 5 分钟] ---",
        "[m3] [-0s] [U1:阿明]: 有人吗",
    ]


def test_quiet_break_after_assistant_starts_next_user_turn(profile: BotProfile) -> None:
    history = [
        _message(1, "明天一起吃饭？", 4301),
        _message(2, "好", 4300, own=True),
        _message(3, "刚忙完", 0),
    ]

    turns = ContextBuilder.build_messages(profile, history, [], now=NOW)

    assert turns[2].content == "好"
    assert turns[3].content.splitlines()[0] == "--- [静默 1 小时 11 分钟] ---"


def test_assistant_reply_never_carries_quiet_break_marker(profile: BotProfile) -> None:
    history = [_message(1, "在吗", 301), _message(2, "刚回来", 0, own=True)]

    turns = ContextBuilder.build_messages(profile, history, [], now=NOW)

    assert turns[1].content.endswith("--- [静默 5 分钟] ---")
    assert turns[2].content == "刚回来"


def test_quiet_break_counts_from_end_of_a_burst(profile: BotProfile) -> None:
    burst = _message(1, "早啊 / 有人没", 309).model_copy(
        update={"last_msg_id": "2", "latest_at": NOW - timedelta(seconds=300)}
    )

    turns = ContextBuilder.build_messages(profile, [burst, _message(3, "在呢", 0)], [], now=NOW)

    assert turns[1].content == ("[m1] [-5m] [U1:阿明]: 早啊 / 有人没\n[m3] [-0s] [U1:阿明]: 在呢")


def test_naive_utc_and_aware_times_share_timeline(profile: BotProfile) -> None:
    older = _message(1, "先发的", 3)
    older = older.model_copy(
        update={
            "created_at": older.created_at.replace(tzinfo=None),
            "latest_at": older.latest_at.replace(tzinfo=None),
        }
    )

    turns = ContextBuilder.build_messages(profile, [older, _message(2, "后来", -2)], [], now=NOW)

    assert turns[1].content == "[m1] [-3s] [U1:阿明]: 先发的\n[m2] [-0s] [U1:阿明]: 后来"


@pytest.mark.parametrize(
    "raw_text",
    ["<|act:silent|>", "   <|act:silent|>\n"],
)
def test_standalone_veto_marker(raw_text: str) -> None:
    result = process_llm_output(raw_text, [])

    assert result.vetoed is True
    assert result.repeated_dropped is False
    assert result.content == ""


def test_a_mentioned_marker_in_reply_is_ordinary_text() -> None:
    text = "我看到 <|act:silent|> 这串字符。"
    result = process_llm_output(text, [])
    assert not result.vetoed
    assert result.content == text


def test_empty_output_is_distinct_from_silence() -> None:
    result = process_llm_output(" \n ", [])
    assert not result.vetoed
    assert result.content == ""


def test_reply_body_preserves_paragraphs_and_literal_delimiters() -> None:
    text = "[周末约] 我有两个想法。\n\n第一段 || 第二段。"
    assert process_llm_output(f" \n{text}\n ", []).content == text


def test_bigram_repeat_detection_compares_latest_two_replies() -> None:
    repeated = process_llm_output("今天一起吃拉面吧", ["明天约球", "今天一起吃拉面"])
    old_only_match = process_llm_output("今天一起吃拉面吧", ["今天一起吃拉面", "好天气", "几点见"])

    assert repeated.vetoed is False
    assert repeated.repeated_dropped is True
    assert repeated.content == ""
    assert old_only_match.repeated_dropped is False
    assert old_only_match.content == "今天一起吃拉面吧"


def test_jaccard_threshold_is_strict_and_short_replies_compare_characters() -> None:
    exact_threshold = process_llm_output("abcdefgh", ["abcdefghijk"])
    repeated_ack = process_llm_output("嗯", ["嗯"])
    different_ack = process_llm_output("好", ["嗯"])

    assert exact_threshold.repeated_dropped is False
    assert exact_threshold.content == "abcdefgh"
    assert repeated_ack.repeated_dropped is True
    assert different_ack.content == "好"


def test_context_injects_scoped_memory_and_gate_suggestion(profile: BotProfile) -> None:
    prior = ContextSummary(
        bot_id=profile.bot_id,
        group_id=200,
        summary_text="开始聊做饭",
        covered_until_msg_id="10",
        covered_until_at=NOW - timedelta(minutes=10),
        token_estimate=5,
        created_at=NOW,
    )
    recent = prior.model_copy(
        update={"covered_until_at": NOW, "covered_until_msg_id": "11", "summary_text": "约好吃面"}
    )
    memory = WarmMemory(
        summaries=[recent, prior],
        impressions=[
            UserImpression(
                bot_id=profile.bot_id,
                group_id=200,
                user_qq=101,
                nickname="阿明",
                impression_summary="喜欢米粉",
                updated_at=NOW,
            )
        ],
        notes=[
            MemoryNote(
                bot_id=profile.bot_id,
                scope_group_id=200,
                entity_qqs=[101],
                summary_text="上周在成都吃过米粉",
                keywords=["米粉"],
                created_at=NOW,
            )
        ],
        threads=[
            ThreadSummary(
                thread_id="10",
                root_msg_id="10",
                latest_msg_id="11",
                participants=["阿明"],
                message_count=2,
                heat=2,
                last_active_at=NOW,
            )
        ],
    )
    prompt = ContextBuilder.build_messages(
        profile,
        [_message(12, "去哪吃？", 0)],
        [],
        now=NOW,
        warm_memory=memory,
        gate_decision=GateDecision(
            action=GateAction.PASS, candidate_target="12", reason="群友问地点"
        ),
        enable_react=True,
    )[0].content

    assert prompt.index("开始聊做饭") < prompt.index("约好吃面")
    for fragment in (
        "历史对话摘要",
        "[m10]",
        "群友画像",
        "阿明：喜欢米粉",
        "相关事件笔记",
        "上周在成都吃过米粉",
        "活跃线程板",
        "m10 → m11",
        "初筛建议目标 m12",
        "群友问地点",
        "仅供参考",
        "<|act:react:mID:emoji_id|>",
    ):
        assert fragment in prompt


def test_token_budget_cuts_early_messages_inside_a_user_block(profile: BotProfile) -> None:
    history = [
        _message(1, "过期话题" * 180, 10),
        _message(2, "一个旧的回复", 9, own=True),
        _message(3, "也过期了" * 180, 8),
        _message(4, "现在去吃饭？", 7),
        _message(5, "好啊", 6, own=True),
    ]
    turns = ContextBuilder.build_messages(profile, history, [], now=NOW, token_budget=512)
    assert [turn.role for turn in turns] == ["system", "user", "assistant"]
    assert "现在去吃饭？" in turns[1].content and "也过期了" not in turns[1].content
    assert turns[2].content == "好啊"
    assert sum(4 + estimate_tokens(turn.content) for turn in turns) <= 512


def test_token_budget_fits_an_oversized_latest_user_turn(profile: BotProfile) -> None:
    turns = ContextBuilder.build_messages(
        profile,
        [_message(9, "新话题" * 1000, 1)],
        [],
        now=NOW,
        token_budget=512,
    )
    assert [turn.role for turn in turns] == ["system", "user"]
    assert "[m9]" in turns[1].content
    assert sum(4 + estimate_tokens(turn.content) for turn in turns) <= 512


@pytest.mark.parametrize("target", ["m123", "123"])
def test_standalone_reaction_is_an_independent_action(target: str) -> None:
    result = process_llm_output(f" <|act:react:{target}:76|>\n", [])
    assert result.action.action is ActionType.REACT
    assert result.action.target_msg_id == "123"
    assert result.action.emoji_id == "76"
    assert result.content == "" and not result.vetoed and not result.repeated_dropped


@pytest.mark.parametrize("marker", ["<|act:react:mABC:76|>", "<|act:react:m123:|>"])
def test_invalid_standalone_reaction_is_discarded(marker: str) -> None:
    result = process_llm_output(marker, [])
    assert result.action.action is ActionType.SILENT
    assert result.action.target_msg_id is None and not result.vetoed


def test_inline_reaction_tags_are_extracted_or_stripped_when_unavailable() -> None:
    marker = "<|act:react:123:76|>"
    text = f"提到了这个格式。{marker}"
    result = process_llm_output(text, [])
    assert result.action.action is ActionType.REPLY
    assert result.content == "提到了这个格式。"
    assert [(react.target_msg_id, react.emoji_token) for react in result.action.reactions] == [
        ("123", "76")
    ]
    blocked = process_llm_output(text, [], enable_react=False)
    assert blocked.content == result.content and not blocked.action.reactions
    assert process_llm_output(marker, [], enable_react=False).suppressed_reaction


def test_context_partitions_stable_prefix_before_dynamic_state(profile: BotProfile) -> None:
    profile.prompt_style = "strict"
    conversation = [_message(1, "格式怎么写？", 1)]
    first = ContextBuilder.build_messages(profile, conversation, ["第一批群友"], now=NOW)[0].content
    second = ContextBuilder.build_messages(
        profile,
        conversation,
        ["第二批群友"],
        now=NOW,
        gate_decision=GateDecision(action=GateAction.PASS, reason="换了话题"),
    )[0].content

    prefix = first.split("<runtime_context>")[0]
    assert prefix == second.split("<runtime_context>")[0]
    assert prefix.startswith("<system_rules>")
    assert prefix.index("<system_rules>") < prefix.index("<persona>") < prefix.index("<memory>")
    assert profile.system_rules.l2 in prefix
    assert "第一批群友" in first and "换了话题" in second


def test_reminder_is_ephemeral_and_context_inspection_matches_request(profile: BotProfile) -> None:
    profile.system_reminders.l2 = "使用编号列表"
    user = _message(1, "列出摘要", 2)
    assistant = _message(2, "好的", 1, own=True)
    tool = ToolDefinition(name="status", description="Return state", parameters={"type": "object"})
    request = ContextBuilder.build_messages(
        profile, [user, assistant], [], now=NOW, token_budget=512
    )

    assert request[1].content.endswith("<system-reminder>\n使用编号列表\n</system-reminder>")
    assert request[2].content == "好的"
    assert user.content == "列出摘要"
    assert "<system-reminder>" not in request[0].content

    inspection = ContextBuilder.inspect_context(
        profile,
        [user, assistant],
        [],
        now=NOW,
        token_budget=512,
        attached_tools=[tool],
        request_messages=request,
    )
    assert [section["name"] for section in inspection["system_sections"]] == [
        "system_rules",
        "persona",
        "memory",
        "runtime_context",
    ]
    assert inspection["turns"][0]["content"] == request[1].content
    assert [turn["role"] for turn in inspection["turns"]] == ["user", "assistant"]
    assert inspection["reminder"] == profile.system_reminders.l2
    assert inspection["attached_tools"] == [tool.model_dump()]
    assert inspection["tool_tokens"] > 0
    assert inspection["total_tokens"] == (
        sum(4 + estimate_tokens(turn.content) for turn in request) + inspection["tool_tokens"]
    )
    assert inspection["budget_tokens"] == 512


def test_reminder_and_structure_remain_bounded_by_token_budget(profile: BotProfile) -> None:
    profile.system_reminders.l2 = "甲" * 500
    messages = [_message(1, "乙" * 1500, 1)]
    request = ContextBuilder.build_messages(profile, messages, [], now=NOW, token_budget=512)
    assert sum(4 + estimate_tokens(turn.content) for turn in request) <= 512
    assert request[-1].content.endswith("</system-reminder>")
    assert profile.system_reminders.l2 not in request[-1].content
    assert "<system-reminder>" not in messages[0].content


def test_split_reply_bubbles_handles_delimiters_paragraphs_code_and_caps() -> None:
    assert split_reply_bubbles("  ") == []
    assert split_reply_bubbles("第一句 || 第二句 || ") == ["第一句", "第二句"]
    assert split_reply_bubbles("第一段\n\n第二段") == ["第一段", "第二段"]
    code = "看看这个：\n\n```sh\nbuild || exit 1\n\nrun\n```"
    assert split_reply_bubbles(code) == [code]
    payload = '{\n  "value": "one || two"\n\n}'
    assert split_reply_bubbles(payload) == [payload]
    assert split_reply_bubbles("1 || 2 || 3 || 4") == ["1", "2", "3\n4"]
    strict_payload = "command: a || b\n\nbody: |\n  line 1\n\n  ||\n  line 2"
    assert split_reply_bubbles(strict_payload, strict=True) == [strict_payload]
    assert split_reply_bubbles("第一句\n||\n第二句", strict=True) == ["第一句", "第二句"]
    recent = ["较早的回复", "第一句", "第二句", "第三句"]
    repeat = process_llm_output("第一句 || 第二句 || 第三句", recent)
    assert repeat.repeated_dropped and repeat.max_similarity == 1.0


@pytest.mark.parametrize(
    ("style", "hint"), [("companion", "用 || 分隔"), ("strict", "用 || 单独一行分隔")]
)
def test_context_always_includes_split_hint(profile: BotProfile, style, hint: str) -> None:
    profile.prompt_style = style
    messages = ContextBuilder.build_messages(profile, [_message(1, "你好", 1)], [], now=NOW)
    assert hint in messages[0].content


def test_async_callback_only_changes_tail_and_keeps_artwork(profile):
    from kairos.subagent.types import ToolJobRecord

    profile.subagents.enabled = True
    profile.subagents.web.enabled = True
    profile.subagents.draw.enabled = True
    history = [_message(1, "先画一张图", 0)]
    snapshot = ContextBuilder.prepare(profile, history, NOW, token_budget=4000)
    normal = snapshot.build_messages(profile, now=NOW)
    assert "简短开场" in normal[-1].content
    assert "<|tool:web:任务描述|>" in normal[-1].content
    assert "<|tool:draw:绘画需求|>" in normal[-1].content
    job = ToolJobRecord(
        id="job",
        bot_id=profile.bot_id,
        group_id=200,
        tool_name="draw",
        status="succeeded",
        requester_qq=42,
        requester_alias="阿明",
        request_text="画图",
        origin_msg_id="1",
        origin_seq=1,
        origin_context_generation=0,
        origin_excerpt="先画一张图",
        created_at=NOW,
        expires_at=NOW + timedelta(minutes=1),
        result_summary="画完了",
        result_payload={"artwork_path": "artworks/final.png", "review_notes": "</tool_callback>"},
    )
    artwork = MessageImage("art", label="画好的作品")
    callback = snapshot.build_messages(
        profile,
        now=NOW,
        tool_callback=job,
        callback_images=(artwork,),
    )
    assert normal[:-1] == callback[:-1]
    assert callback[-1].content.startswith(snapshot.zone_d1)
    assert callback[-1].images == (artwork,)
    tail = callback[-1].content
    assert "禁止再次发起后台任务" in tail and "简短开场" not in tail
    for text in ("阿明", "先画一张图", "画完了", "artworks/final.png", "&lt;/tool_callback&gt;"):
        assert text in tail
    assert tail.count("</tool_callback>") == 1


def test_orphaned_reaction_is_omitted_and_human_annotations_are_capped(profile):
    orphan = _message(7, "这条被淘汰了", 3, own=True).model_copy(
        update={"event_kind": "reaction", "reply_to_msg_id": "6"}
    )
    target = _message(8, "大家看看这张画", 2)
    reactions = {
        "8": {(str(code), "1"): set(range(code)) for code in (1, 2, 3, 4, 5)},
        "6": {("6", "1"): {7}},
    }
    snapshot = ContextBuilder.prepare(
        profile,
        [orphan, target],
        NOW,
        message_reactions=reactions,
        reaction_label=lambda key: key[0],
    )
    [row] = snapshot.zone_c
    assert row.role == "user" and row.reference == "#1"
    assert row.text.endswith("[群友贴表情: 5×5 4×4 3×3 2×2]")
    assert orphan.content not in row.text


def test_snapshot_prefers_note_correction_fresh_recall_and_relevant_fact(
    profile: BotProfile,
) -> None:
    profile.memory.m1_max_items = 4
    profile.memory.memory_snapshot_max_tokens = 400
    history = [_message(1, "昨天的桌游活动怎么安排的？", 0)]
    memory = WarmMemory(
        scratchpad=[
            _scratch("桌游活动已在 M0", source_msg_ids=[history[0].last_msg_id], created_at=NOW),
            _scratch("旧联想", origin="l4c_assoc"),
            _scratch("昨天午餐吃寿司", created_at=NOW),
            _scratch("今晚七点在桌游店碰面", cue_terms=["桌游活动"]),
            _scratch("下周看电影", origin="m2_recalled", last_accessed_at=NOW),
            _scratch("上一场是周日", corrected=True),
            _scratch("问一问报名人数", origin="l2_note"),
        ]
    )
    snapshot = ContextBuilder.prepare(profile, history, NOW, warm_memory=memory, token_budget=1600)
    body = snapshot.zone_d1.split("\n", 1)[1].removesuffix("\n</working_memory>")
    assert body.splitlines() == [
        "[l2_note] 问一问报名人数",
        "[l4a_fact] 上一场是周日",
        "[m2_recalled] 下周看电影",
        "[l4a_fact] 今晚七点在桌游店碰面",
    ]
    assert estimate_tokens(body) <= 160
