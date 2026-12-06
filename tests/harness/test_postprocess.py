from functools import partial

from kairos.harness.postprocess import SILENT_ACTION, split_reply_bubbles
from kairos.harness.postprocess import process_llm_output as _process_llm_output
from kairos.models import ActionType

process_llm_output = partial(
    _process_llm_output,
    similarity_threshold=0.70,
    max_bubbles=3,
    note_max_chars=40,
    think_max_chars=256,
)


def test_reply_extracts_target_and_removes_echoed_history_metadata() -> None:
    result = process_llm_output(
        "<#35 [01:37] [U4:四木]> <回复 #34：先前发言> <回复 #34> 收到。 #36 [01:38] 待会儿见。",
        [],
    )
    assert result.action.target_msg_id == "#34"
    assert result.content == "收到。 待会儿见。"

    structured = '{"example":"<#35 [01:37] [U4:四木]>"}'
    assert process_llm_output(structured, []).content == structured


def test_reply_carries_hidden_thought_and_bounded_optional_note() -> None:
    result = process_llm_output(
        "我看见了。\n<|act:think:比较上次画稿|><|act:note:" + "画" * 42 + "|>", []
    )
    assert result.action.action == ActionType.REPLY
    assert result.content == result.action.content == "我看见了。"
    assert result.think_hint == result.action.think_hint == "比较上次画稿"
    assert result.note_text == result.action.note_text == "画" * 40


def test_reply_uses_configured_limits() -> None:
    result = process_llm_output(
        "好。\n\n可以。<|act:think:比较上次画稿|><|act:note:" + "画" * 50 + "|>",
        ["好。", "可以。"],
        max_bubbles=2,
        similarity_threshold=1.0,
        note_max_chars=48,
        think_max_chars=3,
    )
    assert result.action.note_text == "画" * 48
    assert result.action.think_hint == "比较上"
    assert split_reply_bubbles("甲\n乙\n丙", split_lines=True, max_bubbles=1) == ["甲\n乙\n丙"]


def test_standalone_thought_does_not_veto_or_send_text() -> None:
    result = process_llm_output("<|act:think:   搜索历史草图\n 比较  |>", [])
    assert not result.vetoed and not result.repeated_dropped
    assert result.action.action == ActionType.THINK
    assert result.content == "" and result.think_hint == "搜索历史草图 比较"


def test_standalone_note_never_becomes_a_chat_reply() -> None:
    result = process_llm_output("<|act:note:等群友发图|>", [])
    assert result.action.action == ActionType.NOTE
    assert result.content == "" and result.note_text == "等群友发图"


def test_malformed_thought_is_removed_and_does_not_become_a_task() -> None:
    answer = process_llm_output("收到。<|act:think:不完整 <|act:note:等今晚的草图|>", [])
    assert answer.content == "收到。"
    assert answer.think_hint is None and answer.note_text == "等今晚的草图"
    assert process_llm_output("明白。<|act:think:输出中断", []).content == "明白。"


def test_silent_action_keeps_veto_precedence_and_repeat_uses_clean_text() -> None:
    silence = process_llm_output(SILENT_ACTION + "<|act:think:只是草稿|>", [])
    assert silence.vetoed and silence.content == "" and silence.think_hint is None

    repeat = process_llm_output("明天见<|act:think:另一条线索|>", ["明天见"])
    assert repeat.repeated_dropped and repeat.content == ""


def test_standalone_recall_takes_precedence_over_thought_and_note() -> None:
    result = process_llm_output(
        "<|act:think:草稿|><|act:recall:   银色铁盒\n 活动  |> <|act:note:待跟进|>", []
    )
    assert result.action.action == ActionType.RECALL
    assert result.content == ""
    assert result.recall_query == result.action.recall_query == "银色铁盒 活动"
    assert result.think_hint == "草稿" and result.note_text == "待跟进"
    assert not result.vetoed


def test_reply_preserves_bounded_recall_query_and_strips_marker() -> None:
    query = "词" * 300
    result = process_llm_output(f"<回复 #2> 我去找找。<|act:recall:{query}|>", [])
    assert result.action.action == ActionType.REPLY
    assert result.action.target_msg_id == "#2"
    assert result.content == result.action.content == "我去找找。"
    assert result.recall_query == "词" * 256
    assert (
        process_llm_output(f"<|act:recall:{query}|>", [], recall_max_chars=4).recall_query
        == "词" * 4
    )


def test_empty_and_truncated_recall_markers_are_stripped() -> None:
    result = process_llm_output("收到。<|act:recall:   |> <|act:recall:中断", [])
    assert result.content == "收到。" and result.recall_query is None


def test_recall_preserves_silence_reaction_and_repeat_handling() -> None:
    recall = "<|act:recall:旧线索|>"
    silence = process_llm_output(SILENT_ACTION + recall, [])
    assert silence.vetoed and silence.recall_query is None

    reaction = process_llm_output("<|act:react:m42:76|>" + recall, [])
    assert reaction.action.action == ActionType.REACT
    assert reaction.action.target_msg_id == "42" and reaction.action.emoji_id == "76"
    assert reaction.recall_query == "旧线索"

    repeated = process_llm_output("明天见" + recall, ["明天见"])
    assert repeated.repeated_dropped and repeated.content == ""
    assert repeated.recall_query == "旧线索"


def test_tool_recall_syntax_is_primary_and_cleanly_stripped() -> None:
    standalone = process_llm_output("<|tool:recall:   苔鲸-47Q9\n 接头口令  |>", [])
    assert standalone.action.action == ActionType.RECALL
    assert standalone.content == ""
    assert standalone.recall_query == "苔鲸-47Q9 接头口令"

    mixed = process_llm_output("我先想想。<|tool:recall:上次聚餐|><|act:note:查聚餐|>", [])
    assert mixed.content == "我先想想。"
    assert mixed.recall_query == "上次聚餐"
    assert mixed.note_text == "查聚餐"

    broken = process_llm_output("好的。<|tool:recall:   |> <|tool:recall:未闭合", [])
    assert broken.content == "好的。" and broken.recall_query is None


def test_bare_and_trailing_chat_metadata_are_stripped_and_flagged() -> None:
    trailing = process_llm_output("QQ安全检查又开始了？\n\n<#59 [12-05 18:16]>", [])
    assert trailing.content == "QQ安全检查又开始了？"
    assert trailing.stripped_metadata is True

    bare = process_llm_output("快去睡吧。\n<#40>不然明天头发该掉光了。\n<#41>", [])
    assert bare.content == "快去睡吧。\n不然明天头发该掉光了。"
    assert bare.stripped_metadata is True

    strict_echo = process_llm_output("收到。\n<#12 [18:16]>", [], strict=True)
    assert strict_echo.content == "收到。"
    assert strict_echo.stripped_metadata is True

    clean = process_llm_output("<回复 #34> 好呀", [])
    assert clean.content == "好呀"
    assert clean.action.target_msg_id == "#34"
    assert clean.stripped_metadata is False


def test_async_tags_keep_opening_memory_actions_and_media() -> None:
    result = process_llm_output(
        "我先看看 <|tool:web:  发布 日期  |><|act:think:联想|><|act:note:查完再聊|>"
        "<|act:image:artworks/test.png|>",
        [],
        async_tool_acks={"web": "我去查一下。"},
    )
    assert result.content == "我先看看 <|act:image:artworks/test.png|>"
    assert [(tool.name, tool.text) for tool in result.action.async_tools] == [("web", "发布 日期")]
    assert result.think_hint == "联想" and result.note_text == "查完再聊"


def test_async_standalone_ack_and_malformed_tags() -> None:
    acks = {"web": "去查查。", "draw": "开画啦。"}
    result = process_llm_output("<|tool:draw:小猫|>", [], async_tool_acks=acks)
    assert result.content == "开画啦。"
    assert result.action.async_tools[0].text == "小猫"
    result = process_llm_output(
        "开场 <|tool:web:未闭合<|tool:draw|><|act:note:保留|>",
        [],
        async_tool_acks=acks,
    )
    assert result.content == "开场"
    assert not result.action.async_tools and result.note_text == "保留"
    recall = process_llm_output("<|tool:recall:旧消息|>", [], async_tool_acks=acks)
    assert recall.action.action is ActionType.RECALL and recall.recall_query == "旧消息"
    assert process_llm_output("<|tool:web:禁用|>", []).content == ""
    assert process_llm_output("<|tool:web:忽略|><|act:silent|>", [], async_tool_acks=acks).vetoed
    assert (
        process_llm_output(
            "<|act:react:#1:123|><|tool:web:忽略|>",
            [],
            async_tool_acks=acks,
        ).action.action
        is ActionType.REACT
    )


def test_draw_subagent_tags_attribute_the_initiator():
    for variant, initiator in (
        ("self:", "bot_autonomous"),
        ("req:", "user_request"),
        ("", "user_request"),
    ):
        result = process_llm_output(f"有个想法。<|tool:draw:{variant}雨夜:小猫|>", [])
        [tool] = result.async_tools
        assert (tool.name, tool.text, tool.initiator) == ("draw", "雨夜:小猫", initiator)
        assert result.content == "有个想法。"
    assert not process_llm_output("<|tool:draw:self: |>", []).async_tools


def test_reply_target_stays_independent_of_inline_reaction():
    result = process_llm_output("<回复 #2> 辛苦了 <|act:react:#1:抱抱|>", [])
    assert result.action.action is ActionType.REPLY and result.content == "辛苦了"
    assert result.reply_reference == "#2"
    assert result.action.target_msg_id == "#1" and result.action.emoji_id == "抱抱"


def test_double_angle_bracket_prefix_on_tool_and_reply() -> None:
    acks = {"draw": "开画啦。"}
    res = process_llm_output("<<|tool:draw:蓝色虎鲸娘|>", [], async_tool_acks=acks)
    assert res.content == "开画啦。"
    assert [(t.name, t.text) for t in res.action.async_tools] == [("draw", "蓝色虎鲸娘")]

    reply = process_llm_output("<<回复 #28> 画好了。", [], async_tool_acks=acks)
    assert reply.action.target_msg_id == "#28"
    assert reply.content == "画好了。"
