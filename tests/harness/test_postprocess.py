from kairos.harness.postprocess import SILENT_ACTION, process_llm_output
from kairos.models import ActionType


def test_reply_carries_hidden_thought_and_bounded_optional_note() -> None:
    result = process_llm_output(
        "我看见了。\n<|act:think:比较上次画稿|><|act:note:" + "画" * 42 + "|>", []
    )
    assert result.action.action == ActionType.REPLY
    assert result.content == result.action.content == "我看见了。"
    assert result.think_hint == result.action.think_hint == "比较上次画稿"
    assert result.note_text == result.action.note_text == "画" * 40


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
