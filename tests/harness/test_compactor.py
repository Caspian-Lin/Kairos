from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, CompactionConfig
from kairos.harness.compactor import DefaultContextCompactor, estimate_tokens
from kairos.models import ContextSummary, LLMResult, NormalizedMessage
from kairos.protocols import LLMClient

_START = datetime(2026, 11, 27, tzinfo=UTC)


def _profile(*, ring_buffer_size: int = 40) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="bot",
        self_id=100,
        nickname="小满",
        persona_prompt="喜欢群聊",
        worker_model_key="worker",
        ring_buffer_size=ring_buffer_size,
        compaction=runtime_config(
            CompactionConfig,
            enabled=True,
            input_token_budget=512,
            trigger_tokens=384,
            target_summary_tokens=120,
            keep_recent_messages=2,
        ),
    )


def _message(msg_id: str, seconds: int, body: str = "你好") -> NormalizedMessage:
    at = _START + timedelta(seconds=seconds)
    return NormalizedMessage(
        bot_id="bot",
        group_id=1,
        msg_id=msg_id,
        last_msg_id=msg_id,
        sender_qq=101,
        sender_alias="U1",
        content=body,
        reply_to_msg_id=None,
        is_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=at,
        latest_at=at,
    )


def _summary(msg_id: str, seconds: int) -> ContextSummary:
    at = _START + timedelta(seconds=seconds)
    return ContextSummary(
        bot_id="bot",
        group_id=1,
        summary_text=f"摘要 {msg_id}",
        covered_until_msg_id=msg_id,
        covered_until_at=at,
        token_estimate=5,
        created_at=at,
    )


def test_token_estimate_weights_chinese_and_punctuation() -> None:
    assert estimate_tokens("") == 0
    assert estimate_tokens("abcdefgh") == 2
    assert estimate_tokens("你好，世界") == 5
    assert estimate_tokens("hello 世界！") == 5


def test_trigger_uses_budget_and_window_pressure() -> None:
    compactor = DefaultContextCompactor(AsyncMock(spec=LLMClient))
    profile = _profile()
    short = [_message(str(index), index) for index in range(4)]
    long = [_message(str(index), index, "消息" * 150) for index in range(3)]
    assert not compactor.should_compact(profile, short)
    assert not compactor.should_compact(profile, long[:2])
    assert not compactor.should_compact(profile, long, [_summary("0", 0)])
    assert compactor.should_compact(profile, long)
    assert compactor.should_compact(_profile(ring_buffer_size=4), short)
    profile.compaction.enabled = False
    assert not compactor.should_compact(profile, long)


async def test_compaction_preserves_recent_messages_and_burst_watermark() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = LLMResult(
        content=" 群友约吃饭。 ",
        model="worker",
        latency_ms=1,
        prompt_tokens=None,
        completion_tokens=None,
    )
    compactor = DefaultContextCompactor(llm)
    context = [_message("1", 1), _message("2", 2, "约饭"), _message("4", 4), _message("5", 5)]
    context[1] = context[1].model_copy(
        update={"last_msg_id": "3", "latest_at": _message("3", 3).latest_at}
    )
    result = await compactor.compact(_profile(), 1, context, [_summary("1", 1)])
    assert result is not None
    assert result.summary_text == "群友约吃饭。"
    assert result.covered_until_msg_id == "3"
    assert result.covered_until_at == context[1].latest_at
    assert result.token_estimate == estimate_tokens(result.summary_text)
    model, messages = llm.chat_completion.await_args.args
    assert model == "worker"
    assert llm.chat_completion.await_args.kwargs["max_tokens"] == 120
    assert "摘要 1" in messages[1].content and "约饭" in messages[1].content
    assert "[m4]" not in messages[1].content and "[m5]" not in messages[1].content


async def test_compaction_fails_open_on_missing_model_or_request_error() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = TimeoutError
    profile = _profile()
    compactor = DefaultContextCompactor(llm)
    messages = [_message(str(index), index) for index in range(4)]
    assert await compactor.compact(profile, 1, messages) is None
    assert llm.chat_completion.await_count == profile.compaction.max_retries
    profile.worker_model_key = None
    assert await compactor.compact(profile, 1, messages) is None
    assert llm.chat_completion.await_count == profile.compaction.max_retries


def test_restore_sorts_and_deduplicates_summaries_and_messages() -> None:
    compactor = DefaultContextCompactor(AsyncMock(spec=LLMClient), max_persisted_summaries=2)
    older, middle, latest = _summary("1", 1), _summary("2", 2), _summary("4", 4)
    four = _message("4", 4)
    five = _message("5", 5)
    six = _message("6", 6)
    summaries, messages = compactor.merge_restored_context(
        [latest, older, middle, middle], [six, four, five, five, _message("3", 3)]
    )
    assert summaries == [middle, latest]
    assert messages == [five, six]
    assert compactor.merge_restored_context([], [six, five, six]) == ([], [five, six])


def test_restore_same_timestamp_uses_the_watermark_message_in_store_order() -> None:
    compactor = DefaultContextCompactor(AsyncMock(spec=LLMClient))
    boundary = _message("42", 4)
    after_boundary = _message("5", 4)
    assert compactor.merge_restored_context(
        [_summary("42", 4)], [_message("99", 4), boundary, after_boundary, boundary]
    )[1] == [after_boundary]


def _m21_profile() -> BotProfile:
    profile = _profile()
    profile.compaction = runtime_config(
        CompactionConfig, enabled=True, trigger_tokens=65536, keep_recent_messages=2
    )
    return profile


def _completion(content: str) -> LLMResult:
    return LLMResult(
        content=content,
        model="worker",
        latency_ms=1,
        prompt_tokens=None,
        completion_tokens=None,
    )


def test_m21_triggers_at_64k_or_before_ring_buffer_eviction() -> None:
    profile = _m21_profile()
    compactor = DefaultContextCompactor(AsyncMock(spec=LLMClient))
    messages = [_message("1", 1, "甲" * 65_535), _message("2", 2), _message("3", 3)]
    fixed_cost = (
        estimate_tokens(profile.persona_prompt)
        + 3 * (10 + estimate_tokens("U1 "))
        + 2 * estimate_tokens("你好")
    )
    messages[0].content = "甲" * (65_535 - fixed_cost)
    assert not compactor.should_compact(profile, messages)
    messages[0].content += "甲"
    assert compactor.should_compact(profile, messages)
    messages[0].content = "很短"
    profile.ring_buffer_size = 3
    assert compactor.should_compact(profile, messages)


async def test_m21_compaction_retries_over_16k_and_accepts_the_second_attempt() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = [_completion("甲" * 16_385), _completion("乙" * 16_384)]
    compactor = DefaultContextCompactor(llm)
    messages = [_message(str(i), i) for i in range(5)]
    profile = _m21_profile()
    profile.system_rules.l4a = "压缩时保留尚未结束的约定。"
    profile.system_rules.l2 = "自由聊天指引。"
    outcome = await compactor.compact_with_outcome(profile, 1, messages)

    assert (outcome.status, outcome.attempts) == ("succeeded", 2)
    assert outcome.summary is not None
    assert outcome.summary.summary_text == "乙" * 16_384
    assert outcome.summary.covered_until_msg_id == "2"
    first, second = llm.chat_completion.await_args_list
    assert first.kwargs["max_tokens"] == second.kwargs["max_tokens"] == 16_384
    instruction = first.args[1][0].content
    assert instruction.startswith("<system_rules>\n压缩时保留尚未结束的约定。\n</system_rules>")
    assert "只输出摘要正文" in instruction and "自由聊天指引" not in instruction
    assert "严格精简" in second.args[1][0].content


async def test_m21_compaction_reports_reset_after_request_empty_and_over_budget_failures() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = [TimeoutError, _completion(" "), _completion("甲" * 16_385)]
    compactor = DefaultContextCompactor(llm)
    messages = [_message(str(i), i) for i in range(4)]
    outcome = await compactor.compact_with_outcome(_m21_profile(), 1, messages)

    assert outcome.status == "reset_required"
    assert outcome.summary is None and outcome.attempts == 3
    assert outcome.reason == "summary_over_target"
    assert llm.chat_completion.await_count == 3


async def test_m21_compaction_respects_configured_maximum_attempts() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _completion(" ")
    profile = _m21_profile()
    profile.compaction.max_retries = 2
    messages = [_message(str(i), i) for i in range(4)]
    outcome = await DefaultContextCompactor(llm).compact_with_outcome(profile, 1, messages)

    assert outcome.status == "reset_required" and outcome.attempts == 2
    assert outcome.reason == "empty_summary"


async def test_epoch_compacts_only_at_threshold_and_returns_one_whole_block() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _completion("本纪元讨论过烹饪。")
    profile = _m21_profile()
    compactor = DefaultContextCompactor(llm)
    messages = [_message(str(i), i) for i in range(65)]

    assert not compactor.should_compact_epoch(profile, messages[:64])
    skipped = await compactor.compact_epoch(profile, 1, messages[:64])
    assert skipped.status == "skipped" and skipped.evicted_messages == []
    llm.chat_completion.assert_not_awaited()

    assert compactor.should_compact_epoch(profile, messages)
    outcome = await compactor.compact_epoch(profile, 1, messages)
    assert outcome.status == "succeeded" and outcome.evicted_messages == messages[:35]
    assert outcome.summary is not None
    assert outcome.summary.covered_until_msg_id == "34"
    assert outcome.summary.uses_receipt_order
    assert compactor.merge_restored_context([outcome.summary], messages)[1] == messages[35:]
    assert not compactor.should_compact_epoch(profile, messages, [outcome.summary])
    llm.chat_completion.assert_awaited_once()
    prompt = llm.chat_completion.await_args.args[1][-1].content
    assert "[m34]" in prompt and "[m35]" not in prompt


async def test_epoch_cut_preserves_user_start_and_a_late_retained_arrival() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _completion("本纪元的纪要。")
    profile = _m21_profile()
    profile.compaction.epoch_trigger_messages = 6
    profile.compaction.epoch_soft_messages = 3
    compactor = DefaultContextCompactor(llm)
    messages = [
        _message("0", 0),
        _message("1", 1),
        _message("2", 2),
        _message("3", 3).model_copy(update={"is_bot": True}),
        _message("4", 1, "延迟到达的群消息"),
        _message("5", 5),
    ]
    outcome = await compactor.compact_epoch(profile, 1, messages)
    assert outcome.summary is not None and outcome.summary.covered_until_msg_id == "3"
    assert outcome.evicted_messages == messages[:4]
    assert compactor.merge_restored_context([outcome.summary], messages)[1] == messages[4:]
    assert (
        compactor.merge_restored_context([outcome.summary], [messages[3], *messages[4:]])[1][
            0
        ].msg_id
        == "4"
    )


async def test_epoch_budget_can_trigger_below_message_threshold() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _completion("大段历史已压缩。")
    profile = _m21_profile()
    profile.compaction.input_token_budget = 512
    profile.compaction.trigger_tokens = 384
    profile.compaction.target_summary_tokens = 120
    messages = [_message("1", 1, "大段记录" * 130), _message("2", 2, "刚开始的新话题")]
    compactor = DefaultContextCompactor(llm)

    assert compactor.should_compact_epoch(profile, messages)
    outcome = await compactor.compact_epoch(profile, 1, messages)
    assert outcome.status == "succeeded" and outcome.evicted_messages == [messages[0]]


async def test_epoch_never_evicts_history_on_a_failed_summary() -> None:
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = TimeoutError
    profile = _m21_profile()
    profile.compaction.max_retries = 2
    messages = [_message("1", 1), _message("2", 2)]
    outcome = await DefaultContextCompactor(llm).compact_epoch(profile, 1, messages, force=True)
    assert outcome.status == "reset_required"
    assert outcome.summary is None and outcome.evicted_messages == []
    assert llm.chat_completion.await_count == 2
