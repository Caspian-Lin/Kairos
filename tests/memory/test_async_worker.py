import asyncio
import json
from datetime import UTC, date, datetime, timedelta
from unittest.mock import AsyncMock, Mock

from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, CompactionConfig, MemoryConfig
from kairos.memory.async_worker import AsyncMemoryWorker, HotContextCache
from kairos.memory.pg_store import PgStore
from kairos.models import (
    CompactionOutcome,
    ContextSummary,
    LLMResult,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryExtractionWatermark,
    MemoryRecallHit,
    MemoryScratchpadItem,
    MemoryTreeNode,
    NormalizedMessage,
    WarmMemory,
)
from kairos.protocols import (
    AdaptiveMemoryProvider,
    ContextCompactor,
    LLMClient,
    MemoryProvider,
    MemoryStore,
    SummaryStore,
)

_AT = datetime(2026, 11, 27, tzinfo=UTC)


def _profile(*, compaction: bool = False, worker_key: str | None = None) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="bot",
        self_id=100,
        nickname="小满",
        persona_prompt="爱聊天",
        worker_model_key=worker_key,
        association_model_key="association" if worker_key is not None else None,
        attribution_model_key="attribution" if worker_key is not None else None,
        dreaming_model_key="dreaming" if worker_key is not None else None,
        memory=runtime_config(
            MemoryConfig, enabled=True, warm_trigger_messages=2, note_extract_interval_messages=2
        ),
        compaction=runtime_config(
            CompactionConfig, enabled=compaction, keep_recent_messages=1, max_persisted_summaries=2
        ),
    )


def _message(number: int) -> NormalizedMessage:
    at = _AT + timedelta(seconds=number)
    return NormalizedMessage(
        bot_id="bot",
        group_id=10,
        msg_id=str(number),
        last_msg_id=str(number),
        sender_qq=20,
        sender_alias="U1:小明",
        content=f"聊天 {number}",
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        created_at=at,
        latest_at=at,
    )


def _summary(number: int, *, bot_id: str = "bot", group_id: int = 10) -> ContextSummary:
    at = _AT + timedelta(seconds=number)
    return ContextSummary(
        bot_id=bot_id,
        group_id=group_id,
        summary_text=f"摘要 {number}",
        covered_until_msg_id=str(number),
        covered_until_at=at,
        token_estimate=4,
        created_at=at,
    )


async def _finish_work(worker: AsyncMemoryWorker) -> None:
    tasks = [state.task for state in worker._groups.values() if state.task is not None]
    async with asyncio.timeout(1):
        await asyncio.gather(*tasks)


def _recall() -> MemoryScratchpadItem:
    return MemoryScratchpadItem(
        bot_id="bot",
        scope_group_id=10,
        origin="m2_recalled",
        source_node_id=12,
        summary_text="养猫的记忆",
    )


def _slow_result(payload: dict) -> LLMResult:
    return LLMResult(
        content=json.dumps(payload),
        model="worker",
        latency_ms=1,
        prompt_tokens=None,
        completion_tokens=None,
    )


async def test_m4_l4a_uses_all_working_memory_and_bot_messages_only_on_eviction() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    profile = _profile(worker_key="worker")
    profile.system_rules.l4a = "纪元提取指引。"
    profile.system_rules.l4b = "归因专用指引。"
    old_fact = _recall().model_copy(update={"id": 4})
    old_note = _recall().model_copy(
        update={"id": 5, "origin": "l2_note", "source_node_id": None, "summary_text": "等图"}
    )
    bot_message = _message(2).model_copy(update={"is_bot": True, "content": "明天我帮你看图"})
    marker = MemoryExtractionWatermark(
        bot_id="bot",
        group_id=10,
        covered_until_msg_id="2",
        covered_until_at=bot_message.latest_at,
        receipt_id=9,
    )
    store.load_ready_attributions.return_value = []
    store.prepare_extraction.return_value = ([_message(1), bot_message], marker)
    store.load_scratchpad.return_value = [old_fact, old_note]
    store.replace_scratchpad.return_value = [old_fact, old_note]
    llm.chat_completion.return_value = _slow_result(
        {
            "retain_ids": [4, 5],
            "facts": [
                {
                    "summary_text": "Bot 答应帮看图",
                    "source_msg_ids": ["2"],
                    "entity_qqs": [20],
                    "cue_terms": ["看图"],
                },
            ],
        }
    )
    try:
        worker.on_messages_updated(profile, 10, [_message(1), bot_message])
        await _finish_work(worker)
        llm.chat_completion.assert_not_called()
        await worker.extract_epoch(profile, 10, [_message(1), bot_message])
        messages = llm.chat_completion.await_args.args[1]
        assert messages[0].content.startswith("<system_rules>\n纪元提取指引。\n</system_rules>")
        assert "归因专用指引" not in messages[0].content
        body = json.loads(messages[-1].content)
        assert [item["summary_text"] for item in body["working_memory"]] == ["养猫的记忆", "等图"]
        assert body["evicted_messages"][-1]["is_bot"] is True
        call = store.replace_scratchpad.await_args
        assert call.kwargs == {"watermark": marker, "replace_ids": [4, 5]}
        assert call.args[2][-1].source_msg_ids == ["2"]
        assert call.args[2][-1].origin == "l4a_fact"
    finally:
        await worker.shutdown()


async def test_m4_l4c_issues_one_model_query_and_updates_the_hot_scratchpad() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store, adaptive_providers={"bot": provider})
    topic = MemoryTreeNode(
        id=2,
        bot_id="bot",
        scope_type="group",
        scope_group_id=10,
        node_type="topic",
        title="宠物主题",
    )
    store.load_memory_tree.return_value = ([topic], [])
    provider.recall_memory_tree.return_value = [
        MemoryRecallHit(
            node=topic.model_copy(
                update={"id": 12, "node_type": "leaf", "summary_text": "养猫的记忆"}
            ),
            path_cost=4,
        )
    ]
    llm.chat_completion.return_value = _slow_result({"queries": ["养猫", "猫粮"]})
    cache_row = _recall().model_copy(update={"origin": "l4c_assoc"})
    store.append_scratchpad.return_value = [cache_row]
    try:
        profile = _profile(worker_key="worker")
        profile.system_rules.l4c = "联想专用指引。"
        profile.system_rules.l4d = "整理专用指引。"
        profile.memory.associative_hint_max_chars = 3
        turn = worker.schedule_association(profile, 10, "想想宠物", [_message(3)])
        assert turn is not None
        await turn
        llm.chat_completion.assert_awaited_once()
        assert llm.chat_completion.await_args.args[0] == "association"
        prompt = llm.chat_completion.await_args.args[1][0].content
        assert prompt.startswith("<system_rules>\n联想专用指引。\n</system_rules>")
        assert "整理专用指引" not in prompt
        assert json.loads(llm.chat_completion.await_args.args[1][1].content)["hint"] == "想想宠"
        assert provider.recall_memory_tree.await_args.kwargs["query"] == "养猫 猫粮"
        appended = store.append_scratchpad.await_args.args[2][0]
        assert appended.origin == "l4c_assoc" and appended.source_node_id == 12
        assert worker.get_warm_memory("bot", 10).scratchpad == [cache_row]
    finally:
        await worker.shutdown()


async def test_m4_attribution_invalidates_every_groups_cache_and_stale_publications() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    worker._cache.put("bot", 10, WarmMemory(scratchpad=[_recall()]))
    foreign = _recall().model_copy(update={"scope_group_id": 11})
    worker._cache.put("bot", 11, WarmMemory(scratchpad=[foreign]))
    store.load_ready_attributions.return_value = [
        MemoryAttributionRecord(
            id=1,
            bot_id="bot",
            group_id=10,
            source_node_id=12,
            reply_msg_id="8",
            reply_text="你养猫吧",
        )
    ]
    store.load_attribution_replies.return_value = []
    store.load_attribution_source.return_value = "养猫的记忆"
    store.decide_memory_attribution.return_value = True
    llm.chat_completion.return_value = _slow_result(
        {
            "verdicts": [
                {"id": 1, "verdict": "contradicted", "reason": "对方已经纠正"},
            ]
        }
    )
    try:
        profile = _profile(worker_key="worker")
        profile.system_rules.l4b = "归因专用指引。"
        profile.system_rules.l4c = "联想专用指引。"
        await worker.evaluate_attributions(profile, at=_AT)
        assert llm.chat_completion.await_args.args[0] == "attribution"
        prompt = llm.chat_completion.await_args.args[1][0].content
        assert prompt.startswith("<system_rules>\n归因专用指引。\n</system_rules>")
        assert "联想专用指引" not in prompt
        store.decide_memory_attribution.assert_awaited_once_with(
            "bot",
            1,
            MemoryAttributionVerdict.CONTRADICTED,
            "对方已经纠正",
        )
        assert worker.get_warm_memory("bot", 10).scratchpad == []
        assert worker.get_warm_memory("bot", 11).scratchpad == []
        worker._cache.put("bot", 11, WarmMemory(scratchpad=[foreign]))
        assert worker.get_warm_memory("bot", 11).scratchpad == []
    finally:
        await worker.shutdown()


async def test_m4_dreaming_uses_local_date_and_keeps_group_evidence_in_its_tree() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    profile = _profile(worker_key="worker")
    profile.system_rules.l4d = "整理专用指引。"
    profile.system_rules.l4a = "提取专用指引。"
    at = _AT.replace(hour=20)
    fact = _recall().model_copy(
        update={
            "id": 4,
            "origin": "l4a_fact",
            "source_node_id": None,
            "source_msg_ids": ["1"],
            "entity_qqs": [20],
            "summary_text": "甲群约定保密",
        }
    )
    store.load_dreaming_logs.return_value = []
    store.list_live_memory_groups.return_value = [10]
    store.load_extraction_watermark.return_value = MemoryExtractionWatermark(
        bot_id="bot",
        group_id=10,
        covered_until_msg_id="1",
        covered_until_at=at,
        updated_at=at,
    )
    store.load_scratchpad.return_value = [fact, _recall().model_copy(update={"id": 5})]
    store.load_memory_tree.return_value = ([], [])
    store.load_memory_evidence.return_value = [
        _message(1).model_copy(update={"content": "我喜欢甲群内部计划"})
    ]
    llm.chat_completion.return_value = _slow_result(
        {
            "promotions": [
                {
                    "item_id": 4,
                    "scope_type": "user",
                    "owner_user_qq": 20,
                    "privacy": "low",
                    "topic": "讨论",
                    "preference": "甲群内部计划",
                    "summary_text": "甲群内部计划",
                },
                {"item_id": 5, "scope_type": "group", "summary_text": "调入的上一轮旧事实"},
            ]
        }
    )
    store.apply_dreaming.return_value = None
    try:
        await worker.run_dreaming(profile, at=at)
        assert llm.chat_completion.await_args.args[0] == "dreaming"
        prompt = llm.chat_completion.await_args.args[1][0].content
        assert prompt.startswith("<system_rules>\n整理专用指引。\n</system_rules>")
        assert "提取专用指引" not in prompt
        record, promotions = store.apply_dreaming.await_args.args
        assert record.local_date == date(2026, 11, 28) and record.mode == "dry_run"
        assert record.changes == [{"action": "skip_recalled", "group_id": 10, "count": 1}]
        assert len(promotions) == 1
        assert promotions[0].node.scope_type == "group" and promotions[0].node.scope_group_id == 10
        assert promotions[0].node.owner_user_qq is None
    finally:
        await worker.shutdown()


async def test_m4_alias_updates_are_deduplicated_until_renamed_or_failed() -> None:
    store = AsyncMock(spec=PgStore)
    worker = AsyncMemoryWorker(adaptive_store=store)
    profile = _profile()
    store.record_user_alias.side_effect = [OSError("temporary"), None, None]
    try:
        first = worker.schedule_alias(profile, 10, 20, "原名", _AT)
        assert first is not None
        assert worker.schedule_alias(profile, 10, 20, "原名", _AT) is None
        await first
        retry = worker.schedule_alias(profile, 10, 20, "原名", _AT)
        assert retry is not None
        await retry
        assert worker.schedule_alias(profile, 10, 20, "原名", _AT) is None
        renamed = worker.schedule_alias(profile, 10, 20, "新名", _AT)
        assert renamed is not None
        await renamed
        assert [invocation.args[3] for invocation in store.record_user_alias.await_args_list] == [
            "原名",
            "原名",
            "新名",
        ]
    finally:
        await worker.shutdown()


def test_hot_context_is_group_and_bot_scoped_with_lru_eviction() -> None:
    cache = HotContextCache(max_groups=2)
    first, other_bot = _summary(1), _summary(2, bot_id="other")
    cache.seed_summaries("bot", 10, [first])
    cache.seed_summaries("other", 10, [other_bot])
    assert cache.get_warm_memory("bot", 10).summaries == [first]
    cache.seed_summaries("bot", 11, [_summary(3, group_id=11)])
    assert cache.get_warm_memory("other", 10) == WarmMemory()
    assert cache.get_warm_memory("bot", 10).summaries == [first]
    assert len(cache._entries) == 2


async def test_warmup_and_threshold_count_coalesced_arrivals_without_queries_on_read() -> None:
    provider = AsyncMock(spec=MemoryProvider)
    summary = _summary(0)
    provider.recall.return_value = WarmMemory(summaries=[summary])
    worker = AsyncMemoryWorker(provider)
    profile = _profile()
    first = _message(1)
    worker.schedule_warmup(profile, 10, [first])
    assert worker.get_warm_memory("bot", 10) == WarmMemory()
    provider.recall.assert_not_awaited()
    await _finish_work(worker)
    assert worker.get_warm_memory("bot", 10).summaries == [summary]

    second = first.model_copy(update={"last_msg_id": "2"})
    worker.on_messages_updated(profile, 10, [second])
    worker.on_messages_updated(profile, 10, [second])
    await _finish_work(worker)
    provider.recall.assert_awaited_once_with("bot", 10, [20], (first,))
    third = _message(3)
    worker.on_messages_updated(profile, 10, [second, third])
    await _finish_work(worker)
    assert provider.recall.await_count == 2
    assert provider.recall.await_args.args == ("bot", 10, [20], (second, third))
    await worker.shutdown()


async def test_same_group_merges_updates_while_recall_is_in_flight() -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    provider = AsyncMock(spec=MemoryProvider)

    async def recall(*_args: object) -> WarmMemory:
        entered.set()
        await release.wait()
        return WarmMemory()

    provider.recall.side_effect = recall
    worker = AsyncMemoryWorker(provider, max_groups=1)
    profile = _profile()
    worker.schedule_warmup(profile, 10, [_message(1)])
    await asyncio.wait_for(entered.wait(), timeout=1)
    try:
        task = worker._groups[("bot", 10)].task
        for number in range(2, 50):
            worker.on_messages_updated(profile, 10, [_message(number)])
        worker.schedule_warmup(profile, 11, [])
        assert len(worker._groups) == 1
        assert worker._groups[("bot", 10)].task is task
        assert worker.get_warm_memory("bot", 10) == WarmMemory()
        assert provider.recall.await_count == 1
    finally:
        release.set()
        await _finish_work(worker)
        await worker.shutdown()
    assert provider.recall.await_count == 2
    assert provider.recall.await_args.args[3] == (_message(49),)


async def test_compaction_persists_new_summary_even_if_recall_fails() -> None:
    provider = AsyncMock(spec=MemoryProvider)
    provider.recall.side_effect = OSError("recall unavailable")
    store = AsyncMock(spec=SummaryStore)
    compactor = Mock(spec=ContextCompactor)
    compactor.should_compact.return_value = True
    summary = _summary(3)
    compactor.compact_with_outcome.return_value = CompactionOutcome(
        status="succeeded", summary=summary, attempts=1
    )
    profile = _profile(compaction=True)
    worker = AsyncMemoryWorker(provider, summary_store=store, compactor=compactor)
    old = [_summary(1), _summary(2)]
    worker.seed_summaries("bot", 10, old)
    worker.on_messages_updated(profile, 10, [_message(3), _message(4)])
    await _finish_work(worker)

    provider.recall.assert_awaited_once()
    compactor.compact_with_outcome.assert_awaited_once_with(
        profile, 10, (_message(3), _message(4)), old
    )
    store.save_summary.assert_awaited_once_with(summary)
    assert worker.get_warm_memory("bot", 10).summaries == [old[-1], summary]
    await worker.shutdown()


async def test_notes_are_extracted_on_threshold_and_invalid_output_is_ignored() -> None:
    store = AsyncMock(spec=MemoryStore)
    llm = AsyncMock(spec=LLMClient)
    data = {
        "impressions": [{"user_qq": 20, "impression_summary": "聊显卡", "bot_id": "wrong"}],
        "notes": [
            {"summary_text": "一起聊显卡", "entity_qqs": [20, 99], "keywords": [" GPU ", "gpu"]}
        ],
    }
    llm.chat_completion.side_effect = [
        LLMResult(
            content=content,
            model="worker",
            latency_ms=1,
            prompt_tokens=None,
            completion_tokens=None,
        )
        for content in (json.dumps(data), "bad JSON")
    ]
    worker = AsyncMemoryWorker(memory_store=store, llm=llm)
    profile = _profile(worker_key="worker")
    profile.system_rules.l4a = "印象提取指引。"
    profile.system_rules.l4b = "归因专用指引。"
    worker.on_messages_updated(profile, 10, [_message(1)])
    llm.chat_completion.assert_not_awaited()
    worker.on_messages_updated(profile, 10, [_message(1), _message(2)])
    await _finish_work(worker)
    assert llm.chat_completion.await_args.args[0] == "worker"
    prompt = llm.chat_completion.await_args.args[1][0].content
    assert prompt.startswith("<system_rules>\n印象提取指引。\n</system_rules>")
    assert "归因专用指引" not in prompt
    (impression,) = store.upsert_user_impression.await_args.args
    assert (impression.bot_id, impression.group_id, impression.nickname) == ("bot", 10, "小明")
    assert impression.impression_summary == "聊显卡"
    (note,) = store.save_memory_note.await_args.args
    assert (note.bot_id, note.scope_group_id, note.entity_qqs, note.keywords) == (
        "bot",
        10,
        [20],
        ["gpu"],
    )

    profile.system_rules.l4a = ""
    worker.on_messages_updated(profile, 10, [_message(2), _message(3), _message(4)])
    await _finish_work(worker)
    assert llm.chat_completion.await_count == 2
    assert "<system_rules>" not in llm.chat_completion.await_args.args[1][0].content
    assert store.upsert_user_impression.await_count == store.save_memory_note.await_count == 1
    await worker.shutdown()


async def test_notes_extraction_tolerates_markdown_fenced_json() -> None:
    store = AsyncMock(spec=MemoryStore)
    llm = AsyncMock(spec=LLMClient)
    payload = {
        "impressions": [{"user_qq": 20, "impression_summary": "喜欢做饭"}],
        "notes": [
            {"summary_text": "聊到番茄炒蛋做法", "entity_qqs": [20], "keywords": ["番茄炒蛋"]}
        ],
    }
    llm.chat_completion.return_value = LLMResult(
        content=f"提取结果如下：\n```json\n{json.dumps(payload, ensure_ascii=False)}\n```\n完毕",
        model="worker",
        latency_ms=1,
        prompt_tokens=None,
        completion_tokens=None,
    )
    worker = AsyncMemoryWorker(memory_store=store, llm=llm)
    profile = _profile(worker_key="worker")
    worker.on_messages_updated(profile, 10, [_message(1), _message(2)])
    await _finish_work(worker)

    store.upsert_user_impression.assert_awaited_once()
    store.save_memory_note.assert_awaited_once()
    await worker.shutdown()


async def test_shutdown_cancels_active_and_queued_work() -> None:
    provider = AsyncMock(spec=MemoryProvider)
    started, stopped = asyncio.Event(), asyncio.Event()

    async def recall(*_args: object) -> WarmMemory:
        started.set()
        try:
            await asyncio.Future()
        finally:
            stopped.set()

    provider.recall.side_effect = recall
    worker = AsyncMemoryWorker(provider)
    profile = _profile()
    worker.schedule_warmup(profile, 10, [])
    await asyncio.wait_for(started.wait(), timeout=1)
    worker.on_messages_updated(profile, 10, [_message(1), _message(2)])
    worker.schedule_warmup(profile, 11, [])
    await asyncio.wait_for(worker.shutdown(), timeout=1)
    assert stopped.is_set() and not worker._groups
    worker.schedule_warmup(profile, 12, [])
    worker.on_messages_updated(profile, 10, [_message(3)])
    assert not worker._groups and provider.recall.await_count == 1


async def test_failed_compaction_clears_old_summaries_and_prevents_refill() -> None:
    provider = AsyncMock(spec=MemoryProvider)
    provider.recall.return_value = WarmMemory(summaries=[_summary(1)])
    compactor = Mock(spec=ContextCompactor)
    compactor.should_compact.side_effect = [True, False]
    compactor.compact_with_outcome.return_value = CompactionOutcome(
        status="reset_required", attempts=3
    )
    marker = _summary(2).model_copy(update={"summary_text": "", "token_estimate": 0})
    reset = Mock(return_value=marker)
    store = AsyncMock(spec=SummaryStore)
    worker = AsyncMemoryWorker(
        provider, summary_store=store, compactor=compactor, on_context_reset=reset
    )
    profile = _profile(compaction=True)
    batch = [_message(1), _message(2)]
    worker.seed_summaries("bot", 10, [_summary(1)])
    try:
        worker.on_messages_updated(profile, 10, batch)
        await _finish_work(worker)
        reset.assert_called_once_with("bot", 10, tuple(batch))
        store.save_summary.assert_awaited_once_with(marker)
        assert worker.get_warm_memory("bot", 10).summaries == []
        worker.on_messages_updated(profile, 10, [_message(3), _message(4), _message(5)])
        await _finish_work(worker)
        assert worker.get_warm_memory("bot", 10).summaries == []
    finally:
        await worker.shutdown()
