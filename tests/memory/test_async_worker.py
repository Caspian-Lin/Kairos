import asyncio
import json
from datetime import UTC, date, datetime, timedelta
from unittest.mock import AsyncMock, Mock, call

import pytest
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, CompactionConfig, MemoryConfig
from kairos.memory import async_worker
from kairos.memory.async_worker import AsyncMemoryWorker, HotContextCache, _is_personal_preference
from kairos.memory.pg_store import PgStore
from kairos.models import (
    CompactionOutcome,
    ContextSummary,
    DreamingAuditRecord,
    InspirationItem,
    LLMResult,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryExtractionWatermark,
    MemoryRecallHit,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    WarmMemory,
)
from kairos.protocols import (
    AdaptiveMemoryProvider,
    ContextCompactor,
    EmbeddingClient,
    LLMClient,
    MemoryProvider,
    MemoryStore,
    SummaryStore,
)
from kairos.telemetry.trace_store import PipelineTraceStore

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


def _recall_hit() -> MemoryRecallHit:
    return MemoryRecallHit(
        node=MemoryTreeNode(
            id=12,
            bot_id="bot",
            scope_type="group",
            scope_group_id=10,
            node_type="leaf",
            title="养猫",
            summary_text=_recall().summary_text,
        ),
        path_cost=3,
    )


async def test_on_demand_recall_scopes_messages_and_preserves_hot_context() -> None:
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    worker = AsyncMemoryWorker(
        adaptive_store=AsyncMock(spec=PgStore), adaptive_providers={"bot": provider}
    )
    profile = _profile()
    trigger = _message(4).model_copy(update={"sender_qq": 24})
    other = _message(1)
    foreign = _message(3).model_copy(update={"group_id": 11, "sender_qq": 23})
    inspiration = InspirationItem(
        bot_id="bot",
        source="rss",
        external_id="1",
        summary="文章",
        score=1,
        created_at=datetime.now(UTC),
        expires_at=datetime.now(UTC) + timedelta(hours=1),
    )
    worker._cache.put("bot", 10, WarmMemory(summaries=[_summary(1)], inspirations=[inspiration]))
    recalled = _recall()
    provider.recall.return_value = WarmMemory(scratchpad=[recalled])
    try:
        memory = await worker.recall_on_demand(profile, 10, trigger, [other, foreign])
        provider.recall.assert_awaited_once_with(
            "bot", 10, [24, 20], [other, trigger], trigger_message=trigger
        )
        assert memory == WarmMemory(
            scratchpad=[recalled], summaries=[_summary(1)], inspirations=[inspiration]
        )
    finally:
        await worker.shutdown()


async def test_on_demand_timeout_and_reset_return_current_cache() -> None:
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    worker = AsyncMemoryWorker(
        adaptive_store=AsyncMock(spec=PgStore), adaptive_providers={"bot": provider}
    )
    profile = _profile()
    profile.memory.on_demand_timeout_seconds = 0.01
    trigger = _message(1)
    worker.seed_summaries("bot", 10, [_summary(1)])
    entered, unblock = asyncio.Event(), asyncio.Event()

    async def slow_recall(*args, **kwargs) -> WarmMemory:
        entered.set()
        await unblock.wait()
        return WarmMemory(scratchpad=[_recall()], summaries=[_summary(1)])

    provider.recall.side_effect = slow_recall
    try:
        warm = await worker.recall_on_demand(profile, 10, trigger, [trigger])
        assert entered.is_set() and warm.summaries == [_summary(1)] and not warm.scratchpad
        assert provider.recall.await_args.args[3] == [trigger]

        entered.clear()
        profile.memory.on_demand_timeout_seconds = 1
        task = asyncio.create_task(worker.recall_on_demand(profile, 10, trigger, []))
        await entered.wait()
        marker = _summary(2).model_copy(update={"summary_text": ""})
        await worker.reset_group("bot", 10, marker, clear_hot_memory=True)
        unblock.set()
        assert await task == WarmMemory()
    finally:
        await worker.shutdown()


async def test_deep_recall_expands_from_topic_directory_and_appends_hits() -> None:
    store, provider, llm = (
        AsyncMock(spec=PgStore),
        AsyncMock(spec=AdaptiveMemoryProvider),
        AsyncMock(spec=LLMClient),
    )
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store, adaptive_providers={"bot": provider})
    profile = _profile(worker_key="worker")
    hit = _recall_hit()
    topic = hit.node.model_copy(update={"id": 2, "node_type": "topic", "title": "猫咪照护"})
    archived_topic = topic.model_copy(update={"id": 3, "title": "旧话题", "status": "superseded"})
    store.load_memory_tree.return_value = ([hit.node, topic, archived_topic], [])
    recalled = _recall()
    store.append_scratchpad.return_value = [recalled]
    provider.recall_memory_tree.side_effect = [[], [hit]]
    llm.chat_completion.return_value = _slow_result({"queries": ["猫咪照护", "铲屎官"]})
    messages = [_message(1)]
    try:
        assert await worker.recall_deep(profile, 10, "毛孩子怎么养", messages) == [recalled]
        assert provider.recall_memory_tree.await_args_list == [
            call("bot", 10, [20], messages, deep_recall=True, query="毛孩子怎么养"),
            call("bot", 10, [20], messages, deep_recall=True, query="猫咪照护 铲屎官"),
        ]
        llm.chat_completion.assert_awaited_once()
        model, prompt = llm.chat_completion.await_args.args
        assert model == profile.association_model_key
        assert json.loads(prompt[-1].content) == {
            "query": "毛孩子怎么养",
            "topics": "猫咪照护（养猫的记忆）",
        }
        appended = store.append_scratchpad.await_args.args[2]
        assert [(item.source_node_id, item.origin) for item in appended] == [(12, "m2_recalled")]
        assert worker.get_warm_memory("bot", 10).scratchpad == [recalled]
    finally:
        await worker.shutdown()


@pytest.mark.parametrize(
    ("event", "slot", "stage", "response", "input_key"),
    [
        (
            "l4a",
            "worker",
            "memory_model",
            {
                "facts": [
                    {
                        "summary_text": "小明养猫",
                        "source_msg_ids": ["1"],
                        "cue_terms": ["猫"],
                        "entity_qqs": [20],
                    },
                    {"summary_text": "无证据", "source_msg_ids": ["unknown"]},
                ],
            },
            "evicted_messages",
        ),
        (
            "l4b",
            "attribution",
            "memory_model",
            {
                "verdicts": [{"id": 1, "verdict": "used_positive", "reason": "回复提及猫"}],
            },
            "reactions",
        ),
        ("l4c", "association", "memory_model", {"queries": ["猫粮"], "done": True}, "topics"),
        (
            "l4d",
            "dreaming",
            "dreaming_plan",
            {
                "promotions": [{"item_id": 4, "topic": "宠物", "summary_text": "小明养猫"}],
            },
            "facts",
        ),
    ],
)
async def test_background_memory_trace_keeps_details_and_llm_io(
    event,
    slot,
    stage,
    response,
    input_key,
    trace_router,
) -> None:
    raw_output = json.dumps(response, ensure_ascii=False)
    traces = PipelineTraceStore()
    store = AsyncMock(spec=PgStore)
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    profile = _profile(worker_key="worker")
    worker = AsyncMemoryWorker(
        llm=trace_router(slot, raw_output),
        adaptive_store=store,
        adaptive_providers={"bot": provider},
        trace_store=traces,
    )
    message = _message(1)
    fact = MemoryScratchpadItem(
        id=4,
        bot_id="bot",
        scope_group_id=10,
        origin="l4a_fact",
        summary_text="小明养猫",
        source_msg_ids=["1"],
        entity_qqs=[20],
    )
    topic = MemoryTreeNode(
        id=2,
        bot_id="bot",
        scope_type="group",
        scope_group_id=10,
        node_type="topic",
        title="宠物",
    )
    store.load_scratchpad.return_value = [fact]
    store.load_memory_tree.return_value = ([topic], [])
    store.append_scratchpad.side_effect = lambda _bot, _group, items, *_args, **_kwargs: items
    try:
        if event == "l4a":
            watermark = MemoryExtractionWatermark(
                bot_id="bot",
                group_id=10,
                covered_until_msg_id="1",
                covered_until_at=message.latest_at,
            )
            store.prepare_extraction.return_value = ([message], watermark)
            assert await worker.extract_epoch(profile, 10, [message])
        elif event == "l4b":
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
            store.load_attribution_source.return_value = fact.summary_text
            store.load_attribution_replies.return_value = [message]
            store.decide_memory_attribution.return_value = True
            await worker.evaluate_attributions(profile, at=_AT)
        elif event == "l4c":
            provider.recall_memory_tree.return_value = [
                MemoryRecallHit(
                    node=topic.model_copy(
                        update={
                            "id": 12,
                            "node_type": "leaf",
                            "summary_text": fact.summary_text,
                        }
                    ),
                    path_cost=4,
                )
            ]
            association = worker.schedule_association(profile, 10, "想想宠物", [message])
            assert association is not None
            await association
        else:
            store.load_dreaming_logs.return_value = []
            store.list_live_memory_groups.return_value = [10]
            store.load_unextracted_messages_page.return_value = []
            store.apply_dreaming.return_value = DreamingAuditRecord(
                bot_id="bot",
                local_date=_AT.date(),
                mode="dry_run",
                changes=[{"action": "promote", "scope_id": 10}],
            )
            assert await worker.run_dreaming(profile, at=_AT)
    finally:
        await worker.shutdown()

    (trace,) = traces.list_recent(event_type=event)
    details = {step.stage: step.detail for step in trace.steps}
    assert details[stage]["model_slot"] == slot
    (operation,) = [item for item in trace.operations if item["kind"] == "llm"]
    assert operation["stage"] == stage and operation["output"] == raw_output
    assert input_key in operation["request_context"]["turns"][-1]["content"]
    assert (operation["prompt_tokens"], operation["completion_tokens"]) == (27, 13)
    assert operation["attempts"][0]["response_json"]["choices"]
    if event == "l4a":
        assert details["memory_load"]["messages_preview"][0]["text"] == message.content
        assert details["memory_load"]["working_items"] == 1
        assert details[stage]["raw_facts_count"] == 2
        assert details[stage]["extracted_facts"] == [
            {
                "summary_text": "小明养猫",
                "cue_terms": ["猫"],
                "entity_qqs": [20],
                "corrected": False,
                "source_node_id": None,
            }
        ]
        assert details["memory_commit"] == {
            "facts": 1,
            "committed_previews": ["小明养猫"],
            "watermark_msg_id": "1",
        }
    elif event == "l4b":
        assert details["memory_load"]["cases_preview"] == [
            {
                "id": 1,
                "memory": "小明养猫",
                "reply": "你养猫吧",
                "reactions_count": 1,
            }
        ]
        assert details[stage]["verdicts"] == response["verdicts"]
        assert details["memory_commit"]["applied_counts"]["used_positive"] == 1
    elif event == "l4c":
        assert details["memory_load"]["hint"] == "想想宠物"
        assert details["memory_load"]["topics_count"] == details[stage]["hops_run"] == 1
        assert details[stage]["queries"] == ["猫粮"]
        assert details["memory_search"]["recalled_nodes"] == [
            {
                "node_id": 12,
                "title": "宠物",
                "summary_text": "小明养猫",
                "path_cost": 4,
            }
        ]
    else:
        assert details[stage]["group_ids"] == ["10"]
        assert details[stage]["promotions_count"] == 1
        assert details[stage]["promotions_preview"] == [
            {
                "group_id": "10",
                "topic": "宠物",
                "summary_text": "小明养猫",
                "scope_type": "group",
            }
        ]
        assert details["dreaming_commit"]["changes_preview"] == [
            {"action": "promote", "scope_id": 10}
        ]


async def test_m4_l4a_records_neutral_events_and_appends_on_eviction() -> None:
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
    store.append_scratchpad.return_value = [old_fact, old_note]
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
        assert "不要按 Bot 的兴趣" in messages[0].content
        assert "不要因事件只发生一次或已经结束而丢弃" in messages[0].content
        body = json.loads(messages[-1].content)
        assert {item["summary_text"] for item in body["working_memory"]} == {"养猫的记忆", "等图"}
        assert body["evicted_messages"][-1]["is_bot"] is True
        call = store.append_scratchpad.await_args
        assert call.kwargs == {"watermark": marker}
        assert len(call.args[2]) == 1
        assert body["evicted_messages"][-1]["time"] == "11-27 08:00"
        assert call.args[2][-1].source_msg_ids == ["2"]
        assert call.args[2][-1].origin == "l4a_fact"
        llm.chat_completion.return_value = _slow_result({"facts": [], "retain_ids": [4, 5]})
        await worker.extract_epoch(profile, 10, [_message(1)])
        assert store.append_scratchpad.await_args.args[2] == []
    finally:
        await worker.shutdown()


async def test_l4a_bounds_prompt_history_and_extracts_more_than_twelve_facts() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    profile = _profile(worker_key="worker")
    profile.memory.m1_max_items = 80
    evicted = _message(1).model_copy(update={"content": "甲" * 550})
    marker = MemoryExtractionWatermark(
        bot_id="bot",
        group_id=10,
        covered_until_msg_id=evicted.msg_id,
        covered_until_at=evicted.latest_at,
    )
    working = [
        _recall().model_copy(
            update={"id": index, "origin": "l4a_fact", "created_at": _AT + timedelta(seconds=index)}
        )
        for index in range(1, 120)
    ]
    store.prepare_extraction.return_value = ([evicted], marker)
    store.load_scratchpad.return_value = working
    store.append_scratchpad.return_value = working
    llm.chat_completion.return_value = _slow_result(
        {
            "retain_ids": [item.id for item in working],
            "facts": [
                {"summary_text": f"事实 {index}", "source_msg_ids": [evicted.msg_id]}
                for index in range(15)
            ],
        }
    )
    try:
        await worker.extract_epoch(profile, 10, [evicted])
        items = store.append_scratchpad.await_args.args[2]
        assert len(items) == 15
        assert all(item.origin == "l4a_fact" for item in items)
        system, user = llm.chat_completion.await_args.args[1]
        assert "facts 最多 24 条" in system.content
        data = json.loads(user.content)
        assert [item["id"] for item in data["working_memory"]] == list(range(119, 99, -1))
        assert len(data["evicted_messages"][0]["text"]) == 500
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
    store.load_unextracted_messages_page.return_value = []
    store.load_extraction_watermark.return_value = MemoryExtractionWatermark(
        bot_id="bot",
        group_id=10,
        covered_until_msg_id="1",
        covered_until_at=at,
        updated_at=at,
    )
    store.load_scratchpad.return_value = [
        fact,
        _recall().model_copy(update={"id": 5}),
        fact.model_copy(update={"id": 6, "summary_text": "晚上好"}),
        fact.model_copy(update={"id": 7, "corrected": True}),
    ]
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
            ],
            "drop_ids": [6, 7, 4, 5, 99],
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
        assert store.apply_dreaming.await_args.kwargs["dropped_scratchpad_ids"] == [(10, 6)]
    finally:
        await worker.shutdown()


async def test_m4_alias_updates_are_deduplicated_until_renamed_or_failed() -> None:
    store = AsyncMock(spec=PgStore)
    worker = AsyncMemoryWorker(adaptive_store=store)
    profile = _profile()
    profile.memory.isolation_mode = "scoped_shared"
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


async def test_dreaming_sweeps_same_day_tail_and_retries_each_group_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(async_worker, "_DREAMING_BACKOFF_SECONDS", (0, 0))
    store = AsyncMock(spec=PgStore)
    worker = AsyncMemoryWorker(adaptive_store=store)
    profile = _profile(worker_key="worker")
    at = _AT + timedelta(minutes=5)
    store.load_dreaming_logs.return_value = []
    store.list_live_memory_groups.return_value = [10, 11, 12]
    store.load_extraction_watermark.return_value = MemoryExtractionWatermark(
        bot_id="bot",
        group_id=10,
        covered_until_msg_id="1",
        covered_until_at=_message(1).latest_at,
        updated_at=_AT,
    )
    persisted = [_message(2)]
    group_11 = [_message(2).model_copy(update={"group_id": 11})]
    group_12 = [_message(2).model_copy(update={"group_id": 12})]
    stale_context = [_message(1)]
    store.load_unextracted_messages_page.side_effect = [persisted, group_11, []]
    store.prepare_extraction.return_value = (group_12, None)
    store.load_scratchpad.return_value = [
        _recall().model_copy(update={"id": 4, "origin": "l4a_fact"})
    ]
    extract = AsyncMock(side_effect=[TimeoutError(), None, OSError(), OSError(), OSError(), None])
    store.load_memory_tree.return_value = ([], [])
    plan = AsyncMock(side_effect=[TimeoutError(), ([], []), ([], [])])
    monkeypatch.setattr(worker, "extract_epoch", extract)
    monkeypatch.setattr(worker, "_plan_promotions", plan)
    try:
        await worker.run_dreaming(profile, {10: stale_context, 12: group_12}, at=at)
        assert [c.args[1:] for c in extract.await_args_list] == [
            (10, persisted),
            (10, persisted),
            (11, group_11),
            (11, group_11),
            (11, group_11),
            (12, group_12),
        ]
        assert [c.args[2] for c in plan.await_args_list] == [10, 10, 12]
        store.prepare_extraction.assert_awaited_once_with("bot", 12, group_12)
        store.apply_dreaming.assert_awaited_once()
    finally:
        await worker.shutdown()


async def test_dreaming_ranks_conflicts_and_embeds_promotions_in_active_mode() -> None:
    store, llm, client = (
        AsyncMock(spec=PgStore),
        AsyncMock(spec=LLMClient),
        AsyncMock(spec=EmbeddingClient),
    )
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store, embedding_clients={"bot": client})
    profile = _profile(worker_key="worker")
    profile.memory.dreaming_mode = "active"
    fact = _recall().model_copy(
        update={
            "id": 4,
            "summary_text": "活动更改到周二",
            "cue_terms": ["聚会"],
            "entity_qqs": [20],
        }
    )
    template = _recall_hit().node
    conflict = template.model_copy(
        update={"id": 1, "summary_text": "周五见面", "embedding_json": [1, 0], "updated_at": _AT}
    )
    lexical = template.model_copy(update={"id": 2, "cue_terms": ["聚会"], "updated_at": _AT})
    leaves = [
        template.model_copy(
            update={
                "id": i,
                "summary_text": "猫咪",
                "embedding_json": [0, 1],
                "updated_at": _AT + timedelta(days=1),
            }
        )
        for i in range(3, 33)
    ]
    deleted = conflict.model_copy(update={"id": 33, "status": "superseded", "cue_terms": ["聚会"]})
    topic = template.model_copy(
        update={"id": 34, "node_type": "topic", "title": "活动", "summary_text": "聚会安排"}
    )
    nodes = [conflict, lexical, *leaves, deleted, topic]
    edges = [MemoryTreeEdge(bot_id="bot", parent_id=34, child_id=1)]
    client.embed.side_effect = [[[1, 0]], [[0.9, 0.1], [0.1, 0.9]]]
    llm.chat_completion.return_value = _slow_result(
        {
            "promotions": [
                {
                    "item_id": 4,
                    "summary_text": "周二见面",
                    "topic": "活动",
                    "topic_summary": "平日线下聚会",
                    "cue_terms": ["聚会", "线下"],
                    "related_node_id": 1,
                    "update_mode": "supersede",
                }
            ]
        }
    )
    try:
        (promotion,), drops = await worker._plan_promotions(
            store, profile, 10, [fact], _AT, nodes, edges
        )
        assert not drops
        data = json.loads(llm.chat_completion.await_args.args[1][-1].content)
        assert len(data["group_tree"]) == 24
        assert [row["id"] for row in data["group_tree"][:2]] == [1, 2]
        assert all(row["id"] != 33 for row in data["group_tree"])
        assert data["existing_topics"] == [
            {"title": "活动", "summary_text": "聚会安排", "leaf_count": 1}
        ]
        assert promotion.related_node_id == promotion.supersedes_node_id == conflict.id
        assert promotion.node.embedding_json == [0.9, 0.1]
        assert promotion.topic_summary == "平日线下聚会"
        assert promotion.topic_embedding == [0.1, 0.9]
        assert client.embed.await_args_list == [
            call(["活动更改到周二 聚会"]),
            call(["活动 周二见面 聚会 线下", "活动 平日线下聚会"]),
        ]

        client.embed.reset_mock()
        profile.memory.dreaming_mode = "dry_run"
        (dry,), _ = await worker._plan_promotions(store, profile, 10, [fact], _AT, nodes, edges)
        assert dry.node.embedding_json is None
        client.embed.assert_not_called()
    finally:
        await worker.shutdown()


@pytest.mark.parametrize(
    ("text", "preference", "updates", "allowed"),
    [
        ("说起来，我周末最喜欢和朋友打桌游。", "桌游", {}, True),
        ("对了，其实我平时挺爱喝手冲咖啡的，尤其偏爱浅烘耶加雪菲。", "手冲咖啡", {}, True),
        ("对了，其实我平时挺爱喝手冲咖啡的，尤其偏爱浅烘耶加雪菲。", "浅烘耶加雪菲", {}, True),
        ("我其实是个胶片摄影控", "胶片摄影", {}, True),
        ("These days I'm really into SOURDOUGH baking.", "sourdough", {}, True),
        ("My favorite drink is green tea!", "green tea", {}, True),
        ("I hear that she loves green tea.", "green tea", {}, False),
        ("我知道小王喜欢桌游", "桌游", {}, False),
        ("我喜欢咖啡，他喜欢桌游", "桌游", {}, False),
        ("我习惯用这个电话123456789", "电话123456789", {}, False),
        ("我喜欢桌游", "桌游", {"sender_qq": 99}, False),
        ("我喜欢桌游", "桌游", {"is_peer_bot": True}, False),
    ],
)
def test_personal_preference_needs_owner_statement_and_low_sensitivity(
    text: str,
    preference: str,
    updates: dict,
    allowed: bool,
) -> None:
    message = _message(1).model_copy(update={"content": text, **updates})
    assert _is_personal_preference(20, preference, [message]) is allowed


async def test_idle_extraction_debounces_on_humans_and_cancels_on_reset_and_shutdown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = AsyncMock(spec=PgStore)
    worker = AsyncMemoryWorker(adaptive_store=store)
    profile = _profile(worker_key="worker")
    profile.memory.idle_extract_seconds = 0.01
    profile.memory.idle_extract_min_messages = 2
    messages = [_message(1), _message(2)]
    store.load_unextracted_messages.side_effect = [[_message(1)], messages]
    extract = AsyncMock()
    monkeypatch.setattr(worker, "extract_epoch", extract)
    try:
        worker.on_messages_updated(profile, 10, messages[:1])
        state = worker._groups["bot", 10]
        first = state.idle_task
        assert first is not None
        await first
        extract.assert_not_awaited()

        worker.on_messages_updated(profile, 10, messages)
        second = state.idle_task
        assert second is not None
        human = _message(3)
        worker.on_messages_updated(profile, 10, [*messages, human])
        idle = state.idle_task
        assert idle is not None and idle is not second
        with pytest.raises(asyncio.CancelledError):
            await second
        bot = _message(4).model_copy(update={"is_bot": True})
        worker.on_messages_updated(profile, 10, [*messages, human, bot])
        assert state.idle_task is idle
        await idle
        extract.assert_awaited_once_with(profile, 10, messages)

        profile.memory.idle_extract_seconds = 10
        worker.on_messages_updated(profile, 10, [_message(5)])
        reset_timer = state.idle_task
        assert reset_timer is not None
        await worker.reset_group("bot", 10, _summary(5).model_copy(update={"summary_text": ""}))
        with pytest.raises(asyncio.CancelledError):
            await reset_timer
        assert state.idle_task is None
        worker.on_messages_updated(profile, 10, [_message(6)])
        shutdown_timer = state.idle_task
        assert shutdown_timer is not None
        await worker.shutdown()
        assert shutdown_timer.cancelled() and store.load_unextracted_messages.await_count == 2
    finally:
        await worker.shutdown()


async def test_l4c_association_supports_multi_hop_reasoning_until_done() -> None:
    store, llm = AsyncMock(spec=PgStore), AsyncMock(spec=LLMClient)
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store, adaptive_providers={"bot": provider})
    profile = _profile(worker_key="worker")
    profile.memory.associative_hint_max_chars = 80
    store.load_memory_tree.return_value = ([], [])
    hop1_node = MemoryTreeNode(
        id=21,
        bot_id="bot",
        scope_type="group",
        scope_group_id=10,
        node_type="leaf",
        title="密室预约",
        summary_text="上周密室是老张订的",
    )
    hop2_node = MemoryTreeNode(
        id=22,
        bot_id="bot",
        scope_type="group",
        scope_group_id=10,
        node_type="leaf",
        title="老张偏好",
        summary_text="老张喜欢推理本且预算 180",
    )
    llm.chat_completion.side_effect = [
        _slow_result({"queries": ["密室"], "done": False}),
        _slow_result({"queries": ["老张 推理本"], "done": True}),
    ]
    provider.recall_memory_tree.side_effect = [
        [MemoryRecallHit(node=hop1_node, path_cost=2.0)],
        [MemoryRecallHit(node=hop2_node, path_cost=3.0)],
    ]
    saved = [
        _recall().model_copy(update={"source_node_id": 21, "origin": "l4c_assoc"}),
        _recall().model_copy(update={"source_node_id": 22, "origin": "l4c_assoc"}),
    ]
    store.append_scratchpad.return_value = saved
    try:
        task = worker.schedule_association(
            profile, 10, "密室谁订的 顺便想想他的偏好", [_message(3)]
        )
        assert task is not None
        await task
        assert llm.chat_completion.await_count == 2
        hop2_payload = json.loads(llm.chat_completion.await_args_list[1].args[1][1].content)
        assert hop2_payload["hop"] == 2
        assert hop2_payload["found_so_far"][0]["title"] == "密室预约"
        appended = store.append_scratchpad.await_args.args[2]
        assert [item.source_node_id for item in appended] == [21, 22]
        assert all(item.origin == "l4c_assoc" for item in appended)
    finally:
        await worker.shutdown()


async def test_recall_deep_falls_back_to_verbatim_group_archive_when_tree_misses() -> None:
    store = AsyncMock(spec=PgStore)
    provider = AsyncMock(spec=AdaptiveMemoryProvider)
    worker = AsyncMemoryWorker(adaptive_store=store, adaptive_providers={"bot": provider})
    profile = _profile()
    provider.recall_memory_tree.return_value = []
    archived_msg = _message(99).model_copy(update={"content": "接头口令是 苔鲸-47Q9"})
    store.search_group_messages.return_value = [archived_msg]
    archive_scratch = MemoryScratchpadItem(
        id=77,
        bot_id="bot",
        scope_group_id=10,
        origin="m2_recalled",
        source_msg_ids=["99"],
        summary_text="[历史原话 11-27 00:00] U1:小明: 接头口令是 苔鲸-47Q9",
    )
    store.append_scratchpad.return_value = [archive_scratch]
    try:
        recalled = await worker.recall_deep(profile, 10, "苔鲸-47Q9 接头口令", [_message(1)])
        assert len(recalled) == 1
        assert "苔鲸-47Q9" in recalled[0].summary_text
        store.search_group_messages.assert_awaited_once()
    finally:
        await worker.shutdown()
