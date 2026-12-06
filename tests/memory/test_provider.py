import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

from runtime_config_fixture import runtime_config

from kairos.config import MemoryConfig
from kairos.memory.pg_store import PgStore
from kairos.memory.provider import (
    PgMemoryProvider,
    bound_scratchpad,
    extract_keywords,
    render_scratchpad,
)
from kairos.models import (
    ContextSummary,
    MemoryNote,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    UserGlobalProfile,
    UserImpression,
    WarmMemory,
)
from kairos.protocols import AdaptiveMemoryStore, EmbeddingClient, MemoryStore, SummaryStore

_AT = datetime(2026, 11, 27, tzinfo=UTC)


def _message(text: str) -> NormalizedMessage:
    return NormalizedMessage(
        bot_id="bot",
        group_id=200,
        msg_id="1",
        last_msg_id="1",
        sender_qq=10,
        sender_alias="U1:小明",
        content=text,
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        created_at=_AT,
        latest_at=_AT,
    )


def test_extract_keywords_supports_chinese_and_english_stop_words() -> None:
    messages = [_message("我今天在聊 显卡，和显卡有关。 The RISC-V and riscv group.")]
    result = extract_keywords(messages, max_keywords=3)
    assert len(result) == 3
    assert result[0] == "显卡"
    assert "risc-v" in result
    assert not {"今天", "the", "and"}.intersection(result)
    assert extract_keywords([_message("我们怎么了 the and")], 0) == []


def test_trigger_keywords_outrank_repeated_chatter_and_filter_greetings() -> None:
    trigger = _message("晚上好！差不多准备提前开场，跑团吗？")
    chatter = _message("早上好 哈哈 收到 明白了 好的 嗯嗯 先等 到齐 显卡 显卡 显卡").model_copy(
        update={"last_msg_id": "2"}
    )
    assert extract_keywords([chatter] * 10, trigger_message=trigger) == ["跑团", "显卡"]


async def test_adaptive_recall_uses_trigger_embedding_for_paraphrase_and_fails_open() -> None:
    store = AsyncMock(spec=PgStore)
    client = AsyncMock(spec=EmbeddingClient)
    root = MemoryTreeNode(
        id=1, bot_id="bot", scope_type="group", scope_group_id=200, node_type="root", title="root"
    )
    semantic = root.model_copy(
        update={"id": 2, "node_type": "leaf", "summary_text": "红队夺冠", "embedding_json": [1, 0]}
    )
    lexical = semantic.model_copy(
        update={"id": 3, "summary_text": "赛事成绩今晚公布", "embedding_json": [0, 1]}
    )
    unrelated = semantic.model_copy(
        update={"id": 4, "summary_text": "图书馆闭馆", "embedding_json": [0.4, 1]}
    )
    store.load_memory_tree_candidates.return_value = (
        [root, semantic, lexical, unrelated],
        [MemoryTreeEdge(bot_id="bot", parent_id=1, child_id=i) for i in (2, 3, 4)],
    )
    store.load_global_profiles.return_value = []
    store.load_scratchpad.return_value = []
    store.append_scratchpad.return_value = []
    client.embed.return_value = [[1, 0]]
    provider = PgMemoryProvider(
        None,
        None,
        adaptive_store=store,
        memory_config=runtime_config(MemoryConfig),
        embedding_client=client,
    )
    trigger = _message("想看看之前的赛事成绩")

    await provider.recall("bot", 200, [], [], trigger_message=trigger)

    client.embed.assert_awaited_once_with([trigger.content])
    candidate_call = store.load_memory_tree_candidates.await_args
    assert candidate_call.args == ("bot", "group", 200)
    assert candidate_call.kwargs["has_embedding_query"] is True
    items = store.append_scratchpad.await_args.args[2]
    assert [item.source_node_id for item in items] == [semantic.id, lexical.id]
    assert all(item.origin == "m2_recalled" for item in items)
    store.load_memory_tree.assert_not_called()

    client.embed.side_effect = OSError("embedding offline")
    hits = await provider.recall_memory_tree("bot", 200, [], [], trigger_message=trigger)
    assert [hit.node.id for hit in hits] == [lexical.id]
    assert store.load_memory_tree_candidates.await_args.kwargs["has_embedding_query"] is False

    store.load_memory_tree.return_value = store.load_memory_tree_candidates.return_value
    store.load_memory_tree_candidates.side_effect = NotImplementedError
    hits = await provider.recall_memory_tree("bot", 200, [], [], trigger_message=trigger)
    assert [hit.node.id for hit in hits] == [lexical.id]
    store.load_memory_tree.assert_awaited_once_with("bot", "group", 200)


async def test_continuous_rerank_can_beat_stronger_lexical_hit_with_hot_shortcut() -> None:
    store = AsyncMock(spec=AdaptiveMemoryStore)
    root = MemoryTreeNode(
        id=1, bot_id="bot", scope_type="group", scope_group_id=200, node_type="root", title="根"
    )
    topic = root.model_copy(update={"id": 2, "node_type": "topic", "cue_terms": ["显卡"]})
    hot = root.model_copy(
        update={"id": 3, "node_type": "leaf", "status": "hot_shortcut", "summary_text": "升级预算"}
    )
    cold = hot.model_copy(update={"id": 4, "status": "active", "summary_text": "显卡升级预算"})
    store.load_memory_tree.return_value = (
        [root, topic, hot, cold],
        [
            MemoryTreeEdge(bot_id="bot", parent_id=1, child_id=2, edge_cost=12),
            MemoryTreeEdge(bot_id="bot", parent_id=2, child_id=3, edge_cost=3),
            MemoryTreeEdge(
                bot_id="bot", parent_id=1, child_id=3, edge_cost=0.8, edge_kind="shortcut"
            ),
            MemoryTreeEdge(bot_id="bot", parent_id=1, child_id=4, edge_cost=8.5),
        ],
    )
    provider = PgMemoryProvider(
        None, None, adaptive_store=store, memory_config=runtime_config(MemoryConfig)
    )
    hits = await provider.recall_memory_tree("bot", 200, [], [], query="显卡 预算")
    assert [(hit.node.id, hit.path_cost) for hit in hits] == [(3, 0.8), (4, 8.5)]
    assert [
        hit.node.id for hit in await provider.recall_memory_tree("bot", 200, [], [], query="显卡")
    ] == [4, 3]


async def test_topic_summary_can_win_on_dense_recall_but_is_skipped_after_its_leaf() -> None:
    store = AsyncMock(spec=AdaptiveMemoryStore)
    embedding = AsyncMock(spec=EmbeddingClient)
    root = MemoryTreeNode(
        id=1, bot_id="bot", scope_type="group", scope_group_id=200, node_type="root", title="记忆"
    )
    summary = root.model_copy(
        update={
            "id": 2,
            "node_type": "topic",
            "title": "放映会",
            "summary_text": "电影活动由成员轮流组织",
            "embedding_json": [1.0, 0.0],
        }
    )
    leaf = root.model_copy(
        update={
            "id": 3,
            "node_type": "leaf",
            "summary_text": "周日放映纪录片",
            "embedding_json": [0.0, 1.0],
        }
    )
    other = summary.model_copy(update={"id": 4, "title": "电影讨论"})
    store.load_memory_tree.return_value = (
        [root, summary, leaf, other],
        [
            MemoryTreeEdge(bot_id="bot", parent_id=parent, child_id=child)
            for parent, child in [(1, 2), (2, 3), (1, 4)]
        ],
    )
    provider = PgMemoryProvider(
        None,
        None,
        adaptive_store=store,
        memory_config=runtime_config(MemoryConfig),
        embedding_client=embedding,
    )
    embedding.embed.return_value = [[1.0, 0.0]]
    broad = await provider.recall_memory_tree("bot", 200, [], [], query="weekly schedule")
    assert [(hit.node.id, hit.path_cost) for hit in broad] == [(2, 2.0), (4, 2.0)]
    embedding.embed.return_value = [[0.6, 0.8]]
    detail = await provider.recall_memory_tree("bot", 200, [], [], query="纪录片")
    assert [hit.node.id for hit in detail] == [3, 4]


async def test_recall_collects_sources_concurrently_and_applies_limits() -> None:
    store = AsyncMock(spec=MemoryStore)
    summaries = AsyncMock(spec=SummaryStore)
    impression = UserImpression(
        bot_id="bot",
        group_id=200,
        user_qq=10,
        nickname="小明",
        impression_summary="关注 GPU",
        updated_at=_AT,
    )
    note = MemoryNote(
        bot_id="bot",
        scope_group_id=200,
        entity_qqs=[10],
        summary_text="讨论 GPU",
        keywords=["gpu"],
        created_at=_AT,
    )
    summary = ContextSummary(
        bot_id="bot",
        group_id=200,
        summary_text="历史摘要",
        covered_until_msg_id="0",
        covered_until_at=_AT,
        token_estimate=4,
        created_at=_AT,
    )
    ready = asyncio.Event()
    starts: list[str] = []

    async def query(name: str, value: object) -> list[object]:
        starts.append(name)
        if len(starts) == 3:
            ready.set()
        await ready.wait()
        return [value, value]

    async def impressions(*_args: object) -> list[object]:
        return await query("impressions", impression)

    async def notes(*_args: object) -> list[object]:
        return await query("notes", note)

    async def history(*_args: object) -> list[object]:
        return await query("summaries", summary)

    store.load_user_impressions.side_effect = impressions
    store.recall_memory_notes.side_effect = notes
    summaries.load_recent_summaries.side_effect = history
    provider = PgMemoryProvider(
        store,
        summaries,
        max_impressions_recalled=1,
        max_notes_recalled=1,
        max_persisted_summaries=1,
    )
    async with asyncio.timeout(1):
        memory = await provider.recall("bot", 200, [10, 10, 20], [_message("The GPU GPU")])

    assert memory == WarmMemory(impressions=[impression], notes=[note], summaries=[summary])
    store.load_user_impressions.assert_awaited_once_with("bot", 200, [10])
    store.recall_memory_notes.assert_awaited_once_with("bot", 200, ["gpu"], "The GPU GPU", 1)
    summaries.load_recent_summaries.assert_awaited_once_with("bot", 200, 1)


async def test_source_failure_returns_only_that_empty_subset() -> None:
    store = AsyncMock(spec=MemoryStore)
    store.load_user_impressions.side_effect = OSError("unavailable")
    note = MemoryNote(
        bot_id="bot",
        scope_group_id=200,
        entity_qqs=[10],
        summary_text="讨论 GPU",
        keywords=["gpu"],
        created_at=_AT,
    )
    store.recall_memory_notes.return_value = [note]
    assert await PgMemoryProvider(store, None).recall(
        "bot", 200, [10], [_message("GPU")]
    ) == WarmMemory(notes=[note])


async def test_disabled_limits_avoid_unnecessary_queries() -> None:
    store = AsyncMock(spec=MemoryStore)
    provider = PgMemoryProvider(store, None, max_impressions_recalled=0, max_notes_recalled=0)
    assert await provider.recall("bot", 200, [10], [_message("显卡")]) == WarmMemory()
    assert store.mock_calls == []


async def test_adaptive_best_first_uses_budget_and_never_traverses_foreign_scope() -> None:
    store = AsyncMock(spec=AdaptiveMemoryStore)
    root = MemoryTreeNode(
        id=1, bot_id="bot", scope_type="group", scope_group_id=200, node_type="root", title="根"
    )
    leaf = root.model_copy(update={"id": 2, "node_type": "leaf", "summary_text": "旧显卡"})
    foreign = leaf.model_copy(update={"id": 3, "scope_group_id": 201, "summary_text": "显卡秘密"})
    shortcut = MemoryTreeEdge(
        bot_id="bot", parent_id=1, child_id=3, edge_cost=0.8, edge_kind="shortcut"
    )
    cold = MemoryTreeEdge(bot_id="bot", parent_id=1, child_id=2, edge_cost=12)
    store.load_memory_tree.return_value = ([root, leaf, foreign], [shortcut, cold])
    provider = PgMemoryProvider(
        store, None, adaptive_store=store, memory_config=runtime_config(MemoryConfig)
    )
    msg = _message("昨天说的显卡")
    assert not await provider.recall_memory_tree("bot", 200, [], [msg])
    (deep,) = await provider.recall_memory_tree("bot", 200, [], [msg], deep_recall=True)
    assert deep.node == leaf and deep.path_cost == 12
    store.append_scratchpad.assert_not_called()
    store.save_memory_edge.assert_not_called()


async def test_adaptive_impressions_use_requested_groups_name_even_with_mixed_history() -> None:
    store = AsyncMock(spec=AdaptiveMemoryStore)
    store.load_user_impressions.return_value = []
    store.load_scratchpad.return_value = []
    store.load_memory_tree.return_value = ([], [])
    store.load_global_profiles.return_value = [
        UserGlobalProfile(
            bot_id="bot",
            user_qq=10,
            primary_alias="外群昵称",
            global_traits_summary="喜欢显卡",
        )
    ]
    provider = PgMemoryProvider(
        store,
        None,
        adaptive_store=store,
        memory_config=runtime_config(MemoryConfig, isolation_mode="scoped_shared"),
    )
    msg = _message("显卡")
    foreign = msg.model_copy(update={"group_id": 201, "sender_alias": "外群昵称"})
    memory = await provider.recall("bot", 200, [10], [msg, foreign])
    assert memory.impressions[0].nickname == "小明"
    assert memory.impressions[0].impression_summary == "喜欢显卡"


def test_scratchpad_budget_expiry_and_current_group_rendering() -> None:
    now = datetime.now(UTC)
    note = MemoryScratchpadItem(
        bot_id="bot", scope_group_id=200, origin="l2_note", summary_text="跟进"
    )
    recalled = note.model_copy(
        update={"origin": "m2_recalled", "summary_text": "喜欢显卡", "owner_user_qq": 10}
    )
    expired = note.model_copy(
        update={"expires_at": now - timedelta(seconds=1), "summary_text": "过期"}
    )
    big = recalled.model_copy(update={"owner_user_qq": None, "summary_text": "甲" * 601})
    active = note.model_copy(
        update={"origin": "l4a_fact", "source_msg_ids": ["1"], "summary_text": "留在 M0"}
    )
    config = runtime_config(MemoryConfig)
    assert big not in bound_scratchpad([note, recalled, big], config)
    rendered = render_scratchpad([note, recalled, expired, active], [_message("显卡")], config)
    assert [item.summary_text for item in rendered] == ["跟进", "U1:小明：喜欢显卡"]
    assert recalled.summary_text == "喜欢显卡"


async def test_recall_memory_tree_uses_bm25_idf_and_code_tokens_over_common_words() -> None:
    store = AsyncMock(spec=AdaptiveMemoryStore)
    root = MemoryTreeNode(
        id=1, bot_id="bot", scope_type="group", scope_group_id=200, node_type="root", title="根"
    )
    decoys = [
        root.model_copy(
            update={
                "id": i,
                "node_type": "leaf",
                "title": "群聊活动",
                "summary_text": f"群里周末活动安排第{i}次记录",
                "cue_terms": ["群里", "活动", "安排"],
            }
        )
        for i in range(2, 12)
    ]
    target = root.model_copy(
        update={
            "id": 99,
            "node_type": "leaf",
            "title": "硬件清单",
            "summary_text": "群友计划购买 RTX 5080，接头口令 苔鲸-47Q9",
            "cue_terms": ["5080", "苔鲸-47Q9"],
        }
    )
    nodes = [root, *decoys, target]
    edges = [
        MemoryTreeEdge(bot_id="bot", parent_id=1, child_id=node.id or 0)
        for node in (*decoys, target)
    ]
    store.load_memory_tree.return_value = (nodes, edges)
    provider = PgMemoryProvider(
        None, None, adaptive_store=store, memory_config=runtime_config(MemoryConfig)
    )

    hits = await provider.recall_memory_tree(
        "bot",
        200,
        [],
        [_message("群里周末活动安排里说的 5080 和 苔鲸-47Q9 是什么？")],
        trigger_message=_message("群里周末活动安排里说的 5080 和 苔鲸-47Q9 是什么？"),
    )
    assert hits
    assert hits[0].node.id == target.id
