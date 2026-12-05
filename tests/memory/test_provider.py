import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

from runtime_config_fixture import runtime_config

from kairos.config import MemoryConfig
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
from kairos.protocols import AdaptiveMemoryStore, MemoryStore, SummaryStore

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
        store, None, adaptive_store=store, memory_config=runtime_config(MemoryConfig)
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
