from runtime_config_fixture import runtime_config

"""Storage contracts for mocked asyncpg and a migrated test database."""

import asyncio
import json
import os
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import sqlalchemy as sa
from alembic.command import downgrade, upgrade
from alembic.config import Config
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from kairos.config import BotProfile, MemoryConfig, PostgresConfig
from kairos.memory.async_worker import AsyncMemoryWorker
from kairos.memory.pg_store import (
    MAX_ACTIVE_LEAVES_PER_TOPIC,
    MIN_RETAINED_LEAVES_PER_TOPIC,
    MemoryPromotion,
    PgStore,
)
from kairos.memory.provider import PgMemoryProvider, memory_path_costs
from kairos.models import (
    AuditRecord,
    ContextSummary,
    DreamingAuditRecord,
    EmojiCatalogEntry,
    GroupEmojiStats,
    InspirationItem,
    InspirationStatus,
    LLMResult,
    MediaAsset,
    MemoryAttributionRecord,
    MemoryAttributionVerdict,
    MemoryNote,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    UserImpression,
)
from kairos.protocols import EmbeddingClient, LLMClient
from kairos.runtime.group_session import GroupSession

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_MOCK_DSN = "postgresql://example.invalid/kairos"
_ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"


@pytest.fixture
async def m4_store() -> AsyncIterator[tuple[PgStore, str]]:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")
    bot_id = f"m4_{uuid4().hex}"
    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=4))
    await store.connect()
    try:
        yield store, bot_id
    finally:
        for table in (
            "inspiration_group_deliveries",
            "inspiration_queue",
            "media_group_usage",
            "media_assets",
            "memory_dreaming_logs",
            "memory_extraction_watermarks",
            "memory_attribution_log",
            "memory_scratchpad",
            "memory_tree_edges",
            "memory_tree_nodes",
            "reaction_emoji_catalog",
            "group_emoji_stats",
            "user_global_profiles",
            "user_impressions",
            "group_messages",
        ):
            await store._connected_pool().execute(f"DELETE FROM {table} WHERE bot_id = $1", bot_id)
        await store.close()


async def _leaf(
    store: PgStore,
    bot_id: str,
    text: str,
    *,
    group_id: int | None = 200,
    owner: int | None = None,
    cost: float = 2.0,
    created_at: datetime = _NOW,
) -> tuple[int, MemoryTreeNode]:
    scope = "user" if owner is not None else "group"
    root = await store.save_memory_node(
        MemoryTreeNode(
            bot_id=bot_id,
            scope_type=scope,
            scope_group_id=group_id,
            owner_user_qq=owner,
            node_type="root",
            title="记忆",
            created_at=created_at,
        )
    )
    leaf = await store.save_memory_node(
        MemoryTreeNode(
            bot_id=bot_id,
            scope_type=scope,
            scope_group_id=group_id,
            owner_user_qq=owner,
            node_type="leaf",
            title=text,
            summary_text=text,
            created_at=created_at,
        )
    )
    assert root.id is not None and leaf.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(
            bot_id=bot_id,
            parent_id=root.id,
            child_id=leaf.id,
            edge_cost=cost,
        )
    )
    return root.id, leaf


@pytest.mark.pg
async def test_candidate_read_filters_large_trees_and_preserves_exact_paths(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    root_id, hidden = await _leaf(store, bot_id, "unrelated")
    topic = await store.save_memory_node(
        hidden.model_copy(update={"id": None, "node_type": "topic", "title": "hiking"})
    )
    ancestor = await store.save_memory_node(
        topic.model_copy(update={"id": None, "title": "outdoors"})
    )
    assert ancestor.id is not None and topic.id is not None
    for parent, child, cost, kind in [
        (root_id, ancestor.id, 3, "hierarchy"),
        (root_id, ancestor.id, 0.8, "shortcut"),
        (ancestor.id, topic.id, 1, "hierarchy"),
    ]:
        await store.save_memory_edge(
            MemoryTreeEdge(
                bot_id=bot_id, parent_id=parent, child_id=child, edge_cost=cost, edge_kind=kind
            )
        )

    async def add(text: str, *, under_topic: bool = False, **updates: object) -> MemoryTreeNode:
        leaf = await store.save_memory_node(
            hidden.model_copy(update={"id": None, "title": "fact", "summary_text": text, **updates})
        )
        assert leaf.id is not None
        await store.save_memory_edge(
            MemoryTreeEdge(
                bot_id=bot_id, parent_id=topic.id if under_topic else root_id, child_id=leaf.id
            )
        )
        return leaf

    topic_hit = await add("Meeting at seven", under_topic=True)
    term_hit = await add("Bought a stove", cue_terms=["camping"])
    summary_hit = await add("Bought a hiking backpack")
    entity_hit = await add("Made green tea", entity_qqs=[20])
    oldest_vector = await add("Red team won", embedding_json=[1, 0], updated_at=_NOW)
    recent_vector = await add(
        "Blue team won", embedding_json=[1, 0], updated_at=_NOW + timedelta(days=1)
    )
    high_utility = await add("Yellow team won", embedding_json=[1, 0], utility_score=3)
    old = await add("hiking", status="folded_archive")
    superseded = await add("hiking", status="superseded")
    _, foreign = await _leaf(store, bot_id, "hiking", group_id=201)
    full = await store.load_memory_tree(bot_id, "group", 200)
    all_candidates = await store.load_memory_tree_candidates(bot_id, "group", 200)
    assert {node.id for node in all_candidates[0]} == {node.id for node in full[0]} - {
        old.id,
        superseded.id,
    }

    nodes, edges = await store.load_memory_tree_candidates(
        bot_id,
        "group",
        200,
        terms=["hiking", "camping"],
        entity_qqs=[20],
        has_embedding_query=True,
        max_leaves=2,
    )
    assert {node.id for node in nodes} == {
        root_id,
        ancestor.id,
        topic.id,
        topic_hit.id,
        term_hit.id,
        summary_hit.id,
        entity_hit.id,
        recent_vector.id,
        high_utility.id,
    }
    expected = memory_path_costs(*full, 30)
    costs = memory_path_costs(nodes, edges, 30)
    assert costs == {node.id: expected[node.id] for node in nodes}
    assert costs[topic_hit.id] == pytest.approx(3.8)
    deep_nodes, _ = await store.load_memory_tree_candidates(
        bot_id, "group", 200, terms=["hiking"], deep_recall=True, max_leaves=1
    )
    deep_ids = {node.id for node in deep_nodes}
    assert old.id in deep_ids
    assert not {oldest_vector.id, recent_vector.id, superseded.id, foreign.id}.intersection(
        deep_ids
    )


@pytest.mark.pg
async def test_dreaming_aggregates_topic_cues_and_persists_embeddings_on_merge_and_supersede(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    day = datetime.now(UTC)
    fact = MemoryScratchpadItem(
        bot_id=bot_id, scope_group_id=200, origin="l4a_fact", summary_text="meeting"
    )
    config = runtime_config(MemoryConfig, m1_max_items=80, memory_snapshot_max_tokens=500)

    async def promote(
        text: str,
        cues: list[str],
        vector: list[float],
        *,
        related: int | None = None,
        supersedes: int | None = None,
        correction: int | None = None,
    ) -> int:
        nonlocal day
        source = fact.model_copy(
            update={"corrected": correction is not None, "source_node_id": correction}
        )
        items = await store.append_scratchpad(bot_id, 200, [source], config)
        item_id = items[-1].id
        assert item_id is not None
        leaf = MemoryTreeNode(
            bot_id=bot_id,
            scope_type="group",
            scope_group_id=200,
            node_type="leaf",
            title=text,
            summary_text=text,
            cue_terms=cues,
            embedding_json=vector,
        )
        record = await store.apply_dreaming(
            DreamingAuditRecord(
                bot_id=bot_id, local_date=day.date(), mode="active", created_at=day
            ),
            [
                MemoryPromotion(
                    item_id,
                    200,
                    leaf,
                    "活动",
                    related_node_id=related,
                    supersedes_node_id=supersedes,
                )
            ],
        )
        day += timedelta(days=1)
        assert record is not None
        return record.changes[-1]["node_id"]

    first = await promote("周六见面", ["聚会", "周六"], [1, 0])
    nodes, _ = await store.load_memory_tree(bot_id, "group", 200)
    assert next(node for node in nodes if node.id == first).embedding_json == [1.0, 0.0]
    merged = await promote("周六线下见面", ["聚会", "线下"], [0, 1], related=first)
    assert merged == first
    nodes, _ = await store.load_memory_tree(bot_id, "group", 200)
    assert next(node for node in nodes if node.id == first).embedding_json == [0.0, 1.0]
    replaced = await promote("周日线下见面", ["聚会", "周日"], [0.5, 0.5], supersedes=merged)
    corrected = await promote("周一线下见面", ["聚会", "周一"], [0.25, 0.75], correction=replaced)
    assert len({first, replaced, corrected}) == 3
    nodes, edges = await store.load_memory_tree(bot_id, "group", 200)
    previous = {node.id: node for node in nodes if node.status == "superseded"}
    assert {key: node.superseded_by for key, node in previous.items()} == {
        first: replaced,
        replaced: corrected,
    }
    assert all(edge.edge_cost == 20 for edge in edges if edge.child_id in previous)
    topic = next(node for node in nodes if node.node_type == "topic")
    assert set(topic.cue_terms) == {"聚会", "周六", "线下", "周日", "周一"}
    assert len(topic.cue_terms) == len(set(topic.cue_terms)) and topic.embedding_json is None
    assert next(node for node in nodes if node.id == corrected).embedding_json == [0.25, 0.75]


@pytest.mark.pg
async def test_pg_scratchpad_keeps_full_staged_facts_with_independent_capacity(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    config = runtime_config(
        MemoryConfig,
        m1_max_items=2,
        m1_max_notes=1,
        m1_max_staged_items=5,
        memory_snapshot_max_tokens=20,
    )
    now = datetime.now(UTC)
    fact = MemoryScratchpadItem(
        bot_id=bot_id,
        scope_group_id=200,
        origin="l4a_fact",
        summary_text="猫" * 100,
        created_at=now,
    )
    correction = fact.model_copy(update={"summary_text": "纠正", "corrected": True})
    facts = [
        fact.model_copy(
            update={
                "summary_text": f"{i}{fact.summary_text}",
                "created_at": now + timedelta(seconds=i),
            }
        )
        for i in range(6)
    ]
    note = fact.model_copy(update={"origin": "l2_note", "summary_text": "便签"})
    expired = note.model_copy(update={"created_at": now - timedelta(hours=5)})
    appended = await store.append_scratchpad(
        bot_id, 200, [correction, *facts, note, expired], config
    )
    assert [item.summary_text for item in appended] == [
        "纠正",
        *(item.summary_text for item in facts[2:]),
        "便签",
    ]
    assert appended[-1].expires_at == now + timedelta(hours=4)
    config.memory_snapshot_max_tokens = 1
    replaced = await store.replace_scratchpad(bot_id, 200, [], config)
    assert replaced == appended[:-1]
    assert await store.load_scratchpad(bot_id, 200) == replaced


@pytest.mark.pg
async def test_m4_tree_identity_isolation_and_scratchpad_lru(m4_store: tuple[PgStore, str]) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    qq = 300
    await asyncio.gather(
        store.record_user_alias(bot_id, 200, qq, "原名", now),
        store.record_user_alias(bot_id, 200, qq, "改名", now + timedelta(seconds=1)),
        store.record_user_alias(bot_id, 201, qq, "本群昵称", now + timedelta(seconds=2)),
    )
    (profile,) = await store.search_global_profiles(bot_id, "原名")
    assert profile.user_qq == qq and profile.primary_alias == "本群昵称"
    assert {item.alias for item in profile.known_aliases} == {"原名", "改名", "本群昵称"}
    root_a, secret = await _leaf(store, bot_id, "显卡内部计划", group_id=200)
    _, local = await _leaf(store, bot_id, "本群显卡讨论", group_id=201)
    _, personal = await _leaf(store, bot_id, "喜欢显卡", group_id=None, owner=qq)
    assert secret.id is not None and local.id is not None and personal.id is not None
    with pytest.raises(ValueError, match="same scope"):
        await store.save_memory_edge(
            MemoryTreeEdge(bot_id=bot_id, parent_id=root_a, child_id=local.id)
        )
    settings = runtime_config(
        MemoryConfig, m1_max_items=2, m1_max_notes=2, isolation_mode="scoped_shared"
    )
    scoped = _message(bot_id=bot_id, group_id=201, created_at=now).model_copy(
        update={"sender_alias": "U2:本群昵称", "content": "显卡"}
    )
    mixed = scoped.model_copy(update={"group_id": 200, "sender_alias": "U1:改名"})
    provider = PgMemoryProvider(store, None, adaptive_store=store, memory_config=settings)
    hits = await provider.recall_memory_tree(bot_id, 201, [qq], [scoped, mixed])
    assert {hit.node.id for hit in hits} == {local.id, personal.id}
    assert next(hit.display_name for hit in hits if hit.node.id == personal.id) == "U2:本群昵称"
    assert all(hit.node.last_used_at is None for hit in hits)
    fact = MemoryScratchpadItem(
        bot_id=bot_id, scope_group_id=201, origin="l4a_fact", summary_text="保留既有事实"
    )
    await store.append_scratchpad(bot_id, 201, [fact], settings)
    first = await provider.recall(bot_id, 201, [qq], [scoped, mixed])
    assert first.scratchpad[0].summary_text == fact.summary_text
    reloaded = await provider.recall(bot_id, 201, [qq], [scoped, mixed])
    assert [item.id for item in first.scratchpad] == [item.id for item in reloaded.scratchpad]
    with pytest.raises(ValueError, match="outside"):
        await store.append_scratchpad(
            bot_id,
            201,
            [
                fact.model_copy(
                    update={
                        "origin": "m2_recalled",
                        "source_node_id": secret.id,
                    }
                )
            ],
            settings,
        )
    favored = next(item for item in reloaded.scratchpad if item.source_node_id == personal.id)
    await store.append_scratchpad(
        bot_id,
        201,
        [
            favored.model_copy(
                update={
                    "id": None,
                    "last_accessed_at": now + timedelta(seconds=10),
                }
            )
        ],
        settings,
    )
    note = fact.model_copy(update={"origin": "l2_note", "summary_text": "长" * 100})
    trimmed = await store.append_scratchpad(bot_id, 201, [note], settings)
    assert [(row.origin, row.source_node_id) for row in trimmed] == [
        ("l4a_fact", None),
        ("m2_recalled", personal.id),
        ("l2_note", None),
    ]
    assert trimmed[-1].summary_text == "长" * 80
    assert trimmed[-1].expires_at == trimmed[-1].created_at + timedelta(hours=4)
    nodes, edges = await store.load_memory_tree(bot_id, "group", 201)
    assert next(row for row in nodes if row.id == local.id).last_used_at is None
    assert edges[0].edge_cost == 2.0
    assert len((await store.search_memory(bot_id, "显卡", group_id=201))["nodes"]) == 1

    entry = EmojiCatalogEntry(emoji_id="76", name="赞", verified=True)
    await store.save_emoji_catalog_entry(bot_id, entry)
    assert await store.load_emoji_catalog(bot_id) == [entry]


@pytest.mark.pg
async def test_m4_atomic_extraction_retains_concurrent_note_and_receipt_order(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    config = runtime_config(MemoryConfig)
    first = _message("one", bot_id=bot_id, created_at=_NOW + timedelta(seconds=1))
    second = _message("two", bot_id=bot_id, created_at=_NOW)
    await store.save_message(first)
    await store.save_message(second)
    original = MemoryScratchpadItem(
        bot_id=bot_id, scope_group_id=200, origin="l4a_fact", summary_text="旧事实"
    )
    (old,) = await store.append_scratchpad(bot_id, 200, [original], config)
    assert old.id is not None
    batch, marker = await store.prepare_extraction(bot_id, 200, [first, second])
    assert marker is not None and marker.covered_until_msg_id == "two"
    assert [msg.msg_id for msg in batch] == ["one", "two"]
    later = original.model_copy(update={"origin": "l2_note", "summary_text": "新便签"})
    await store.append_scratchpad(bot_id, 200, [later], config)
    replacement = original.model_copy(update={"summary_text": "新事实", "source_msg_ids": ["two"]})
    updated = await store.replace_scratchpad(
        bot_id,
        200,
        [replacement],
        config,
        watermark=marker,
        replace_ids=[old.id],
    )
    assert [row.summary_text for row in updated] == ["旧事实", "新便签", "新事实"]
    assert await store.replace_scratchpad(bot_id, 200, [], config, watermark=marker) == updated
    assert await store.prepare_extraction(bot_id, 200, [first, second]) == ([], None)
    assert await store.load_unextracted_messages(bot_id, 200, 65) == []


@pytest.mark.pg
async def test_m4_dreaming_dry_run_decay_hot_shortcut_and_atomic_once(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    root, cold = await _leaf(store, bot_id, "旧显卡", cost=9.4, created_at=now - timedelta(days=30))
    _, hot = await _leaf(store, bot_id, "常用显卡", created_at=now)
    _, wrong = await _leaf(store, bot_id, "错误的事实", created_at=now)
    _, ignored = await _leaf(store, bot_id, "未采用的事实", created_at=now - timedelta(days=13))
    wrong = await store.save_memory_node(wrong.model_copy(update={"utility_score": 5}))
    ignored = await store.save_memory_node(ignored.model_copy(update={"utility_score": 2}))
    verdicts = {
        hot.id: MemoryAttributionVerdict.USED_POSITIVE,
        wrong.id: MemoryAttributionVerdict.CONTRADICTED,
        ignored.id: MemoryAttributionVerdict.IGNORED,
    }
    for index, node_id in enumerate([hot.id, hot.id, hot.id, wrong.id, ignored.id, ignored.id]):
        assert node_id is not None
        await store.save_memory_attributions(
            [
                MemoryAttributionRecord(
                    bot_id=bot_id,
                    group_id=200,
                    source_node_id=node_id,
                    reply_msg_id=f"reply{index}",
                    reply_text="回复",
                    created_at=now - timedelta(seconds=120),
                )
            ]
        )
    ready = await store.load_ready_attributions(bot_id, now, [200])
    assert len(ready) == 6
    for event in ready:
        assert event.id is not None
        assert await store.decide_memory_attribution(
            bot_id, event.id, verdicts[event.source_node_id], "验证"
        )
    old = await store.load_memory_tree(bot_id, "group", 200)
    contradicted = next(node for node in old[0] if node.id == wrong.id)
    assert contradicted.status == "superseded" and contradicted.utility_score == 0
    assert next(edge for edge in old[1] if edge.child_id == wrong.id).edge_cost == 20
    fact = MemoryScratchpadItem(
        bot_id=bot_id, scope_group_id=200, origin="l4a_fact", summary_text="可以晋升"
    )
    echo = fact.model_copy(
        update={"origin": "m2_recalled", "source_node_id": hot.id, "summary_text": "回忆回声"}
    )
    first, second = await store.append_scratchpad(
        bot_id, 200, [fact, echo], runtime_config(MemoryConfig)
    )
    assert first.id is not None and second.id is not None
    promoted = MemoryTreeNode(
        bot_id=bot_id,
        scope_type="group",
        scope_group_id=200,
        node_type="leaf",
        summary_text=first.summary_text,
        title="晋升事实",
    )
    promotions = [
        MemoryPromotion(first.id, 200, promoted, "话题"),
        MemoryPromotion(
            second.id,
            200,
            promoted.model_copy(update={"summary_text": second.summary_text}),
            "话题",
        ),
    ]
    dry = DreamingAuditRecord(
        bot_id=bot_id, local_date=now.date(), mode="dry_run", created_at=now + timedelta(seconds=1)
    )
    proposal = await store.apply_dreaming(dry, promotions)
    assert proposal is not None and any(
        change["action"] == "promote" for change in proposal.changes
    )
    assert await store.load_memory_tree(bot_id, "group", 200) == old
    active = dry.model_copy(update={"mode": "active"})
    results = await asyncio.gather(
        store.apply_dreaming(active, promotions), store.apply_dreaming(active, promotions)
    )
    assert sum(result is not None for result in results) == 1
    nodes, edges = await store.load_memory_tree(bot_id, "group", 200)
    assert sum(node.summary_text == promoted.summary_text for node in nodes) == 1
    assert all(node.summary_text != second.summary_text for node in nodes)
    assert cold.id not in memory_path_costs(nodes, edges, 10)
    assert cold.id in memory_path_costs(nodes, edges, 30, deep_recall=True)
    assert any(
        edge.parent_id == root and edge.child_id == hot.id and edge.edge_kind == "shortcut"
        for edge in edges
    )
    used = next(node for node in nodes if node.id == hot.id)
    assert used.last_used_at is not None
    assert used.utility_score == 3.0
    assert next(edge.edge_cost for edge in edges if edge.child_id == cold.id) == pytest.approx(9.6)
    assert next(node.utility_score for node in nodes if node.id == ignored.id) == pytest.approx(1.8)
    assert next(edge.edge_cost for edge in edges if edge.child_id == ignored.id) == pytest.approx(
        2.6
    )
    assert {record.mode for record in await store.load_dreaming_logs(bot_id)} == {
        "dry_run",
        "active",
    }
    following = active.model_copy(
        update={"local_date": now.date() + timedelta(days=1), "created_at": now + timedelta(days=1)}
    )
    assert await store.apply_dreaming(following, []) is not None
    nodes, edges = await store.load_memory_tree(bot_id, "group", 200)
    assert next(node.utility_score for node in nodes if node.id == ignored.id) == pytest.approx(1.8)
    assert next(edge.edge_cost for edge in edges if edge.child_id == ignored.id) == pytest.approx(
        2.8
    )


@pytest.mark.pg
async def test_dreaming_drop_low_salience_is_scoped_and_previewable(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    fact = MemoryScratchpadItem(
        bot_id=bot_id, scope_group_id=200, origin="l4a_fact", summary_text="晚上好"
    )
    config = runtime_config(MemoryConfig)
    (item,) = await store.append_scratchpad(bot_id, 200, [fact], config)
    assert item.id is not None
    record = DreamingAuditRecord(
        bot_id=bot_id, local_date=now.date(), mode="dry_run", created_at=now
    )
    drops = [(201, item.id), (200, item.id), (200, item.id)]
    change = {"action": "drop_low_salience", "scratchpad_id": item.id, "group_id": 200}
    preview = await store.apply_dreaming(record, [], dropped_scratchpad_ids=drops)
    assert preview is not None and preview.changes == [change]
    assert await store.load_scratchpad(bot_id, 200) == [item]
    applied = await store.apply_dreaming(
        record.model_copy(update={"mode": "active"}), [], dropped_scratchpad_ids=drops
    )
    assert applied is not None and applied.changes == [change]
    (dropped,) = await store.load_scratchpad(bot_id, 200)
    assert dropped.consolidated_at == now
    assert await store.load_memory_tree(bot_id, "group", 200) == ([], [])
    assert await store.list_live_memory_groups(bot_id, []) == []


@pytest.mark.pg
async def test_dreaming_promotes_into_existing_topic_and_recalls_its_summary(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    root_id, leaf = await _leaf(store, bot_id, "测试节点")
    topic = await store.save_memory_node(
        leaf.model_copy(update={"id": None, "node_type": "topic", "title": "Screenings"})
    )
    assert topic.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=root_id, child_id=topic.id)
    )
    config = runtime_config(MemoryConfig)
    text = "Projector needs an HDMI adapter"
    (item,) = await store.append_scratchpad(
        bot_id,
        200,
        [
            MemoryScratchpadItem(
                bot_id=bot_id, scope_group_id=200, origin="l4a_fact", summary_text=text
            )
        ],
        config,
    )
    assert item.id is not None
    record = DreamingAuditRecord(
        bot_id=bot_id, local_date=now.date(), mode="active", created_at=now
    )
    summary = "Community cinema is arranged as a monthly rotation."
    promotion = MemoryPromotion(
        item.id,
        200,
        leaf.model_copy(update={"id": None, "title": "Equipment", "summary_text": text}),
        topic.title,
        topic_summary=summary,
        topic_embedding=[1.0, 0.0],
    )
    await store.apply_dreaming(record, [promotion])
    nodes, edges = await store.load_memory_tree(bot_id, "group", 200)
    (updated_topic,) = [node for node in nodes if node.node_type == "topic"]
    assert updated_topic.id == topic.id
    assert updated_topic.summary_text == summary and updated_topic.embedding_json == [1.0, 0.0]
    assert any(edge.parent_id == topic.id for edge in edges)
    filtered, _ = await store.load_memory_tree_candidates(
        bot_id, "group", 200, terms=["rotation"], max_leaves=1
    )
    assert {node.id for node in filtered} == {root_id, topic.id}
    dense, _ = await store.load_memory_tree_candidates(
        bot_id, "group", 200, has_embedding_query=True, max_leaves=1
    )
    assert {node.id for node in dense} == {root_id, topic.id}
    provider = PgMemoryProvider(None, None, adaptive_store=store, memory_config=config)
    (macro,) = await provider.recall_memory_tree(bot_id, 200, [], [], query="monthly rotation")
    assert macro.node == updated_topic
    (detail,) = await provider.recall_memory_tree(bot_id, 200, [], [], query="HDMI")
    assert detail.node.summary_text == text
    await store.save_memory_attributions(
        [
            MemoryAttributionRecord(
                bot_id=bot_id,
                group_id=200,
                source_node_id=topic.id,
                reply_msg_id="reply",
                reply_text="电影院",
            )
        ]
    )
    assert await store.load_memory_attributions(bot_id, source_node_id=topic.id) == []


@pytest.mark.pg
async def test_dreaming_compacts_overfull_topic_and_keeps_shortcuts_and_provenance(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    profile = _dreaming_profile(bot_id)
    root_id, seed = await _leaf(store, bot_id, "起点", created_at=now)
    topic = await store.save_memory_node(
        seed.model_copy(update={"id": None, "node_type": "topic", "title": "放映会"})
    )
    assert topic.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=root_id, child_id=topic.id)
    )
    hot = await store.save_memory_node(
        seed.model_copy(update={"id": None, "status": "hot_shortcut"})
    )
    assert hot.id is not None
    await store.save_memory_edge(MemoryTreeEdge(bot_id=bot_id, parent_id=topic.id, child_id=hot.id))
    await store.save_memory_edge(
        MemoryTreeEdge(
            bot_id=bot_id, parent_id=root_id, child_id=hot.id, edge_cost=0.8, edge_kind="shortcut"
        )
    )
    for i in range(3):
        await store.save_memory_attributions(
            [
                MemoryAttributionRecord(
                    bot_id=bot_id,
                    group_id=200,
                    source_node_id=hot.id,
                    reply_msg_id=f"positive-{i}",
                    reply_text="常用线索",
                    created_at=now - timedelta(seconds=120),
                )
            ],
        )
    for attribution in await store.load_ready_attributions(bot_id, now, [200]):
        assert attribution.id is not None
        await store.decide_memory_attribution(
            bot_id, attribution.id, MemoryAttributionVerdict.USED_POSITIVE, "常用"
        )
    leaves = []
    for i in range(MAX_ACTIVE_LEAVES_PER_TOPIC + 2):
        source_ids = [f"evidence-{i}-{j}" for j in range(8)]
        for msg_id in source_ids:
            await store.save_message(_message(msg_id, bot_id=bot_id, created_at=now))
        node = await store.save_memory_node(
            seed.model_copy(
                update={
                    "id": None,
                    "created_at": now + timedelta(seconds=i - 30),
                    "summary_text": f"第 {i} 次活动",
                    "source_msg_ids": source_ids,
                    "entity_qqs": [300, 301] if i % 2 else [300],
                    "cue_terms": ["场次", f"活动 {i}"],
                    "utility_score": 4.0 if i == 0 else 0.0,
                }
            )
        )
        assert node.id is not None
        await store.save_memory_edge(
            MemoryTreeEdge(bot_id=bot_id, parent_id=topic.id, child_id=node.id)
        )
        leaves.append(node)

    llm, embedding = AsyncMock(spec=LLMClient), AsyncMock(spec=EmbeddingClient)
    llm.chat_completion.return_value = _dreaming_response(
        {
            "summary_text": "早期放映轮流选片",
            "cue_terms": ["选片"],
            "topic_summary": "轮流筹备群内放映",
        }
    )
    embedding.embed.return_value = [[1.0, 0.0], [0.0, 1.0]]
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store, embedding_clients={bot_id: embedding})
    now += timedelta(seconds=2)
    old_tree = await store.load_memory_tree(bot_id, "group", 200)
    try:
        profile.memory.dreaming_mode = "dry_run"
        dry_run = await worker.run_dreaming(profile, at=now)
        assert dry_run is not None
        (compaction_preview,) = [
            change for change in dry_run.changes if change["action"] == "compact_topic"
        ]
        kept = MIN_RETAINED_LEAVES_PER_TOPIC
        through_index = len(leaves) - kept + 1
        selected = leaves[1:through_index]
        assert compaction_preview["compacted_leaf_ids"] == [node.id for node in selected]
        assert compaction_preview["new_leaf_id"] is None
        assert await store.load_memory_tree(bot_id, "group", 200) == old_tree
        embedding.embed.assert_not_called()

        profile.memory.dreaming_mode = "active"
        result = await worker.run_dreaming(profile, at=now)
        assert result is not None
        (compacted,) = [change for change in result.changes if change["action"] == "compact_topic"]
        assert compacted["compacted_leaf_ids"] == compaction_preview["compacted_leaf_ids"]
        nodes, edges = await store.load_memory_tree(bot_id, "group", 200)
        by_id = {node.id: node for node in nodes}
        merged = by_id[compacted["new_leaf_id"]]
        assert merged.summary_text == "早期放映轮流选片" and merged.embedding_json == [1.0, 0.0]
        evidence_ids = [msg_id for leaf in selected for msg_id in leaf.source_msg_ids]
        assert merged.source_msg_ids == evidence_ids[-40:]
        assert len(await store.load_memory_evidence(bot_id, 200, evidence_ids)) == len(evidence_ids)
        assert merged.entity_qqs == [300, 301]
        assert merged.cue_terms == ["选片", "场次", *(f"活动 {i}" for i in range(1, through_index))]
        assert by_id[topic.id].summary_text == "轮流筹备群内放映"
        assert by_id[hot.id].status == "hot_shortcut"
        assert any(e.edge_kind == "shortcut" and e.child_id == hot.id for e in edges)
        assert any(e.parent_id == topic.id and e.child_id == merged.id for e in edges)
        for ident in compacted["compacted_leaf_ids"]:
            assert by_id[ident].status == "folded_archive" and by_id[ident].superseded_by is None
            assert all(e.edge_cost == 12.0 for e in edges if e.child_id == ident)
            assert ident not in memory_path_costs(nodes, edges, 10)
            assert ident in memory_path_costs(nodes, edges, 30, deep_recall=True)
        assert all(
            by_id[leaf.id].status == "active" for leaf in [leaves[0], *leaves[through_index:]]
        )
    finally:
        await worker.shutdown()


@pytest.mark.pg
@pytest.mark.parametrize("model_distills", [True, False])
async def test_dreaming_distills_user_root_without_group_private_context(
    m4_store: tuple[PgStore, str],
    model_distills: bool,
) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    profile = _dreaming_profile(bot_id)
    profile.memory.isolation_mode = "scoped_shared"
    context = _message(bot_id=bot_id, created_at=now).model_copy(
        update={"content": "我喜欢桌游", "sender_alias": "U1:甲群昵称"}
    )
    qq = context.sender_qq
    await store.save_message(context)
    await store.record_user_alias(bot_id, 200, qq, "甲群昵称", now)
    foreign_profile = await store.record_user_alias(
        bot_id, 201, qq, "外群历史昵称", now + timedelta(seconds=1)
    )
    user_root, _ = await _leaf(store, bot_id, "喜欢绿茶", owner=qq, group_id=None)
    await _leaf(store, bot_id, "甲群内部计划")
    (item,) = await store.append_scratchpad(
        bot_id,
        200,
        [
            MemoryScratchpadItem(
                bot_id=bot_id,
                scope_group_id=200,
                origin="l4a_fact",
                entity_qqs=[qq],
                source_msg_ids=[context.msg_id],
                summary_text=context.content,
            )
        ],
        profile.memory,
    )
    expected = "喜欢桌游，也喜欢绿茶。" if model_distills else "喜欢桌游；喜欢绿茶。"
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = [
        _dreaming_response(
            {
                "promotions": [
                    {
                        "item_id": item.id,
                        "scope_type": "user",
                        "privacy": "low",
                        "owner_user_qq": qq,
                        "preference": "桌游",
                        "summary_text": "喜欢桌游",
                        "topic_summary": "不要同步甲群内部计划",
                    }
                ]
            }
        ),
        _dreaming_response({"summary_text": expected if model_distills else ""}),
    ]
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    try:
        record = await worker.run_dreaming(profile, at=now)
        assert record is not None
        assert llm.chat_completion.await_args.args[0] == "dreaming"
        assert json.loads(llm.chat_completion.await_args.args[1][-1].content) == {
            "user_leaves": ["喜欢桌游", "喜欢绿茶"]
        }
        (root,) = await store.load_user_memory_roots(bot_id, [qq])
        assert root.id == user_root and root.summary_text == expected
        assert record.changes[-1] == {
            "action": "update_user_root_impression",
            "owner_user_qq": qq,
            "summary_text": expected,
            "node_id": user_root,
        }
        (updated_profile,) = await store.load_global_profiles(bot_id, [qq])
        assert updated_profile.global_traits_summary == root.summary_text
        assert updated_profile.known_aliases == foreign_profile.known_aliases

        provider = PgMemoryProvider(None, None, adaptive_store=store, memory_config=profile.memory)
        other_group = context.model_copy(update={"group_id": 201, "sender_alias": "U2:新昵称"})
        warm = await provider.recall(bot_id, 201, [qq], [other_group, context])
        (shared_impression,) = warm.impressions
        assert (
            shared_impression.nickname == "新昵称"
            and shared_impression.impression_summary == expected
        )
        local = await provider.recall(bot_id, 200, [qq], [context, other_group])
        assert [item.impression_summary for item in local.impressions] == [expected]
        assert (await provider.recall(bot_id, 202, [qq], [context, other_group])).impressions == []
    finally:
        await worker.shutdown()


def _dreaming_profile(bot_id: str) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id=bot_id,
        self_id=100,
        nickname="小满",
        persona_prompt="爱聊天",
        worker_model_key="worker",
        dreaming_model_key="dreaming",
        memory=runtime_config(MemoryConfig, enabled=True, dreaming_mode="active"),
    )


def _dreaming_response(payload: dict) -> LLMResult:
    return LLMResult(
        content=json.dumps(payload, ensure_ascii=False),
        model="dreaming",
        latency_ms=1,
        prompt_tokens=None,
        completion_tokens=None,
    )


def _message(
    msg_id: str = "100",
    *,
    bot_id: str = "lin_xiaoman",
    group_id: int = 200,
    created_at: datetime = _NOW,
) -> NormalizedMessage:
    return NormalizedMessage(
        bot_id=bot_id,
        group_id=group_id,
        msg_id=msg_id,
        last_msg_id=msg_id,
        sender_qq=300,
        sender_alias="U1:早安",
        content="群友说 '你好'",
        reply_to_msg_id="99",
        is_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=created_at,
        latest_at=created_at,
    )


def _audit(bot_id: str = "lin_xiaoman") -> AuditRecord:
    return AuditRecord(
        bot_id=bot_id,
        group_id=200,
        context_snapshot=[{"role": "user", "content": "你好"}],
        gate_output={"action": "pass", "labels": ["@"]},
        main_vetoed=False,
        final_reply="早安",
        stale_action="SEND_DIRECT",
        latency_ms=42,
        human_label=None,
        created_at=_NOW,
    )


def _summary(bot_id: str, msg_id: str = "100", *, at: datetime = _NOW) -> ContextSummary:
    return ContextSummary(
        bot_id=bot_id,
        group_id=200,
        summary_text="聊了烹饪",
        covered_until_msg_id=msg_id,
        covered_until_at=at,
        token_estimate=6,
        created_at=at,
    )


def _impression(bot_id: str) -> UserImpression:
    return UserImpression(
        bot_id=bot_id,
        group_id=200,
        user_qq=300,
        nickname="早安",
        impression_summary="喜欢烹饪",
        affinity_score=0.5,
        updated_at=_NOW,
    )


def _note(bot_id: str) -> MemoryNote:
    return MemoryNote(
        bot_id=bot_id,
        scope_group_id=200,
        entity_qqs=[300],
        summary_text="Weeknight mushroom risotto with garlic",
        keywords=["cooking", "risotto"],
        importance=2,
        created_at=_NOW,
    )


@pytest.fixture
async def store_and_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[PgStore, AsyncMock]]:
    pool = AsyncMock(spec=asyncpg.Pool)
    monkeypatch.setattr(asyncpg, "create_pool", AsyncMock(return_value=pool))
    store = PgStore(PostgresConfig(dsn=_MOCK_DSN))
    await store.connect()
    try:
        yield store, pool
    finally:
        await store.close()


async def test_connect_and_close_share_one_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    pool = AsyncMock(spec=asyncpg.Pool)
    create_pool = AsyncMock(return_value=pool)
    monkeypatch.setattr(asyncpg, "create_pool", create_pool)
    store = PgStore(PostgresConfig(dsn=_MOCK_DSN, pool_min_size=1, pool_max_size=4))

    assert await store.health_check() is False
    await asyncio.gather(store.connect(), store.connect())
    create_pool.assert_awaited_once_with(dsn=_MOCK_DSN, min_size=1, max_size=4)
    await asyncio.gather(store.close(), store.close())
    pool.close.assert_awaited_once_with()
    assert await store.health_check() is False


async def test_save_message_uses_parameterized_idempotent_insert(
    store_and_pool: tuple[PgStore, AsyncMock],
) -> None:
    store, pool = store_and_pool
    message = _message()
    pool.fetchrow.side_effect = [{"id": 123}, None]
    assert await store.save_message(message) == 123
    assert await store.save_message(message) is False

    query, *params = pool.fetchrow.await_args.args
    assert "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)" in query
    assert "ON CONFLICT (bot_id, group_id, msg_id) DO NOTHING" in query
    assert message.content not in query
    assert params == [
        message.bot_id,
        message.group_id,
        message.msg_id,
        message.sender_qq,
        message.sender_alias,
        message.content,
        message.reply_to_msg_id,
        message.is_bot,
        message.created_at,
        message.event_kind,
    ]


async def test_load_recent_messages_queries_bot_and_group_and_restores_in_order(
    store_and_pool: tuple[PgStore, AsyncMock],
) -> None:
    store, pool = store_and_pool
    first = _message()
    second = _message("101", created_at=_NOW + timedelta(seconds=1)).model_copy(
        update={"is_bot": True}
    )
    pool.fetch.return_value = [
        message.model_dump(
            exclude={"last_msg_id", "latest_at", "is_at_bot", "is_reply_to_bot", "is_peer_bot"}
        )
        for message in (second, first)
    ]

    assert await store.load_recent_messages(first.bot_id, first.group_id, limit=2) == [
        first,
        second,
    ]
    query, *params = pool.fetch.await_args.args
    assert "WHERE bot_id = $1 AND group_id = $2" in query
    assert "ORDER BY created_at DESC, id DESC" in query
    assert "LIMIT $3" in query
    assert params == [first.bot_id, first.group_id, 2]


async def test_save_audit_log_serializes_jsonb_and_preserves_metadata(
    store_and_pool: tuple[PgStore, AsyncMock],
) -> None:
    store, pool = store_and_pool
    audit = _audit().model_copy(
        update={"action_type": "react", "target_msg_id": "100", "emoji_id": "76"}
    )
    pool.fetchval.return_value = 456
    assert await store.save_audit_log(audit) == 456

    query, bot_id, group_id, context, gate, *params = pool.fetchval.await_args.args
    assert "$3::jsonb" in query and "$4::jsonb" in query
    assert (bot_id, group_id) == (audit.bot_id, audit.group_id)
    assert json.loads(context) == audit.context_snapshot
    assert json.loads(gate) == audit.gate_output
    assert params == [
        audit.main_vetoed,
        audit.final_reply,
        audit.stale_action,
        audit.latency_ms,
        audit.human_label,
        audit.created_at,
        audit.action_type,
        audit.target_msg_id,
        audit.emoji_id,
    ]


async def test_save_and_load_summaries(store_and_pool: tuple[PgStore, AsyncMock]) -> None:
    store, pool = store_and_pool
    first = _summary("bot")
    second = _summary("bot", "101", at=_NOW + timedelta(seconds=1))
    await store.save_summary(first)
    query, *params = pool.execute.await_args.args
    assert "ON CONFLICT (bot_id, group_id, covered_until_msg_id) DO NOTHING" in query
    assert params == list(first.model_dump().values())

    pool.fetch.return_value = [second.model_dump(), first.model_dump()]
    assert await store.load_recent_summaries(first.bot_id, first.group_id, limit=2) == [
        first,
        second,
    ]
    query, *params = pool.fetch.await_args.args
    assert "WHERE bot_id = $1 AND group_id = $2" in query
    assert "ORDER BY covered_until_at DESC, id DESC" in query and "LIMIT $3" in query
    assert params == [first.bot_id, first.group_id, 2]


async def test_upsert_and_load_impressions(store_and_pool: tuple[PgStore, AsyncMock]) -> None:
    store, pool = store_and_pool
    impression = _impression("bot")
    await store.upsert_user_impression(impression)
    query, *params = pool.execute.await_args.args
    assert "ON CONFLICT (bot_id, group_id, user_qq) DO UPDATE" in query
    assert params == list(impression.model_dump().values())

    pool.fetch.return_value = [impression.model_dump()]
    assert await store.load_user_impressions("bot", 200, [300, 300, 400]) == [impression]
    query, *params = pool.fetch.await_args.args
    assert "WHERE bot_id = $1 AND group_id = $2 AND user_qq = ANY($3::bigint[])" in query
    assert "LIMIT $4" in query
    assert params == ["bot", 200, [300, 400], 2]


async def test_save_and_recall_notes(store_and_pool: tuple[PgStore, AsyncMock]) -> None:
    store, pool = store_and_pool
    note = _note("bot")
    await store.save_memory_note(note)
    query, *params = pool.execute.await_args.args
    assert note.summary_text not in query
    assert params == list(note.model_dump().values())

    recalled = note.model_copy(update={"last_recalled_at": _NOW})
    pool.fetch.return_value = [recalled.model_dump()]
    assert await store.recall_memory_notes("bot", 200, ("cooking",), "  garlic  ", 1) == [recalled]
    query, *params = pool.fetch.await_args.args
    assert "WHERE bot_id = $1 AND scope_group_id = $2" in query
    assert "keywords && $3::text[]" in query and "summary_text % $4" in query
    assert "summary_text <% $4" in query and "word_similarity(summary_text, $4)" in query
    assert "UPDATE memory_notes" not in query and "LIMIT $5" in query
    assert params == ["bot", 200, ["cooking"], "garlic", 1]


async def test_empty_memory_reads_do_not_touch_pool(
    store_and_pool: tuple[PgStore, AsyncMock],
) -> None:
    store, pool = store_and_pool
    assert await store.load_user_impressions("bot", 200, []) == []
    assert await store.load_recent_summaries("bot", 200, limit=0) == []
    assert await store.recall_memory_notes("bot", 200, [], "  ") == []
    assert await store.recall_memory_notes("bot", 200, ["cooking"], limit=0) == []
    pool.fetch.assert_not_awaited()


async def test_health_check_reports_up_and_unavailable(
    store_and_pool: tuple[PgStore, AsyncMock],
) -> None:
    store, pool = store_and_pool
    pool.fetchval.return_value = 1

    assert await store.health_check() is True
    pool.fetchval.assert_awaited_once_with("SELECT 1")
    pool.fetchval.side_effect = OSError("connection lost")
    assert await store.health_check() is False


def test_offline_migration_creates_and_drops_core_tables_and_indexes() -> None:
    output = StringIO()
    config = Config(_ALEMBIC_INI, output_buffer=output)

    upgrade(config, "head", sql=True)
    upgrade_sql = output.getvalue()
    assert "CREATE TABLE tool_jobs" in upgrade_sql
    assert "ON tool_jobs (bot_id, group_id, created_at DESC)" in upgrade_sql
    assert "ON tool_jobs (bot_id, status)" in upgrade_sql
    assert "ADD COLUMN initiator TEXT DEFAULT 'user_request' NOT NULL" in upgrade_sql
    assert "CHECK (initiator IN ('user_request', 'bot_autonomous'))" in upgrade_sql
    assert "CREATE TABLE group_emoji_stats" in upgrade_sql
    assert "PRIMARY KEY (bot_id, group_id, emoji_id, emoji_type)" in upgrade_sql
    assert "CREATE TABLE media_assets" in upgrade_sql and "id BIGSERIAL NOT NULL" in upgrade_sql
    assert "CREATE UNIQUE INDEX uq_media_assets_bot_sha_group" in upgrade_sql
    assert "ON media_assets (bot_id, sha256, COALESCE(origin_group_id, 0))" in upgrade_sql
    assert (
        "ON media_assets (bot_id, visibility, origin_group_id, asset_kind, created_at DESC)"
        in upgrade_sql
    )
    assert "CREATE TABLE media_group_usage" in upgrade_sql
    assert "PRIMARY KEY (bot_id, group_id, asset_id)" in upgrade_sql
    assert (
        "FOREIGN KEY(media_asset_id) REFERENCES media_assets (id) ON DELETE SET NULL" in upgrade_sql
    )
    assert "CREATE TABLE inspiration_group_deliveries" in upgrade_sql
    assert "PRIMARY KEY (bot_id, group_id, inspiration_id)" in upgrade_sql
    assert "CHECK (status IN ('shared', 'mentioned'))" in upgrade_sql
    assert "CREATE TABLE group_messages" in upgrade_sql
    assert "CREATE TABLE decision_audit_logs" in upgrade_sql
    assert "uq_group_messages_bot_group_msgid UNIQUE (bot_id, group_id, msg_id)" in upgrade_sql
    assert "ON group_messages (bot_id, group_id, created_at DESC)" in upgrade_sql
    assert "ON decision_audit_logs (bot_id, group_id, created_at DESC)" in upgrade_sql
    assert "CREATE EXTENSION IF NOT EXISTS pg_trgm" in upgrade_sql
    assert "CREATE TABLE context_summaries" in upgrade_sql
    assert "ADD COLUMN uses_receipt_order BOOLEAN DEFAULT false NOT NULL" in upgrade_sql
    assert "CREATE TABLE user_impressions" in upgrade_sql
    assert "CREATE TABLE memory_notes" in upgrade_sql
    assert "USING gin (summary_text gin_trgm_ops)" in upgrade_sql
    assert "ALTER TABLE decision_audit_logs ADD COLUMN action_type TEXT" in upgrade_sql

    output.seek(0)
    output.truncate()
    downgrade(config, "head:base", sql=True)
    downgrade_sql = output.getvalue()
    for table in (
        "media_assets",
        "media_group_usage",
        "inspiration_group_deliveries",
        "group_emoji_stats",
    ):
        assert f"DROP TABLE {table}" in downgrade_sql
    assert "ALTER TABLE inspiration_queue DROP COLUMN media_asset_id" in downgrade_sql
    assert "ALTER TABLE tool_jobs DROP COLUMN initiator" in downgrade_sql
    assert "DROP TABLE tool_jobs" in downgrade_sql
    assert "DROP INDEX idx_audit_logs_bot_group_ts" in downgrade_sql
    assert "DROP TABLE decision_audit_logs" in downgrade_sql
    assert "DROP INDEX idx_group_messages_bot_group_ts" in downgrade_sql
    assert "DROP TABLE group_messages" in downgrade_sql
    assert "ALTER TABLE decision_audit_logs DROP COLUMN action_type" in downgrade_sql
    assert "ALTER TABLE context_summaries DROP COLUMN uses_receipt_order" in downgrade_sql
    assert "DROP TABLE context_summaries" in downgrade_sql
    assert "DROP TABLE user_impressions" in downgrade_sql
    assert "DROP TABLE memory_notes" in downgrade_sql


@pytest.mark.pg
async def test_real_postgres_round_trip() -> None:
    """Use a disposable database that has already been migrated to head."""
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    bot_id = f"test_{uuid4().hex}"
    other_bot_id = f"{bot_id}_other"
    first = _message(bot_id=bot_id)
    second = _message("101", bot_id=bot_id)
    third = _message("102", bot_id=bot_id, created_at=_NOW + timedelta(seconds=1))
    another_group = _message(bot_id=bot_id, group_id=201)
    another_bot = _message(bot_id=other_bot_id)
    audit = _audit(bot_id)
    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))

    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        migrated = await observer.fetchval(
            "SELECT to_regclass('group_messages') IS NOT NULL "
            "AND to_regclass('decision_audit_logs') IS NOT NULL"
        )
        assert migrated, "Run Alembic upgrade head on the disposable test database first."
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            assert await store.health_check() is True
            for msg in (first, second, third, another_group, another_bot):
                assert await store.save_message(msg)
            assert await store.save_message(first.model_copy(update={"content": "retry"})) is False

            assert await store.load_recent_messages(bot_id, first.group_id) == [
                first,
                second,
                third,
            ]
            assert await store.load_recent_messages(bot_id, first.group_id, limit=2) == [
                second,
                third,
            ]
            assert await store.load_recent_messages(bot_id, another_group.group_id) == [
                another_group
            ]
            assert await store.load_recent_messages(other_bot_id, first.group_id) == [another_bot]

            audit_id = await store.save_audit_log(audit)
            row = await observer.fetchrow(
                "SELECT id, context_snapshot, gate_output, stale_action, final_reply "
                "FROM decision_audit_logs WHERE bot_id = $1 AND group_id = $2",
                audit.bot_id,
                audit.group_id,
            )
            assert row is not None
            assert row["id"] == audit_id
            assert json.loads(row["context_snapshot"]) == audit.context_snapshot
            assert json.loads(row["gate_output"]) == audit.gate_output
            assert row["stale_action"] == audit.stale_action
            assert row["final_reply"] == audit.final_reply
        finally:
            await observer.execute("DELETE FROM decision_audit_logs WHERE bot_id = $1", bot_id)
            await observer.execute(
                "DELETE FROM group_messages WHERE bot_id = ANY($1::text[])", [bot_id, other_bot_id]
            )


@pytest.mark.pg
async def test_real_postgres_m2_storage_and_isolation() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    bot_id = f"test_{uuid4().hex}"
    other_bot = f"{bot_id}_other"
    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))

    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            first = _summary(bot_id)
            second = _summary(bot_id, "101", at=_NOW + timedelta(seconds=1))
            third = _summary(bot_id, "102", at=second.covered_until_at)
            for summary in (first, second, third, first, _summary(other_bot)):
                await store.save_summary(summary)
            await store.save_summary(first.model_copy(update={"group_id": 201}))
            assert await store.load_recent_summaries(bot_id, 200) == [first, second, third]
            assert await store.load_recent_summaries(bot_id, 200, limit=2) == [second, third]
            assert await store.load_recent_summaries(bot_id, 201) == [
                first.model_copy(update={"group_id": 201})
            ]

            impression = _impression(bot_id)
            revised = impression.model_copy(
                update={
                    "impression_summary": "喜欢意大利菜",
                    "updated_at": _NOW + timedelta(seconds=1),
                }
            )
            for item in (impression, revised, impression, _impression(other_bot)):
                await store.upsert_user_impression(item)
            await store.upsert_user_impression(impression.model_copy(update={"group_id": 201}))
            assert await store.load_user_impressions(bot_id, 200, [300, 400]) == [revised]
            assert await store.load_user_impressions(bot_id, 201, [300]) == [
                impression.model_copy(update={"group_id": 201})
            ]

            note = _note(bot_id)
            unrelated = note.model_copy(
                update={"summary_text": "Bike ride", "keywords": ["cycling"]}
            )
            for item in (note, unrelated, _note(other_bot)):
                await store.save_memory_note(item)
            await store.save_memory_note(note.model_copy(update={"scope_group_id": 201}))
            for keywords, query in (
                (["cooking"], ""),
                ([], "mushroom risotto garlic"),
                (
                    [],
                    "random chat earlier today about cooking mushroom risotto with garlic and dinner",
                ),
            ):
                (match,) = await store.recall_memory_notes(bot_id, 200, keywords, query)
                assert match == note
            assert (
                await observer.fetchval(
                    "SELECT count(*) FROM memory_notes WHERE bot_id IN ($1, $2) "
                    "AND last_recalled_at IS NOT NULL",
                    bot_id,
                    other_bot,
                )
                == 0
            )

            audit = _audit(bot_id).model_copy(
                update={"action_type": "react", "target_msg_id": "101", "emoji_id": "76"}
            )
            await store.save_audit_log(audit)
            row = await observer.fetchrow(
                "SELECT action_type, target_msg_id, emoji_id FROM decision_audit_logs "
                "WHERE bot_id = $1 AND group_id = $2",
                bot_id,
                200,
            )
            assert row is not None and tuple(row) == ("react", "101", "76")
        finally:
            bot_ids = [bot_id, other_bot]
            await observer.execute(
                "DELETE FROM memory_notes WHERE bot_id = ANY($1::text[])", bot_ids
            )
            await observer.execute(
                "DELETE FROM user_impressions WHERE bot_id = ANY($1::text[])", bot_ids
            )
            await observer.execute(
                "DELETE FROM context_summaries WHERE bot_id = ANY($1::text[])", bot_ids
            )
            await observer.execute("DELETE FROM decision_audit_logs WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_real_postgres_m2_upgrade_and_downgrade() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    schema = f"test_{uuid4().hex}"
    engine = create_async_engine(make_url(dsn).set(drivername="postgresql+asyncpg"))

    def migrate(connection: sa.Connection) -> None:
        config = Config(_ALEMBIC_INI)
        config.attributes["connection"] = connection
        upgrade(config, "0001_m1_core_tables")
        connection.execute(
            sa.text(
                "INSERT INTO group_messages "
                "(bot_id, group_id, msg_id, sender_qq, sender_alias, content, created_at) "
                "VALUES ('m1', 200, '100', 300, 'U1', 'message', now())"
            )
        )
        upgrade(config, "0006_async_tool_jobs")
        connection.execute(
            sa.text(
                "INSERT INTO tool_jobs (id, bot_id, group_id, tool_name, status, request_text, "
                "requester_qq, requester_alias, origin_msg_id, origin_context_generation, origin_seq, "
                "created_at, expires_at) VALUES ('legacy', 'm1', 200, 'draw', 'queued', 'cat', 1, 'U1', "
                "'100', 0, 0, now(), now())"
            )
        )
        upgrade(config, "head")
        assert connection.scalar(sa.text("SELECT initiator FROM tool_jobs")) == "user_request"
        with pytest.raises(sa.exc.IntegrityError), connection.begin_nested():
            connection.execute(sa.text("UPDATE tool_jobs SET initiator = 'invalid'"))
        asset_sql = sa.text(
            "INSERT INTO media_assets (bot_id, sha256, rel_path, size_bytes, asset_kind, "
            "origin_source, origin_group_id) VALUES ('m1', 'same-hash', 'media/cat.png', 100, "
            "'artwork', 'operator', :group_id) RETURNING id"
        )
        first_id = connection.scalar(asset_sql, {"group_id": None})
        second_id = connection.scalar(asset_sql, {"group_id": 200})
        assert first_id and second_id and first_id != second_id
        with pytest.raises(sa.exc.IntegrityError), connection.begin_nested():
            connection.execute(asset_sql, {"group_id": None})
        connection.execute(
            sa.text(
                "INSERT INTO inspiration_queue (bot_id, source, external_id, summary, inner_thought, "
                "score, expires_at, media_asset_id) VALUES ('m1', 'rss', 'cat', 'cat', '', 1, now(), :asset_id)"
            ),
            {"asset_id": second_id},
        )
        connection.execute(
            sa.text("DELETE FROM media_assets WHERE id = :asset_id"), {"asset_id": second_id}
        )
        assert connection.scalar(sa.text("SELECT media_asset_id IS NULL FROM inspiration_queue"))
        downgrade(config, "0006_async_tool_jobs")
        inspector = sa.inspect(connection)
        assert "initiator" not in {
            row["name"] for row in inspector.get_columns("tool_jobs", schema=schema)
        }
        assert "media_assets" not in inspector.get_table_names(schema=schema)
        upgrade(config, "head")
        assert connection.scalar(sa.text("SELECT initiator FROM tool_jobs")) == "user_request"
        assert "action_type" in {
            column["name"]
            for column in sa.inspect(connection).get_columns("decision_audit_logs", schema=schema)
        }
        assert set(sa.inspect(connection).get_table_names(schema=schema)) >= {
            "memory_notes",
            "context_summaries",
            "user_impressions",
        }
        downgrade(config, "0001_m1_core_tables")
        inspector = sa.inspect(connection)
        assert set(inspector.get_table_names(schema=schema)) == {
            "alembic_version",
            "decision_audit_logs",
            "group_messages",
        }
        assert "action_type" not in {
            column["name"] for column in inspector.get_columns("decision_audit_logs", schema=schema)
        }
        assert connection.scalar(sa.text("SELECT content FROM group_messages")) == "message"

    try:
        async with engine.begin() as connection:
            await connection.execute(sa.schema.CreateSchema(schema))
            await connection.execute(
                sa.text("SELECT set_config('search_path', :schema_path, true)"),
                {"schema_path": f"{schema}, public"},
            )
            # Keep the migration version separate from the already migrated test database.
            version = sa.Table(
                "alembic_version",
                sa.MetaData(),
                sa.Column("version_num", sa.String(32), primary_key=True),
                schema=schema,
            )
            await connection.execute(sa.schema.CreateTable(version))
            await connection.run_sync(migrate)
            await connection.execute(sa.schema.DropSchema(schema, cascade=True))
    finally:
        await engine.dispose()


@pytest.mark.pg
async def test_real_postgres_m3_inspiration_queue_and_reset_watermark() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")
    bot_id = f"m3_{uuid4().hex}"
    other_bot = f"{bot_id}_other"
    now = datetime.now(UTC)
    first = InspirationItem(
        bot_id=bot_id,
        source="rss",
        external_id="1",
        summary="Old railway station",
        score=9.5,
        topics=[" Architecture ", "architecture", "railway"],
        created_at=now,
        expires_at=now + timedelta(hours=1),
    )
    second = first.model_copy(update={"external_id": "2", "score": 9.0})
    expired = first.model_copy(
        update={"external_id": "3", "expires_at": now - timedelta(minutes=1)}
    )
    out_of_retention = first.model_copy(
        update={"external_id": "4", "expires_at": now - timedelta(days=8)}
    )

    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))
    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            await store.save_inspirations(
                [
                    first,
                    second,
                    expired,
                    out_of_retention,
                    first.model_copy(update={"bot_id": other_bot}),
                ]
            )
            await store.save_inspirations([first.model_copy(update={"summary": "Duplicate"})])
            recalled = await store.recall_latent_inspirations(bot_id, [" ARCHITECTURE "])
            assert [item.external_id for item in recalled] == ["1", "2"]
            assert recalled[0].topics == ["architecture", "railway"]
            assert recalled[0].summary == first.summary
            assert await store.recall_latent_inspirations(bot_id, ["landscape"]) == []
            best = await store.pick_shareable_inspiration(bot_id, 9.5)
            assert best == recalled[0] and best.id is not None
            assert not await store.mark_inspiration_status(
                other_bot, best.id, InspirationStatus.SHARED
            )
            assert await store.mark_inspiration_status(bot_id, best.id, InspirationStatus.MENTIONED)
            assert not await store.mark_inspiration_status(
                bot_id, best.id, InspirationStatus.SHARED
            )
            assert await store.pick_shareable_inspiration(bot_id, 9.5) is None
            assert await store.expire_inspirations(bot_id) == 2
            states = dict(
                await observer.fetch(
                    "SELECT external_id, status FROM inspiration_queue WHERE bot_id = $1", bot_id
                )
            )
            assert states == {"1": "mentioned", "2": "latent", "3": "expired"}

            summary = _summary(bot_id, at=now)
            marker = summary.model_copy(
                update={
                    "summary_text": "",
                    "token_estimate": 0,
                    "created_at": now + timedelta(seconds=2),
                }
            )
            await store.save_summary(summary)
            await store.save_summary(marker)
            await store.save_summary(_summary(bot_id, "late_old", at=now + timedelta(seconds=1)))
            assert await store.load_recent_summaries(bot_id, 200) == [marker]
            fresh = _summary(bot_id, "fresh", at=now + timedelta(seconds=3))
            await store.save_summary(fresh)
            assert await store.load_recent_summaries(bot_id, 200) == [marker, fresh]
        finally:
            await observer.execute(
                "DELETE FROM inspiration_queue WHERE bot_id = ANY($1::text[])", [bot_id, other_bot]
            )
            await observer.execute("DELETE FROM context_summaries WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_real_postgres_proactive_share_quota_serializes_and_survives_new_pool() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")
    bot_id = f"m3_quota_{uuid4().hex}"
    config = PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=4)
    store, next_store = PgStore(config), PgStore(config)
    first_day = datetime(2026, 12, 1, tzinfo=UTC)
    next_day = first_day + timedelta(days=1)

    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        for instance in (store, next_store):
            await instance.connect()
            resources.push_async_callback(instance.close)
        try:
            reservations = await asyncio.gather(
                *(
                    instance.reserve_proactive_share(
                        bot_id,
                        200,
                        day_start=first_day,
                        at=next_day - timedelta(minutes=30),
                        daily_limit=1,
                        min_gap=timedelta(hours=2),
                    )
                    for instance in (store, next_store)
                )
            )
            assert sorted(reservations) == [False, True]
            assert not await next_store.reserve_proactive_share(
                bot_id,
                200,
                day_start=next_day,
                at=next_day + timedelta(minutes=30),
                daily_limit=1,
                min_gap=timedelta(hours=2),
            )
            assert await next_store.reserve_proactive_share(
                bot_id,
                200,
                day_start=next_day,
                at=next_day + timedelta(hours=3),
                daily_limit=1,
                min_gap=timedelta(hours=2),
            )
            assert not await store.reserve_proactive_share(
                bot_id,
                200,
                day_start=next_day,
                at=next_day + timedelta(hours=9),
                daily_limit=1,
                min_gap=timedelta(hours=2),
            )
            assert await store.reserve_proactive_share(
                bot_id,
                201,
                day_start=next_day,
                at=next_day + timedelta(hours=9),
                daily_limit=1,
                min_gap=timedelta(hours=2),
            )
        finally:
            await observer.execute("DELETE FROM decision_audit_logs WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_real_postgres_reset_uses_receipt_order_even_when_source_times_disagree() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    bot_id = f"m3_reset_{uuid4().hex}"
    profile = runtime_config(
        BotProfile, bot_id=bot_id, self_id=10, nickname="Bot", persona_prompt=""
    )
    first = _message("first", bot_id=bot_id, created_at=_NOW + timedelta(seconds=3))
    old_reply = _message(
        "old_reply", bot_id=bot_id, created_at=_NOW + timedelta(microseconds=750_000)
    ).model_copy(update={"is_bot": True})
    new = _message("new", bot_id=bot_id, created_at=_NOW)
    following = _message("following", bot_id=bot_id, created_at=_NOW + timedelta(seconds=1))

    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))
    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            await store.save_message(first)
            await store.save_message(old_reply)
            cold = GroupSession(profile, 200)
            cold.warmup(await store.load_recent_messages_after_reset(bot_id, 200))

            async def save_marker(candidate: ContextSummary) -> ContextSummary:
                resolved = await store.resolve_reset_watermark(candidate)
                await store.save_summary(resolved)
                return resolved

            marker = await cold.reset_context_durably(save_marker)
            assert marker.uses_receipt_order
            assert marker.covered_until_msg_id == old_reply.msg_id
            assert marker.covered_until_at == first.created_at

            await store.save_message(new)
            await store.save_message(following)
            # The fallback time is later than both arrivals, so receiving both proves
            # that the stored reset anchor is used and applied before the history limit.
            rows = await store.load_recent_messages_after_reset(bot_id, 200, marker, limit=2)
            assert rows == [new, following]
            restored = GroupSession(profile, 200)
            restored.warmup(rows, [marker], history_after_reset=True)
            assert list(restored.buffer) == [new, following]

            summary = _summary(bot_id, "covered", at=marker.created_at + timedelta(seconds=1))
            await store.save_summary(summary)
            assert await store.load_recent_summaries(bot_id, 200, limit=1) == [marker, summary]

            unknown = marker.model_copy(
                update={"covered_until_msg_id": "missing", "covered_until_at": _NOW}
            )
            assert await store.load_recent_messages_after_reset(bot_id, 200, unknown, limit=1) == [
                following
            ]
        finally:
            await observer.execute("DELETE FROM context_summaries WHERE bot_id = $1", bot_id)
            await observer.execute("DELETE FROM group_messages WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_real_postgres_reset_resolves_latest_unique_receipt_after_duplicate() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    bot_id = f"m3_retry_{uuid4().hex}"
    profile = runtime_config(
        BotProfile, bot_id=bot_id, self_id=10, nickname="Bot", persona_prompt=""
    )
    first = _message("a", bot_id=bot_id, created_at=_NOW + timedelta(seconds=2))
    second = _message("b", bot_id=bot_id, created_at=_NOW + timedelta(microseconds=500_000))
    repeated = first.model_copy(update={"content": "retry"})
    fresh = _message("c", bot_id=bot_id, created_at=_NOW)

    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))
    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            for message in (first, second, repeated, second.model_copy(update={"group_id": 201})):
                await store.save_message(message)

            session = GroupSession(profile, 200)
            session.warmup([first, second, repeated])

            async def save_marker(candidate: ContextSummary) -> ContextSummary:
                assert candidate.covered_until_msg_id == repeated.msg_id
                resolved = await store.resolve_reset_watermark(candidate)
                await store.save_summary(resolved)
                return resolved

            marker = await session.reset_context_durably(save_marker)
            assert marker.uses_receipt_order
            assert marker.covered_until_msg_id == second.msg_id
            assert marker.covered_until_at == first.created_at
            assert await store.load_recent_summaries(bot_id, 200) == [marker]

            await store.save_message(fresh)
            restored = await store.load_recent_messages_after_reset(bot_id, 200, marker)
            assert restored == [fresh]
            cold = GroupSession(profile, 200)
            cold.warmup(restored, [marker], history_after_reset=True)
            assert list(cold.buffer) == [fresh]
        finally:
            await observer.execute("DELETE FROM context_summaries WHERE bot_id = $1", bot_id)
            await observer.execute("DELETE FROM group_messages WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_real_postgres_automatic_reset_uses_source_time_after_duplicate_receipt() -> None:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")

    bot_id = f"m3_auto_reset_{uuid4().hex}"
    profile = runtime_config(
        BotProfile, bot_id=bot_id, self_id=10, nickname="Bot", persona_prompt=""
    )
    first = _message("a", bot_id=bot_id)
    second = _message("b", bot_id=bot_id, created_at=_NOW + timedelta(seconds=1))
    repeated = first.model_copy(update={"content": "retry"})
    fresh = _message("c", bot_id=bot_id, created_at=_NOW + timedelta(seconds=2))

    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))
    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        await store.connect()
        resources.push_async_callback(store.close)
        try:
            for message in (first, second, repeated):
                await store.save_message(message)

            session = GroupSession(profile, 200)
            session.warmup([first, second, repeated])
            marker = session.reset_context()
            assert marker is not None
            assert not marker.uses_receipt_order
            assert marker.covered_until_msg_id == first.msg_id
            await store.save_summary(marker)
            (restored_marker,) = await store.load_recent_summaries(bot_id, 200)
            assert restored_marker == marker

            await store.save_message(fresh)
            restored = await store.load_recent_messages_after_reset(bot_id, 200, restored_marker)
            assert restored == [fresh]
        finally:
            await observer.execute("DELETE FROM context_summaries WHERE bot_id = $1", bot_id)
            await observer.execute("DELETE FROM group_messages WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_group_emoji_stats_updates_are_additive_and_bot_scoped(m4_store) -> None:
    store, bot_id = m4_store
    human = GroupEmojiStats(
        group_id=200,
        emoji_id="49",
        emoji_type="1",
        human_use_count=1,
        last_used_at=_NOW,
    )
    await asyncio.gather(*(store.increment_group_emoji_stats(bot_id, human) for _ in range(5)))
    await store.increment_group_emoji_stats(
        bot_id,
        human.model_copy(
            update={
                "human_use_count": 0,
                "bot_use_count": 1,
                "positive_feedback_count": 2,
                "last_used_at": None,
            }
        ),
    )
    await store.increment_group_emoji_stats(bot_id, human.model_copy(update={"group_id": 201}))
    stats = {row.group_id: row for row in await store.load_group_emoji_stats(bot_id)}
    assert stats[200] == human.model_copy(
        update={
            "human_use_count": 5,
            "bot_use_count": 1,
            "positive_feedback_count": 2,
        }
    )
    assert stats[201].human_use_count == 1
    assert await store.load_group_emoji_stats(f"{bot_id}_other") == []


@pytest.mark.pg
async def test_tool_jobs_lifecycle_and_interrupted_recovery(m4_store) -> None:
    from kairos.subagent.types import ToolJobRecord

    store, bot_id = m4_store
    now = datetime.now(UTC)
    first = ToolJobRecord(
        id=uuid4().hex,
        bot_id=bot_id,
        group_id=200,
        tool_name="web",
        request_text="research",
        requester_qq=10,
        requester_alias="requester",
        origin_msg_id="2",
        origin_context_generation=5,
        origin_seq=17,
        created_at=now,
        expires_at=now + timedelta(minutes=3),
    )
    second = first.model_copy(
        update={
            "id": uuid4().hex,
            "created_at": now + timedelta(seconds=1),
            "tool_name": "draw",
            "initiator": "bot_autonomous",
        }
    )
    expired = first.model_copy(update={"id": uuid4().hex, "expires_at": now - timedelta(seconds=1)})
    try:
        for job in (first, second, expired):
            await store.create_tool_job(job)
        first.started_at = second.started_at = expired.started_at = now
        assert await store.mark_tool_job_running(first)
        assert await store.mark_tool_job_running(second)
        assert not await store.mark_tool_job_running(expired)
        first.status = "succeeded"
        first.finished_at = now
        first.result_summary = "verified"
        first.result_payload = {"sources": ["https://example.com"]}
        assert await store.finish_tool_job(first)
        assert not await store.finish_tool_job(first)
        assert await store.mark_tool_job_delivered(first.id, "receipt")
        assert await store.mark_tool_job_delivered(first.id, "receipt")
        assert not await store.mark_tool_job_delivered(first.id, "different")
        assert await store.cancel_stale_tool_jobs(bot_id) == 2
        recent = await store.list_recent_tool_jobs(bot_id, 200)
        assert recent[0].id == second.id and recent[0].status == "cancelled"
        assert recent[0].initiator == "bot_autonomous"
        records = {job.id: job for job in recent}
        assert records[expired.id].status == "expired"
        assert records[first.id].delivered_msg_id == "receipt"
        assert records[first.id].result_payload == first.result_payload
        assert records[first.id].initiator == "user_request"
        assert not await store.list_recent_tool_jobs(bot_id, 201)
    finally:
        await store._connected_pool().execute("DELETE FROM tool_jobs WHERE bot_id = $1", bot_id)


@pytest.mark.pg
async def test_dreaming_sweeps_receipts_and_promotes_each_shard(
    m4_store: tuple[PgStore, str],
) -> None:
    store, bot_id = m4_store
    profile = _dreaming_profile(bot_id)
    profile.compaction.epoch_trigger_messages = 20
    profile.memory.m1_max_items = 3
    profile.memory.memory_snapshot_max_tokens = 20
    now = datetime.now(UTC)
    messages = [
        _message(
            str(index),
            bot_id=bot_id,
            created_at=now - timedelta(seconds=5 if index > 37 else 3600 + index),
        ).model_copy(update={"content": f"周末徒步第 {index} 次记录"})
        for index in range(1, 47)
    ]
    for msg in messages:
        await store.save_message(msg)
    assert await store.load_unextracted_messages_page(bot_id, 200, 5) == messages[:5]

    extraction_batches: list[list[str]] = []
    promotion_sizes: list[int] = []

    async def respond(model_key, prompt, **_kwargs):
        payload = json.loads(prompt[-1].content)
        if model_key == "worker":
            evicted = payload["evicted_messages"]
            extraction_batches.append([item["id"] for item in evicted])
            return _dreaming_response(
                {
                    "facts": [
                        {"summary_text": item["text"], "source_msg_ids": [item["id"]]}
                        for item in evicted
                    ],
                    "retain_ids": [],
                }
            )
        facts = payload["facts"]
        if promotion_sizes:
            assert [topic["title"] for topic in payload["existing_topics"]] == ["Hiking"]
            assert payload["group_tree"]
        promotion_sizes.append(len(facts))
        return _dreaming_response(
            {
                "promotions": [
                    {
                        "item_id": item["id"],
                        "topic": "Hiking" if len(promotion_sizes) == 1 else "HIKING",
                        "summary_text": item["summary_text"],
                    }
                    for item in facts
                ]
            }
        )

    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = respond
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    try:
        # A later live epoch can arrive after an earlier model failure.
        assert await worker.extract_epoch(profile, 200, [messages[4]])
        assert (await store.load_unextracted_messages(bot_id, 200, 20)) == messages[5:25]

        audit = await worker.run_dreaming(profile, at=now)
        assert audit is not None
        assert extraction_batches == [
            [msg.msg_id for msg in batch]
            for batch in (messages[:5], messages[5:25], messages[25:45])
        ]
        assert promotion_sizes == [16, 16, 13]
        assert (await store.load_unextracted_messages_page(bot_id, 200, 20)) == messages[45:]
        assert (await worker.run_dreaming(profile, at=now + timedelta(days=1))) is not None
        assert extraction_batches[-1] == ["46"]
        assert await store.load_unextracted_messages_page(bot_id, 200, 20) == []
        nodes, _ = await store.load_memory_tree(bot_id, "group", 200)
        assert [node.title for node in nodes if node.node_type == "topic"] == ["Hiking"]
        assert {tuple(node.source_msg_ids) for node in nodes if node.node_type == "leaf"} == {
            (msg.msg_id,) for msg in messages
        }
    finally:
        await worker.shutdown()


@pytest.mark.pg
async def test_full_vector_recall_finds_old_nodes_and_refreshes_after_updates(
    m4_store: tuple[PgStore, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, bot_id = m4_store
    root_id, seed = await _leaf(store, bot_id, "徒步走到了灯塔")
    assert seed.id is not None
    target = await store.save_memory_node(
        seed.model_copy(update={"embedding_json": [1, 0, 0], "updated_at": _NOW})
    )
    topic = await store.save_memory_node(
        seed.model_copy(update={"id": None, "node_type": "topic", "title": "旅行"})
    )
    assert topic.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=root_id, child_id=topic.id, edge_cost=3)
    )
    archived = await store.save_memory_node(
        seed.model_copy(
            update={
                "id": None,
                "status": "folded_archive",
                "summary_text": "在沙洲捡贝壳",
                "embedding_json": [0, 1, 0],
                "updated_at": _NOW,
            }
        )
    )
    assert archived.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=topic.id, child_id=archived.id, edge_cost=12)
    )
    for index in range(130):
        row = await store.save_memory_node(
            seed.model_copy(
                update={
                    "id": None,
                    "summary_text": f"今日整理档案 {index}",
                    "utility_score": 5,
                    "embedding_json": [0, 0, 1],
                    "updated_at": _NOW + timedelta(days=1),
                }
            )
        )
        assert row.id is not None
        await store.save_memory_edge(
            MemoryTreeEdge(bot_id=bot_id, parent_id=root_id, child_id=row.id)
        )
    fallback, _ = await store.load_memory_tree_candidates(
        bot_id, "group", 200, has_embedding_query=True
    )
    assert target.id not in {node.id for node in fallback}

    load_vectors = AsyncMock(wraps=store.load_memory_tree_vectors)
    monkeypatch.setattr(store, "load_memory_tree_vectors", load_vectors)
    embedding = AsyncMock(spec=EmbeddingClient, **{"embed.return_value": [[1, 0, 0]]})
    provider = PgMemoryProvider(
        store,
        None,
        adaptive_store=store,
        embedding_client=embedding,
        memory_config=runtime_config(MemoryConfig),
    )
    query = "where did we go"
    for _ in range(2):
        hits = await provider.recall_memory_tree(bot_id, 200, [], [], query=query)
        assert [hit.node.id for hit in hits] == [target.id]
    load_vectors.assert_awaited_once()

    await store.save_memory_node(
        target.model_copy(
            update={"embedding_json": [0, 0, 1], "updated_at": _NOW + timedelta(days=2)}
        )
    )
    assert await provider.recall_memory_tree(bot_id, 200, [], [], query=query) == []
    assert load_vectors.await_count == 2

    embedding.embed.return_value = [[0, 1, 0]]
    assert await provider.recall_memory_tree(bot_id, 200, [], [], query=query) == []
    hits = await provider.recall_memory_tree(bot_id, 200, [], [], query=query, deep_recall=True)
    assert [(hit.node.id, hit.path_cost) for hit in hits] == [(archived.id, 15)]


@pytest.mark.pg
async def test_media_registry_keeps_group_identity_visibility_usage_and_expiry(m4_store) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    draft = MediaAsset(
        bot_id=bot_id,
        sha256="a" * 64,
        rel_path="media/aa/shared.png",
        size_bytes=123,
        width=48,
        height=48,
        mime_type="image/png",
        asset_kind="sticker",
        origin_source="group_collect",
        origin_group_id=200,
        origin_user_qq=42,
        tags=["挥手"],
        embedding_json=[1.0, 0.0],
        caption="挥手",
    )
    first = await store.upsert_media_asset(draft)
    updated = await store.upsert_media_asset(draft.model_copy(update={"usage_hint": "见面问好"}))
    assert first.id == updated.id and updated.usage_hint == "见面问好"
    assert updated.embedding_json == [1.0, 0.0]
    second = await store.upsert_media_asset(draft.model_copy(update={"origin_group_id": 201}))
    assert second.id != first.id
    public = await store.upsert_media_asset(
        draft.model_copy(
            update={
                "origin_group_id": None,
                "visibility": "bot_public",
                "sha256": "b" * 64,
                "rel_path": "artworks/cloud.png",
                "origin_source": "image_gen",
                "asset_kind": "artwork",
            }
        )
    )
    expired, quarantined = [
        await store.upsert_media_asset(
            draft.model_copy(
                update={
                    "sha256": ch * 64,
                    "expires_at": expiry,
                    "visibility": visibility,
                    "rel_path": path,
                }
            )
        )
        for ch, expiry, visibility, path in (
            ("c", now - timedelta(seconds=1), "bot_public", "media/cc/expired.png"),
            ("d", None, "quarantined", "media/dd/quarantined.png"),
        )
    ]
    await store.upsert_media_asset(
        draft.model_copy(
            update={
                "sha256": "e" * 64,
                "expires_at": now - timedelta(seconds=1),
            }
        )
    )
    assert await store.get_media_asset(bot_id, first.id, group_id=201) is None
    assert await store.get_media_asset_by_path(bot_id, first.rel_path, group_id=202) is None
    assert await store.get_media_asset_by_path(bot_id, first.rel_path, group_id=201) == second
    assert await store.get_media_asset(bot_id, expired.id, group_id=200) is None
    assert await store.get_media_asset(bot_id, quarantined.id, group_id=200) is None
    assert await store.get_media_asset("other", public.id, group_id=200) is None
    assert await store.get_media_asset_by_sha(bot_id, draft.sha256, origin_group_id=200) == updated
    await store.record_media_group_usage(bot_id, 201, first.id)
    await asyncio.gather(
        *(
            store.record_media_group_usage(
                bot_id, 200, public.id, at=now - timedelta(seconds=offset)
            )
            for offset in range(4)
        )
    )
    usage_a = {
        asset.id: (count, last)
        for asset, count, last in await store.list_visible_media_assets(bot_id, 200)
    }
    usage_b = {
        asset.id: (count, last)
        for asset, count, last in await store.list_visible_media_assets(bot_id, 201)
    }
    assert usage_a == {first.id: (0, None), public.id: (4, now)}
    assert usage_b == {second.id: (0, None), public.id: (0, None)}
    assert await store.list_visible_media_assets(bot_id, 201, asset_kinds=["artwork"]) == [
        (public, 0, None)
    ]
    assert await store.prune_expired_media_assets(bot_id) == [expired.rel_path]
    assert (await store.get_media_asset(bot_id, expired.id)).visibility == "quarantined"


@pytest.mark.pg
async def test_inspirations_are_delivered_independently_and_respect_linked_media(m4_store) -> None:
    store, bot_id = m4_store
    now = datetime.now(UTC)
    private = await store.upsert_media_asset(
        MediaAsset(
            bot_id=bot_id,
            sha256="a" * 64,
            rel_path="artworks/moss-1234abcd.png",
            size_bytes=100,
            asset_kind="artwork",
            origin_source="draw_subagent",
            origin_group_id=200,
        )
    )
    public = InspirationItem(
        bot_id=bot_id,
        external_id="public",
        source="rss",
        summary="一条公共见闻",
        topics=["摄影"],
        score=9,
        created_at=now,
        expires_at=now + timedelta(hours=1),
    )
    scoped = public.model_copy(
        update={
            "external_id": "group-art",
            "summary": "本群画作",
            "media_asset_id": private.id,
            "media_relpath": private.rel_path,
            "score": 8,
        }
    )
    legacy = scoped.model_copy(update={"external_id": "legacy-art", "media_asset_id": None})
    unknown = legacy.model_copy(
        update={
            "external_id": "unregistered",
            "media_relpath": "artworks/moss-8765abcd.png",
        }
    )
    await store.save_inspirations([public, scoped, legacy, unknown])
    picked = await store.pick_shareable_inspiration(bot_id, group_id=200)
    assert picked is not None and picked.external_id == public.external_id
    assert await store.mark_inspiration_status(
        bot_id, picked.id, InspirationStatus.SHARED, group_id=200
    )
    assert not await store.mark_inspiration_status(
        bot_id, picked.id, InspirationStatus.MENTIONED, group_id=200
    )
    assert await store.pick_shareable_inspiration(bot_id, group_id=201) == picked
    assert await store.mark_inspiration_status(
        bot_id, picked.id, InspirationStatus.MENTIONED, group_id=201
    )
    assert not await store.recall_latent_inspirations(bot_id, ["摄影"], group_id=201)
    visible_a = await store.recall_latent_inspirations(bot_id, ["摄影"], group_id=200)
    assert {item.external_id for item in visible_a} == {"group-art", "legacy-art"}
    linked = next(item for item in visible_a if item.external_id == scoped.external_id)
    assert linked.media_asset_id == private.id
    assert not await store.mark_inspiration_status(
        bot_id, linked.id, InspirationStatus.MENTIONED, group_id=201
    )
    assert await store.pick_shareable_inspiration(bot_id) == picked
    assert await store.mark_inspiration_status(bot_id, picked.id, InspirationStatus.SHARED)
    assert await store.pick_shareable_inspiration(bot_id) is None


@pytest.mark.pg
async def test_strict_memory_blocks_old_personal_scratchpad_and_new_dreaming_promotions(
    m4_store,
) -> None:
    store, bot_id = m4_store
    profile = _dreaming_profile(bot_id)
    now = datetime.now(UTC)
    group_a = _message(bot_id=bot_id, group_id=200, created_at=now).model_copy(
        update={"content": "摄影", "sender_alias": "U1:甲群昵称"}
    )
    group_b = group_a.model_copy(update={"group_id": 201, "sender_alias": "U2:乙群昵称"})
    user = group_a.sender_qq
    await store.record_user_alias(bot_id, 201, user, "乙群昵称", now)
    await store.upsert_user_impression(
        UserImpression(
            bot_id=bot_id,
            group_id=200,
            user_qq=user,
            nickname="甲群昵称",
            impression_summary="甲群私密印象",
            updated_at=now,
        )
    )
    await store._connected_pool().execute(
        "UPDATE user_global_profiles SET global_traits_summary = '共享摄影印象' WHERE bot_id = $1",
        bot_id,
    )
    _, personal = await _leaf(store, bot_id, "共享摄影偏好", group_id=None, owner=user)
    legacy_item = MemoryScratchpadItem(
        bot_id=bot_id,
        scope_group_id=201,
        owner_user_qq=user,
        source_node_id=personal.id,
        origin="m2_recalled",
        summary_text=personal.summary_text,
    )
    shared_config = profile.memory.model_copy(update={"isolation_mode": "scoped_shared"})
    await store.append_scratchpad(bot_id, 201, [legacy_item], shared_config)
    assert await store.load_scratchpad(bot_id, 201)
    assert await store.load_scratchpad(bot_id, 201, strict_group=True) == []
    old_attribution = MemoryAttributionRecord(
        bot_id=bot_id,
        group_id=201,
        source_node_id=personal.id,
        reply_msg_id="legacy",
        reply_text="Legacy response",
        created_at=now - timedelta(minutes=2),
    )
    await store.save_memory_attributions([old_attribution])
    assert await store.load_ready_attributions(bot_id, now, [201])
    assert not await store.load_ready_attributions(bot_id, now, [201], strict_group=True)
    with pytest.raises(ValueError, match="outside"):
        await store.append_scratchpad(bot_id, 201, [legacy_item], profile.memory, strict_group=True)

    (item,) = await store.append_scratchpad(
        bot_id,
        200,
        [
            MemoryScratchpadItem(
                bot_id=bot_id,
                scope_group_id=200,
                origin="l4a_fact",
                entity_qqs=[user],
                summary_text="我喜欢摄影器材",
            )
        ],
        profile.memory,
    )
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _dreaming_response(
        {
            "promotions": [
                {
                    "item_id": item.id,
                    "scope_type": "user",
                    "privacy": "low",
                    "owner_user_qq": user,
                    "preference": "摄影",
                    "summary_text": "喜欢摄影器材",
                }
            ]
        }
    )
    worker = AsyncMemoryWorker(llm=llm, adaptive_store=store)
    try:
        assert await worker.run_dreaming(profile, at=now) is not None
    finally:
        await worker.shutdown()
    llm.chat_completion.assert_awaited_once()
    assert "scope_type='user'" not in llm.chat_completion.await_args.args[1][0].content
    strict = PgMemoryProvider(None, None, adaptive_store=store, memory_config=profile.memory)
    own = await strict.recall(bot_id, 200, [user], [group_a])
    assert any("摄影器材" in item.summary_text for item in own.scratchpad)
    assert own.impressions and own.impressions[0].group_id == 200
    foreign = await strict.recall(bot_id, 201, [user], [group_a, group_b])
    assert foreign.scratchpad == [] and foreign.impressions == []
    shared = PgMemoryProvider(None, None, adaptive_store=store, memory_config=shared_config)
    warm = await shared.recall(bot_id, 201, [user], [group_b])
    assert any(item.source_node_id == personal.id for item in warm.scratchpad)
    assert [item.impression_summary for item in warm.impressions] == ["共享摄影印象"]
