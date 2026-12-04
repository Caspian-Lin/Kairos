"""Read scoped memory trees and assemble the group's working memory."""

import asyncio
import heapq
import re
from collections import Counter, defaultdict
from collections.abc import Awaitable, Iterable, Sequence
from datetime import UTC, datetime

import structlog

from kairos.config import MemoryConfig
from kairos.harness.compactor import estimate_tokens
from kairos.models import (
    MemoryRecallHit,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    NormalizedMessage,
    UserImpression,
    WarmMemory,
)
from kairos.protocols import (
    AdaptiveMemoryProvider,
    AdaptiveMemoryStore,
    EmbeddingClient,
    MemoryStore,
    SummaryStore,
)

_log = structlog.get_logger()
_WORDS = re.compile(r"[a-z][a-z0-9_-]{1,31}|[\u3400-\u9fff]+")
_EN_STOP = frozenset(
    [
        "about",
        "and",
        "are",
        "can",
        "could",
        "did",
        "for",
        "from",
        "had",
        "has",
        "have",
        "how",
        "just",
        "like",
        "more",
        "not",
        "our",
        "out",
        "that",
        "the",
        "their",
        "them",
        "then",
        "there",
        "these",
        "they",
        "this",
        "too",
        "was",
        "were",
        "what",
        "when",
        "which",
        "who",
        "will",
        "with",
        "would",
        "you",
        "your",
    ]
)
_ZH_STOP = re.compile(
    r"今天|昨天|刚才|现在|大家|这个|那个|我们|你们|[我你他她它的了是在和有也都就很呢吗吧啊呀]"
)


def extract_keywords(messages: Sequence[NormalizedMessage], max_keywords: int = 8) -> list[str]:
    if max_keywords <= 0:
        return []
    return _keywords((message.content for message in reversed(messages[-16:])), max_keywords)


def _keywords(texts: Iterable[str], limit: int) -> list[str]:
    counts: Counter[str] = Counter()
    for text in texts:
        for word in _WORDS.findall(text[:256].casefold()):
            if word.isascii():
                if word not in _EN_STOP:
                    counts[word] += 1
                continue
            for phrase in _ZH_STOP.split(word):
                if 2 <= len(phrase) <= 8:
                    counts[phrase] += 1
                if len(phrase) > 2:
                    counts.update(phrase[index : index + 2] for index in range(len(phrase) - 1))
    return [word for word, _ in counts.most_common(limit)]


async def _load[Item](
    source: str, query: Awaitable[list[Item]] | None, bot_id: str, group_id: int
) -> list[Item]:
    if query is None:
        return []
    try:
        return await query
    except Exception as exc:  # noqa: BLE001 - A failed source must not hide other memory.
        _log.warning(
            "memory_recall_source_failed",
            source=source,
            bot_id=bot_id,
            group_id=group_id,
            error_type=type(exc).__name__,
        )
        return []


def memory_path_costs(
    nodes: Sequence[MemoryTreeNode],
    edges: Sequence[MemoryTreeEdge],
    budget: float,
    *,
    deep_recall: bool = False,
) -> dict[int, float]:
    """Traverse each root in increasing path cost, including hot shortcuts."""
    traversable = {
        node.id: node
        for node in nodes
        if node.id is not None
        and node.status != "superseded"
        and (deep_recall or node.status != "folded_archive")
    }
    children: dict[int, list[MemoryTreeEdge]] = defaultdict(list)
    for edge in edges:
        parent, child = traversable.get(edge.parent_id), traversable.get(edge.child_id)
        if (
            parent is not None
            and child is not None
            and (
                edge.bot_id == parent.bot_id == child.bot_id
                and parent.scope_type == child.scope_type
                and parent.scope_group_id == child.scope_group_id
                and parent.owner_user_qq == child.owner_user_qq
            )
        ):
            children[edge.parent_id].append(edge)
    pending = [(0.0, node_id) for node_id, node in traversable.items() if node.node_type == "root"]
    heapq.heapify(pending)
    costs: dict[int, float] = {}
    while pending:
        cost, node_id = heapq.heappop(pending)
        if cost > budget:
            break
        if node_id not in costs:
            costs[node_id] = cost
            for edge in children[node_id]:
                if edge.child_id not in costs and cost + edge.edge_cost <= budget:
                    heapq.heappush(pending, (cost + edge.edge_cost, edge.child_id))
    return costs


def bound_scratchpad(
    items: Sequence[MemoryScratchpadItem], config: MemoryConfig
) -> list[MemoryScratchpadItem]:
    notes = sorted(
        (item for item in items if item.origin == "l2_note"),
        key=lambda item: (item.created_at, item.id or 0),
        reverse=True,
    )
    retained_notes = {id(item) for item in notes[: config.m1_max_notes]}
    kept = [item for item in items if item.origin != "l2_note" or id(item) in retained_notes]
    sizes = [estimate_tokens(item.summary_text) for item in kept]
    running_size = sum(sizes)
    while len(kept) > config.m1_max_items or running_size > config.memory_snapshot_max_tokens:
        oldest = min(
            range(len(kept)),
            key=lambda index: (
                kept[index].origin not in {"m2_recalled", "l4c_assoc"},
                kept[index].last_accessed_at or kept[index].created_at,
                index,
            ),
        )
        kept.pop(oldest)
        running_size -= sizes.pop(oldest)
    return kept


def current_speaker_names(messages: Sequence[NormalizedMessage]) -> dict[int, str]:
    return {
        message.sender_qq: message.sender_alias
        for message in messages
        if not (message.is_bot or message.is_peer_bot)
    }


def render_scratchpad(
    items: Sequence[MemoryScratchpadItem],
    messages: Sequence[NormalizedMessage] | None,
    config: MemoryConfig,
) -> list[MemoryScratchpadItem]:
    names = current_speaker_names(messages) if messages is not None else None
    active_ids = {msg_id for msg in messages or () for msg_id in (msg.msg_id, msg.last_msg_id)}
    now = datetime.now(UTC)
    live = []
    for item in items:
        if item.expires_at is not None and item.expires_at <= now:
            continue
        if item.origin == "l4a_fact" and active_ids.intersection(item.source_msg_ids):
            continue
        if (
            names is not None
            and item.origin in {"m2_recalled", "l4c_assoc"}
            and item.owner_user_qq is not None
        ):
            name = names.get(item.owner_user_qq)
            if name is None:
                continue
            item = item.model_copy(update={"summary_text": f"{name}：{item.summary_text}"})
        live.append(item)
    return bound_scratchpad(live, config)


class PgMemoryProvider(AdaptiveMemoryProvider):
    def __init__(
        self,
        memory_store: MemoryStore | None,
        summary_store: SummaryStore | None,
        *,
        max_impressions_recalled: int = 10,
        max_notes_recalled: int = 5,
        max_persisted_summaries: int = 3,
        adaptive_store: AdaptiveMemoryStore | None = None,
        memory_config: MemoryConfig | None = None,
        embedding_client: EmbeddingClient | None = None,
    ) -> None:
        self._memory_store = memory_store
        self._summary_store = summary_store
        self._max_impressions = max_impressions_recalled
        self._max_notes = max_notes_recalled
        self._max_summaries = max_persisted_summaries
        self._adaptive_store = adaptive_store
        self._memory_config = memory_config
        self._embedding_client = embedding_client

    async def recall(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
        *,
        trigger_message: NormalizedMessage | None = None,
    ) -> WarmMemory:
        if self._adaptive_store is not None:
            return await self._recall_adaptive(bot_id, group_id, active_user_qqs, recent_messages)
        user_ids = list(dict.fromkeys(active_user_qqs))[: self._max_impressions]
        keywords = extract_keywords(recent_messages) if self._max_notes else []
        query_text = " ".join(message.content[:120] for message in recent_messages[-4:]).strip()
        impressions_query = (
            self._memory_store.load_user_impressions(bot_id, group_id, user_ids)
            if self._memory_store is not None and user_ids
            else None
        )
        notes_query = (
            self._memory_store.recall_memory_notes(
                bot_id, group_id, keywords, query_text, self._max_notes
            )
            if self._memory_store is not None and self._max_notes and (keywords or query_text)
            else None
        )
        summaries_query = (
            self._summary_store.load_recent_summaries(bot_id, group_id, self._max_summaries)
            if self._summary_store is not None and self._max_summaries
            else None
        )
        impressions, notes, summaries = await asyncio.gather(
            _load("impressions", impressions_query, bot_id, group_id),
            _load("notes", notes_query, bot_id, group_id),
            _load("summaries", summaries_query, bot_id, group_id),
        )
        return WarmMemory(
            impressions=impressions[: self._max_impressions],
            notes=notes[: self._max_notes],
            summaries=summaries[-self._max_summaries :] if self._max_summaries else [],
        )

    async def recall_memory_tree(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
        *,
        deep_recall: bool = False,
        query: str | None = None,
        trigger_message: NormalizedMessage | None = None,
    ) -> list[MemoryRecallHit]:
        store = self._adaptive_store
        config = self._memory_config
        if store is None or config is None or not self._max_notes:
            return []
        scoped_messages = [
            message
            for message in recent_messages
            if message.bot_id == bot_id and message.group_id == group_id
        ]
        names = current_speaker_names(scoped_messages)
        users = [qq for qq in dict.fromkeys(active_user_qqs) if qq in names][
            : self._max_impressions
        ]
        terms = _keywords((query,), 12) if query is not None else extract_keywords(scoped_messages)
        if not terms and query and query.strip():
            terms = [query.strip().casefold()[:256]]
        budget = config.deep_budget if deep_recall else config.normal_budget
        trees = await asyncio.gather(
            store.load_memory_tree(bot_id, "group", group_id),
            *(store.load_memory_tree(bot_id, "user", qq) for qq in users),
        )
        results: list[tuple[int, MemoryRecallHit]] = []
        for index, (nodes, edges) in enumerate(trees):
            owner = users[index - 1] if index else None
            nodes = [
                node
                for node in nodes
                if node.bot_id == bot_id
                and (
                    (index == 0 and node.scope_type == "group" and node.scope_group_id == group_id)
                    or (
                        owner is not None
                        and node.scope_type == "user"
                        and node.owner_user_qq == owner
                    )
                )
            ]
            paths = memory_path_costs(nodes, edges, budget, deep_recall=deep_recall)
            for node in nodes:
                if (
                    node.node_type != "leaf"
                    or node.id not in paths
                    or not node.summary_text.strip()
                ):
                    continue
                text = " ".join([node.title, node.summary_text, *node.cue_terms]).casefold()
                score = sum(term in text for term in terms)
                if score or (owner is not None and query is None):
                    results.append(
                        (
                            score,
                            MemoryRecallHit(
                                node=node,
                                path_cost=paths[node.id],
                                display_name=names.get(owner) if owner is not None else None,
                            ),
                        )
                    )
        results.sort(
            key=lambda row: (
                -row[0],
                row[1].path_cost,
                -row[1].node.utility_score,
                row[1].node.id or 0,
            )
        )
        return [hit for _, hit in results[: self._max_notes]]

    async def _recall_adaptive(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
    ) -> WarmMemory:
        store = self._adaptive_store
        config = self._memory_config
        assert store is not None
        users = list(dict.fromkeys(active_user_qqs))[: self._max_impressions]
        local, global_profiles, summaries, hits = await asyncio.gather(
            _load(
                "impressions",
                store.load_user_impressions(bot_id, group_id, users) if users else None,
                bot_id,
                group_id,
            ),
            _load(
                "global_profiles",
                store.load_global_profiles(bot_id, users) if users else None,
                bot_id,
                group_id,
            ),
            _load(
                "summaries",
                self._summary_store.load_recent_summaries(bot_id, group_id, self._max_summaries)
                if self._summary_store is not None and self._max_summaries
                else None,
                bot_id,
                group_id,
            ),
            _load(
                "memory_tree",
                self.recall_memory_tree(bot_id, group_id, users, recent_messages),
                bot_id,
                group_id,
            ),
        )
        scratchpad = await _load(
            "scratchpad",
            store.append_scratchpad(bot_id, group_id, recall_items(bot_id, group_id, hits), config)
            if hits and config is not None
            else store.load_scratchpad(bot_id, group_id),
            bot_id,
            group_id,
        )
        if hits and not scratchpad:
            scratchpad = await _load(
                "scratchpad", store.load_scratchpad(bot_id, group_id), bot_id, group_id
            )
        names = current_speaker_names(
            [msg for msg in recent_messages if (msg.bot_id, msg.group_id) == (bot_id, group_id)]
        )
        local_by_qq = {item.user_qq: item for item in local}
        traits = {item.user_qq: item for item in global_profiles if item.global_traits_summary}
        impressions = []
        for qq in users:
            current = local_by_qq.get(qq)
            shared = traits.get(qq)
            alias = names.get(qq)
            if shared is not None and alias is not None:
                text = shared.global_traits_summary
                if current is not None and current.impression_summary:
                    text = f"{current.impression_summary} / {text}"
                impressions.append(
                    UserImpression(
                        bot_id=bot_id,
                        group_id=group_id,
                        user_qq=qq,
                        nickname=alias.split(":", 1)[-1],
                        impression_summary=text,
                        affinity_score=current.affinity_score if current else shared.affinity_score,
                        updated_at=max(current.updated_at, shared.updated_at)
                        if current
                        else shared.updated_at,
                    )
                )
            elif current is not None:
                impressions.append(
                    current.model_copy(update={"nickname": alias.split(":", 1)[-1]})
                    if alias
                    else current
                )
        return WarmMemory(scratchpad=scratchpad, impressions=impressions, summaries=summaries)


def recall_items(
    bot_id: str, group_id: int, hits: Sequence[MemoryRecallHit], *, associative: bool = False
) -> list[MemoryScratchpadItem]:
    return [
        MemoryScratchpadItem(
            bot_id=bot_id,
            scope_group_id=group_id,
            owner_user_qq=hit.node.owner_user_qq,
            origin="l4c_assoc" if associative else "m2_recalled",
            source_node_id=hit.node.id,
            source_msg_ids=hit.node.source_msg_ids if hit.node.scope_type == "group" else [],
            entity_qqs=hit.node.entity_qqs,
            summary_text=hit.node.summary_text,
            cue_terms=hit.node.cue_terms,
        )
        for hit in hits
        if hit.node.id is not None
    ]
