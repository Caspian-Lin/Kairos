from runtime_config_fixture import runtime_config

"""M4 replays through real OneBot WebSockets and local model HTTP endpoints."""

import asyncio
import json
import os
import time
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

import aiohttp
import asyncpg
import httpx
import pytest
from aiohttp import web
from structlog.processors import TimeStamper
from structlog.testing import capture_logs

from kairos.admin.server import AdminServer
from kairos.config import AdminUIConfig, BotProfile, OneBotWSConfig, PostgresConfig
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.llm.router import LLMRouter
from kairos.main import MultiBotManager
from kairos.memory.pg_store import PgStore
from kairos.memory.provider import bound_scratchpad
from kairos.models import (
    CoalesceTier,
    DreamingAuditRecord,
    EmojiCatalogEntry,
    MemoryAttributionVerdict,
    MemoryExtractionWatermark,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    UserAlias,
    UserGlobalProfile,
)
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

from .test_e2e_pipeline import MemoryStore, OneBotPeer, SentMessage, _cancel

_GROUP_A = 80001
_GROUP_B = 80002
_SELF = 42001
_USER = 44501
_TOKEN = "disposable-m4-replay"
_TIMEOUT = 6
_MEMORY_TABLES = (
    "memory_attribution_log",
    "memory_scratchpad",
    "memory_tree_edges",
    "memory_tree_nodes",
    "memory_dreaming_logs",
    "memory_extraction_watermarks",
    "user_global_profiles",
    "user_impressions",
    "reaction_emoji_catalog",
    "group_emoji_stats",
    "decision_audit_logs",
    "context_summaries",
    "group_messages",
)


class MemoryReplayStore(MemoryStore, PgStore):
    """Keep the runtime and worker real while replacing their database boundary."""

    def __init__(self) -> None:
        MemoryStore.__init__(self)
        self.next_id = count(1)
        self.scratch: dict[tuple[str, int], list[MemoryScratchpadItem]] = defaultdict(list)
        self.nodes: list[MemoryTreeNode] = []
        self.edges: list[MemoryTreeEdge] = []
        self.profiles: dict[tuple[str, int], UserGlobalProfile] = {}
        self.catalog: dict[tuple[str, str, str], EmojiCatalogEntry] = {}
        self.watermarks: dict[tuple[str, int], MemoryExtractionWatermark] = {}
        self.dreams: list[DreamingAuditRecord] = []
        self.attributions: list[Any] = []

    async def list_history_groups(self, bot_id, allowed_groups, limit=None):
        groups = sorted(
            {
                group_id
                for owner, group_id, _ in self.messages
                if owner == bot_id and (not allowed_groups or group_id in allowed_groups)
            }
        )
        return groups[:limit]

    async def load_recent_messages_after_reset(self, bot_id, group_id, watermark=None, limit=40):
        rows = await self.load_recent_messages(bot_id, group_id, limit)
        return [
            row for row in rows if watermark is None or row.created_at > watermark.covered_until_at
        ]

    async def resolve_reset_watermark(self, watermark):
        return watermark

    async def load_scratchpad(self, bot_id, group_id, *, strict_group=False):
        user_nodes = (
            {node.id for node in self.nodes if node.scope_type == "user"} if strict_group else set()
        )
        return [
            item for item in self.scratch[bot_id, group_id] if item.source_node_id not in user_nodes
        ]

    async def append_scratchpad(
        self, bot_id, group_id, items, config, *, watermark=None, strict_group=None
    ):
        if strict_group is None:
            strict_group = config.isolation_mode == "strict_group"
        previous = self.watermarks.get((bot_id, group_id))
        if (
            watermark is not None
            and previous is not None
            and watermark.covered_until_at <= previous.covered_until_at
        ):
            return await self.load_scratchpad(bot_id, group_id, strict_group=strict_group)
        if watermark is not None:
            self.watermarks[bot_id, group_id] = watermark
        current = self.scratch[bot_id, group_id]
        linked = {item.source_node_id for item in current if item.source_node_id is not None}
        for item in items:
            if item.source_node_id in linked:
                continue
            expiry = item.expires_at
            if item.origin == "l2_note":
                expiry = item.created_at + timedelta(hours=config.m1_note_ttl_hours)
            current.append(item.model_copy(update={"id": next(self.next_id), "expires_at": expiry}))
            if item.source_node_id is not None:
                linked.add(item.source_node_id)
        self.scratch[bot_id, group_id] = bound_scratchpad(current, config)
        return await self.load_scratchpad(bot_id, group_id, strict_group=strict_group)

    async def replace_scratchpad(
        self, bot_id, group_id, items, config, *, watermark=None, replace_ids=None
    ):
        kept = {item.id for item in items if item.id is not None}
        self.scratch[bot_id, group_id] = [
            item
            for item in self.scratch[bot_id, group_id]
            if item.id in kept or (replace_ids is not None and item.id not in replace_ids)
        ]
        if watermark is not None:
            self.watermarks[bot_id, group_id] = watermark
        return await self.append_scratchpad(
            bot_id, group_id, [item for item in items if item.id is None], config
        )

    async def prepare_extraction(self, bot_id, group_id, messages):
        previous = self.watermarks.get((bot_id, group_id))
        messages = [
            msg for msg in messages if previous is None or msg.latest_at > previous.covered_until_at
        ]
        if not messages:
            return [], None
        tail = messages[-1]
        return messages, MemoryExtractionWatermark(
            bot_id=bot_id,
            group_id=group_id,
            covered_until_msg_id=tail.last_msg_id,
            covered_until_at=tail.latest_at,
        )

    async def load_extraction_watermark(self, bot_id, group_id):
        return self.watermarks.get((bot_id, group_id))

    async def load_unextracted_messages(self, bot_id, group_id, limit):
        return await self.load_unextracted_messages_page(bot_id, group_id, limit)

    async def load_unextracted_messages_page(self, bot_id, group_id, limit):
        previous = self.watermarks.get((bot_id, group_id))
        rows = [
            row
            for (owner, group, _), row in self.messages.items()
            if (owner, group) == (bot_id, group_id)
            and (previous is None or row.latest_at > previous.covered_until_at)
        ]
        return rows[:limit]

    async def list_live_memory_groups(self, bot_id, allowed_groups):
        return list(allowed_groups)

    async def save_memory_node(self, node):
        saved = node.model_copy(update={"id": next(self.next_id)})
        self.nodes.append(saved)
        return saved

    async def save_memory_edge(self, edge):
        self.edges.append(edge)

    async def load_memory_tree(self, bot_id, scope_type, scope_id):
        nodes = [
            node
            for node in self.nodes
            if node.bot_id == bot_id
            and node.scope_type == scope_type
            and (node.scope_group_id if scope_type == "group" else node.owner_user_qq) == scope_id
        ]
        ids = {node.id for node in nodes}
        return nodes, [
            edge for edge in self.edges if edge.parent_id in ids and edge.child_id in ids
        ]

    async def record_user_alias(self, bot_id, group_id, user_qq, alias, seen_at):
        key = bot_id, user_qq
        profile = self.profiles.get(key, UserGlobalProfile(bot_id=bot_id, user_qq=user_qq))
        known = [
            item
            for item in profile.known_aliases
            if (item.group_id, item.alias) != (group_id, alias)
        ]
        known.append(
            UserAlias(group_id=group_id, alias=alias, first_seen_at=seen_at, last_seen_at=seen_at)
        )
        value = profile.model_copy(update={"known_aliases": known, "primary_alias": alias})
        self.profiles[key] = value
        return value

    async def load_global_profiles(self, bot_id, user_qqs):
        return [self.profiles[bot_id, qq] for qq in user_qqs if (bot_id, qq) in self.profiles]

    async def search_global_profiles(self, bot_id, query, limit=50):
        return [
            profile
            for (owner, _), profile in self.profiles.items()
            if owner == bot_id
            and (
                query in str(profile.user_qq)
                or any(query in item.alias for item in profile.known_aliases)
            )
        ][:limit]

    async def load_group_impressions(self, bot_id, user_qq):
        return []

    async def load_emoji_catalog(self, bot_id):
        return [entry for (owner, _, _), entry in self.catalog.items() if owner == bot_id]

    async def save_emoji_catalog_entry(self, bot_id, entry):
        self.catalog[bot_id, entry.emoji_id, entry.emoji_type] = entry

    async def save_memory_attributions(self, records, *, strict_group=False):
        self.attributions.extend(
            record.model_copy(update={"id": next(self.next_id)}) for record in records
        )

    async def load_ready_attributions(
        self, bot_id, at, allowed_groups, limit=50, *, strict_group=False
    ):
        return [
            item
            for item in self.attributions
            if item.bot_id == bot_id
            and item.verdict == MemoryAttributionVerdict.PENDING
            and at >= item.created_at + timedelta(seconds=90)
            and (not allowed_groups or item.group_id in allowed_groups)
        ][:limit]

    async def load_memory_attributions(
        self, bot_id, *, group_id=None, source_node_id=None, verdict=None, limit=50
    ):
        return [
            item
            for item in self.attributions
            if item.bot_id == bot_id
            and (group_id is None or item.group_id == group_id)
            and (source_node_id is None or item.source_node_id == source_node_id)
            and (verdict is None or item.verdict == verdict)
        ][:limit]

    async def load_attribution_replies(self, record):
        return []

    async def load_attribution_source(self, record):
        return next(node.summary_text for node in self.nodes if node.id == record.source_node_id)

    async def decide_memory_attribution(self, bot_id, attribution_id, verdict, reason):
        for index, item in enumerate(self.attributions):
            if item.id == attribution_id and item.bot_id == bot_id:
                self.attributions[index] = item.model_copy(
                    update={"verdict": verdict, "reason": reason}
                )
                if verdict == MemoryAttributionVerdict.CONTRADICTED:
                    self.nodes = [
                        node.model_copy(update={"status": "superseded"})
                        if node.id == item.source_node_id
                        else node
                        for node in self.nodes
                    ]
                    for key, entries in self.scratch.items():
                        self.scratch[key] = [
                            entry
                            for entry in entries
                            if entry.source_node_id != item.source_node_id
                        ]
                return True
        return False

    async def load_dreaming_logs(self, bot_id, *, local_date=None, limit=50):
        return [
            entry
            for entry in self.dreams
            if entry.bot_id == bot_id and (local_date is None or entry.local_date == local_date)
        ][-limit:]

    async def apply_dreaming(self, record, promotions):
        self.dreams.append(record)
        return record

    async def prune_expired_scratchpad(self, bot_id):
        return 0


@pytest.fixture(params=["memory", pytest.param("pg", marks=pytest.mark.pg)])
async def replay_store(request) -> AsyncIterator[tuple[str, PgStore]]:
    bot_id = f"m4-{uuid4().hex}"
    if request.param == "memory":
        yield bot_id, MemoryReplayStore()
        return
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        pytest.skip("KAIROS_TEST_PG_DSN is unset")
    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=4))
    await store.connect()
    try:
        yield bot_id, store
    finally:
        await store.close()
        connection = await asyncpg.connect(dsn)
        try:
            for table in _MEMORY_TABLES:
                await connection.execute(f"DELETE FROM {table} WHERE bot_id = $1", bot_id)
        finally:
            await connection.close()


class Peer(OneBotPeer):
    def __init__(self, socket):
        super().__init__(_SELF, socket)
        self.reject_reactions = False

    async def receive_actions(self):
        async for frame in self._socket:
            action = frame.json()
            kind = action["action"]
            retcode = 0
            if kind == "set_msg_emoji_like":
                retcode = 1200 if self.reject_reactions else 0
                self._reactions.put_nowait(action)
                data = {"result": retcode == 0}
            elif kind == "get_status":
                data = {"online": True}
            elif kind == "get_group_list":
                data = []
            elif kind == "get_group_info":
                data = {}
            else:
                assert kind == "send_group_msg"
                msg_id = next(self._ids)
                self._sends.put_nowait(SentMessage(msg_id, action["params"]["message"]))
                data = {"message_id": msg_id}
            await self._socket.send_json(
                {
                    "status": "ok" if not retcode else "failed",
                    "retcode": retcode,
                    "data": data,
                    "echo": action["echo"],
                }
            )

    async def message(self, msg_id, content, *, group_id=_GROUP_A, alias="群友甲", timestamp=None):
        await self.send_event(
            {
                "post_type": "message",
                "message_type": "group",
                "group_id": group_id,
                "message_id": msg_id,
                "user_id": _USER,
                "sender": {"nickname": alias, "card": ""},
                "time": int(time.time()) if timestamp is None else timestamp,
                "message": content,
            }
        )

    async def notice(self, emoji_id, *, msg_id=10):
        await self.send_event(
            {
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "group_id": _GROUP_A,
                "message_id": msg_id,
                "user_id": _USER,
                "is_add": True,
                "likes": [{"emoji_id": str(emoji_id), "emoji_type": "1", "count": 1}],
            }
        )


def _plan(speak=True, reactions=(), reason="测试判定"):
    return json.dumps(
        {
            "speak": speak,
            "react_intents": [
                {"target_msg_id": f"#{target}", "mood": mood} for target, mood in reactions
            ],
            "reason": reason,
        },
        ensure_ascii=False,
    )


def _choices(*targets, emoji="76"):
    return json.dumps(
        {
            "reactions": [
                {"target_msg_id": f"#{target}", "emoji_id": emoji, "emoji_type": "1"}
                for target in targets
            ]
        }
    )


class Models:
    def __init__(self):
        self.planned: dict[str, deque[str]] = defaultdict(deque)
        self.requests: list[tuple[str, dict[str, Any]]] = []

    def plan(self, role, *results):
        self.planned[role].extend(results)

    async def complete(self, request):
        body = await request.json()
        model = body["model"]
        first = body["messages"][0]["content"]
        tail = body["messages"][-1]["content"]
        if model == "worker":
            role = next(
                (
                    key
                    for key, text in (
                        ("l4a", "中立客观的群聊事件与信息记录员"),
                        ("l4c", "联想线索"),
                        ("l4b", "verdicts"),
                        ("l4d", "将所有有信息量的群聊事件"),
                    )
                    if text in first
                ),
                "summary",
            )
        else:
            role = "gate" if model == "chat" and "是否参与群聊" in tail else model
        self.requests.append((role, body))
        if self.planned[role]:
            output = self.planned[role].popleft()
        else:
            output = {
                "gate": _plan(False),
                "l4a": '{"facts":[]}',
                "l4b": '{"decisions":[]}',
                "l4c": '{"queries":["摄影"]}',
                "l4d": '{"promotions":[]}',
                "summary": "纪元压缩保留的重点",
                "chat": "收到这一批消息。",
                "reaction": '{"reactions":[]}',
            }[role]
        return web.json_response({"choices": [{"message": {"content": output}}]})


async def _eventually(check: Callable[[], Any]):
    async with asyncio.timeout(_TIMEOUT):
        while not (found := check()):
            await asyncio.sleep(0.01)
        return found


async def _stored(fetch, predicate):
    async with asyncio.timeout(_TIMEOUT):
        while True:
            value = await fetch()
            if predicate(value):
                return value
            await asyncio.sleep(0.01)


async def _noop():
    return None


class Replay:
    def __init__(self, bot_id, store, models, peer, manager, logs, traces, http, admin):
        self.bot_id, self.store, self.models, self.peer = bot_id, store, models, peer
        self.manager, self.logs, self.traces, self.http, self.admin = (
            manager,
            logs,
            traces,
            http,
            admin,
        )

    @property
    def runtime(self):
        return self.manager.runtimes[_SELF]

    async def trace(self, msg_id, outcome=None):
        return await _eventually(
            lambda: next(
                (
                    trace
                    for trace in self.traces.list_recent(bot_id=self.bot_id, event_type="message")
                    if trace.msg_id == str(msg_id) and (outcome is None or trace.outcome == outcome)
                ),
                None,
            )
        )

    async def api(self, path):
        url = f"http://127.0.0.1:{self.admin.port}/api/bots/{self.bot_id}{path}"
        async with self.http.get(url, headers={"Authorization": f"Bearer {_TOKEN}"}) as resp:
            assert resp.status == 200, await resp.text()
            return await resp.json()


@asynccontextmanager
async def _replay(bot_id, store, **options):
    models = Models()
    gateway = OneBotWSGateway(OneBotWSConfig(port=0))
    logs, traces = LogRingBuffer(), PipelineTraceStore()
    audit = AuditLogger(store)
    webapp = web.Application()
    webapp.router.add_post("/v1/chat/completions", models.complete)
    async with AsyncExitStack() as resources:
        resources.enter_context(capture_logs(processors=[TimeStamper(fmt="iso"), logs.processor]))
        runner = web.AppRunner(webapp, shutdown_timeout=1)
        await runner.setup()
        resources.push_async_callback(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        provider_url = f"http://127.0.0.1:{runner.addresses[0][1]}/v1"
        profile_options = {
            "gate": {"enabled": True},
            "coalesce": {
                "calm_quiet_seconds": 0.015,
                "fast_quiet_seconds": 0.015,
                "active_quiet_seconds": 0.015,
                "burst_quiet_seconds": 0.015,
            },
            **options,
        }
        profile = runtime_config(
            BotProfile,
            bot_id=bot_id,
            self_id=_SELF,
            nickname="安雅",
            persona_prompt="你是安雅。",
            allowed_groups=[_GROUP_A, _GROUP_B],
            trigger_names=["安雅"],
            gate_model_key="chat",
            reaction_model_key="reaction",
            worker_model_key="worker",
            attribution_model_key="worker",
            association_model_key="worker",
            dreaming_model_key="worker",
            llm={
                key: {"model": key, "base_url": provider_url, "api_key": _TOKEN, "max_retries": 0}
                for key in ("chat", "reaction", "worker")
            },
            **profile_options,
        )
        llm = LLMRouter(profile.llm, transport=httpx.AsyncHTTPTransport(trust_env=False))
        resources.push_async_callback(llm.aclose)
        resources.push_async_callback(audit.drain)
        manager = MultiBotManager(
            [profile],
            store,
            llm,
            gateway,
            audit,
            memory_store=store,
            summary_store=store,
            trace_store=traces,
        )
        resources.push_async_callback(manager.shutdown)
        gateway.on_group_event = manager.handle_group_event
        gateway.on_emoji_like_notice = manager.handle_emoji_like_notice
        await gateway.start()
        resources.push_async_callback(gateway.stop)
        admin = AdminServer(
            AdminUIConfig(enabled=True, port=0, access_token=_TOKEN),
            manager,
            gateway,
            logs,
            traces,
            reload_profiles=_noop,
            request_restart=lambda: None,
        )
        await admin.start()
        resources.push_async_callback(admin.stop)
        http = await resources.enter_async_context(aiohttp.ClientSession())
        socket = await resources.enter_async_context(
            http.ws_connect(
                f"http://127.0.0.1:{gateway.port}/onebot/v11/ws",
                headers={"X-Self-ID": str(_SELF)},
            )
        )
        peer = Peer(socket)
        resources.push_async_callback(_cancel, asyncio.create_task(peer.receive_actions()))
        yield Replay(bot_id, store, models, peer, manager, logs, traces, http, admin)


async def _leaf(store, bot_id, title, *, group_id=_GROUP_A, owner=None, cost=2, folded=False):
    scope = "user" if owner is not None else "group"
    scope_id = owner if owner is not None else group_id
    fields = {
        "bot_id": bot_id,
        "scope_type": scope,
        "scope_group_id": group_id if owner is None else None,
        "owner_user_qq": owner,
    }
    existing, _ = await store.load_memory_tree(bot_id, scope, scope_id)
    root = next((node for node in existing if node.node_type == "root"), None)
    if root is None:
        root = await store.save_memory_node(MemoryTreeNode(**fields, node_type="root", title="根"))
    node = await store.save_memory_node(
        MemoryTreeNode(
            **fields,
            node_type="leaf",
            title=title,
            summary_text=title,
            cue_terms=[title],
            entity_qqs=[owner] if owner is not None else [],
            status="folded_archive" if folded else "active",
        )
    )
    await store.save_memory_edge(
        MemoryTreeEdge(
            bot_id=bot_id,
            parent_id=root.id,
            child_id=node.id,
            edge_cost=cost,
        )
    )
    return node


def _model_text(body):
    return "\n".join(turn["content"] for turn in body["messages"])


async def test_noisy_burst_retains_absolute_window(replay_store):
    async with _replay(
        *replay_store,
        coalesce={"calm_max_batch": 100, "active_max_batch": 100, "burst_max_batch": 100},
    ) as case:
        for msg_id in range(1, 26):
            await case.peer.message(msg_id, f"这一轮有意义的输入编号 {msg_id}")
        session = await _eventually(lambda: case.runtime.sessions.get(_GROUP_A))
        await _eventually(lambda: len(session.buffer) == 25)
        coalescer = session.coalescer
        status = coalescer.status()
        assert status.tier is CoalesceTier.BURST and status.inbound_rate_per_min == 25
        batch = coalescer._batch
        assert batch is not None
        assert batch.deadline == pytest.approx(min(batch.quiet_at + 8, batch.first_at + 25))
        before = batch.deadline, batch.meaningful
        await case.peer.message(26, "+1")
        await case.peer.message(27, [{"type": "image", "data": {"file": "fake.jpg"}}])
        await _eventually(lambda: len(session.buffer) == 27)
        assert before == (batch.deadline, batch.meaningful)
        assert not case.models.requests


async def test_quote_uses_one_gate_and_one_mapping_then_shared_l2(replay_store):
    async with _replay(
        *replay_store,
        gate={"enabled": True, "enable_gate_reactions": True, "decision_prompt": "及时回应引用"},
        reaction_cooldown={
            "max_per_turn": 2,
            "min_human_messages_between": 0,
            "same_emoji_cooldown_seconds": 0,
        },
        system_rules={"l1b": "只做门控判断。", "l1c": "只做候选映射。", "l2": "只生成群聊正文。"},
        system_reminders={"l1c": "优先温和表情", "l2": "先回答追问"},
    ) as case:
        case.models.plan("chat", "第一条正文。", "接上你的引用。")
        await case.peer.message(10, "安雅，请先回复这一条。")
        first = await case.peer.next_send()
        await case.trace(10)
        case.models.plan("gate", _plan(True, [(1, "赞"), (3, "赞")], "引用了刚才的话"))
        case.models.plan("reaction", _choices(1, 3))
        await case.peer.message(11, f"[CQ:reply,id={first.msg_id}]再说说这个。")
        assert [
            str((await case.peer.next_reaction())["params"]["message_id"]) for _ in range(2)
        ] == ["10", "11"]
        sent = await case.peer.next_send()
        assert "接上你的引用" in str(sent.segments)
        trace = await case.trace(11)
        window = next(step.detail for step in trace.steps if step.stage == "L0_coalesce")
        assert window["tier"] == "fast"
        assert (window["quiet_wait_seconds"], window["max_wait_seconds"]) == (0.015, 1.5)
        assert window["inbound_rate_per_min"] == 2
        roles = [role for role, _ in case.models.requests]
        assert roles == ["chat", "gate", "reaction", "chat"]
        _, gate = case.models.requests[1]
        _, reaction = case.models.requests[2]
        _, chat = case.models.requests[3]
        assert "is_reply_to_bot=true" in _model_text(gate)
        gate_history = gate["messages"][1:-1]
        chat_history = chat["messages"][1:-1]
        assert [turn["role"] for turn in chat_history] == ["user", "assistant", "user"]
        assert chat_history[1] == gate_history[1]
        for index in (0, 2):
            assert chat_history[index]["content"] == gate_history[index]["content"] + " [我贴了:赞]"
        assert "引用了刚才的话" in _model_text(chat)
        for request, rules in (
            (gate, "只做门控判断。"),
            (reaction, "只做候选映射。"),
            (chat, "只生成群聊正文。"),
        ):
            assert request["messages"][0]["content"].startswith(
                f"<system_rules>\n{rules}\n</system_rules>"
            )
        inspected_gate = next(
            op["request_context"] for op in trace.operations if op.get("request_context")
        )
        assert inspected_gate["zones"][0]["content"] == gate["messages"][0]["content"]
        assert trace.request_context["zones"][0]["content"] == chat["messages"][0]["content"]
        gate_tail = gate["messages"][-1]["content"]
        chat_tail = chat["messages"][-1]["content"]
        assert "<working_memory>" not in gate_tail and "<working_memory>" not in chat_tail
        assert "及时回应引用" in gate_tail and "及时回应引用" not in chat_tail
        assert "先回答追问" in chat_tail and "先回答追问" not in gate_tail
        assert (
            "<system-reminder>\n优先温和表情\n</system-reminder>"
            in reaction["messages"][0]["content"]
        )
        assert json.loads(reaction["messages"][1]["content"])["react_intents"]
        assert "<回复 #2：第一条正文。>" in _model_text(gate)
        assert "[m10]" not in _model_text(chat)


@pytest.mark.parametrize("replay_store", [pytest.param("pg", marks=pytest.mark.pg)], indirect=True)
async def test_postgres_history_paginates_receipts_and_warms_a_cold_context(replay_store):
    bot_id, store = replay_store
    async with _replay(
        bot_id, store, gate={"enabled": True, "enable_gate_reactions": True}
    ) as case:
        case.models.plan("gate", _plan(False, [(1, "赞")]))
        case.models.plan("reaction", _choices(1))
        await case.peer.message(-1779156606, "这一条保存给下次启动。")
        assert (await case.peer.next_reaction())["params"]["message_id"] == "-1779156606"
        await case.trace(-1779156606, "GATE_REACT")
        await case.peer.message(90, "另一个群的独立记录", group_id=_GROUP_B)
        await case.trace(90, "GATE_SILENT")

    async with _replay(bot_id, store) as cold:
        cold.runtime.start_background()
        await _eventually(lambda: cold.runtime.sessions.get(_GROUP_A))
        assert cold.models.requests == []
        assert (await cold.api("/history/groups"))["group_ids"] == [str(_GROUP_A), str(_GROUP_B)]
        path = f"/groups/{_GROUP_A}"
        latest = await cold.api(f"{path}/history?limit=1")
        [receipt] = latest["messages"]
        assert receipt["event_kind"] == "reaction" and receipt["is_bot"]
        assert receipt["reply_to_msg_id"] == "-1779156606" and latest["next_before"]
        page = await cold.api(f"{path}/history?before={latest['next_before']}")
        assert [row["msg_id"] for row in page["messages"]] == ["-1779156606"]
        assert page["next_before"] is None
        assert len((await cold.api(f"/groups/{_GROUP_B}/history"))["messages"]) == 1
        async with cold.http.get(
            f"http://127.0.0.1:{cold.admin.port}/api/bots/{bot_id}/groups/999/history",
            headers={"Authorization": f"Bearer {_TOKEN}"},
        ) as denied:
            assert denied.status == 404
        preview = await cold.api(f"{path}/context")
        assert preview["has_session"]
        history = [turn for turn in preview["turns"] if not turn.get("stage_tail")]
        assert [turn["role"] for turn in history] == ["user"]
        assert "[我贴了:赞]" in history[0]["content"] and "1779156606" not in str(history)
        await cold.runtime.manual_reset_group_context(_GROUP_A)
        reset = await cold.api(f"{path}/context")
        assert not any(turn["role"] == "assistant" for turn in reset["turns"])
        assert len((await cold.api(f"{path}/history"))["messages"]) == 2


async def test_gate_silence_writes_audit_trace_and_log_but_no_m0_action(replay_store):
    async with _replay(*replay_store) as case:
        await case.peer.message(10, "这是一句无须接话的闲聊。")
        trace = await case.trace(10, "GATE_SILENT")
        assert any(
            step.stage == "L1b_model_gate" and step.status == "filtered" for step in trace.steps
        )
        gate_call = next(op for op in trace.operations if op["stage"] == "L1b_model_gate")
        [attempt] = gate_call["attempts"]
        assert attempt["request_json"] == case.models.requests[-1][1]
        assert attempt["response_json"]["choices"][0]["message"]["content"] == gate_call["output"]
        write = next(op for op in trace.operations if op["name"] == "decision_audit_logs")
        assert write["write_record"]["stale_action"] == "GATE_SILENT"
        assert write["write_record"]["final_reply"] is None
        assert write["write_record"]["context_snapshot"]
        await _eventually(
            lambda: any(
                entry["event"] == "pipeline_decision"
                and entry["fields"].get("outcome") == "GATE_SILENT"
                for entry in case.logs.recent(limit=30)
            )
        )
        if isinstance(case.store, MemoryReplayStore):
            audit = await case.store.next_audit()
            assert (audit.stale_action, audit.action_type) == ("GATE_SILENT", "silent")
        else:

            async def audit_status():
                return await case.store._connected_pool().fetchrow(
                    "SELECT id, stale_action, action_type FROM decision_audit_logs WHERE bot_id=$1",
                    case.bot_id,
                )

            row = await _stored(audit_status, bool)
            assert write["row_id"] == str(row["id"])
            assert (row["stale_action"], row["action_type"]) == ("GATE_SILENT", "silent")
        rows = await _stored(lambda: case.store.load_recent_messages(case.bot_id, _GROUP_A), bool)
        assert [row.msg_id for row in rows] == ["10"] and not any(row.is_bot for row in rows)
        assert [row.msg_id for row in case.runtime.sessions[_GROUP_A].buffer] == ["10"]
        await case.peer.expect_no_send()


async def test_gate_header_timeout_keeps_new_arrivals_for_the_next_turn(replay_store, monkeypatch):
    first_request = asyncio.Event()
    complete = Models.complete

    async def delay_first_round(self, request):
        body = await request.json()
        context = " ".join(message["content"] for message in body["messages"])
        if "第一轮等待响应头" in context and "留到下一轮处理" not in context:
            first_request.set()
            await asyncio.sleep(0.6)
        return await complete(self, request)

    monkeypatch.setattr(Models, "complete", delay_first_round)
    async with _replay(
        *replay_store,
        gate={"enabled": True, "timeout_seconds": 0.12, "fail_open": True},
    ) as case:
        await case.peer.message(101, "第一轮等待响应头")
        await asyncio.wait_for(first_request.wait(), _TIMEOUT)
        await case.peer.message(102, "留到下一轮处理")
        first = await case.trace(101, "GATE_SILENT")
        second = await case.trace(102, "GATE_SILENT")
        first_gate = next(s for s in first.steps if s.stage == "L1b_model_gate")
        assert first_gate.detail["error_type"] == "response_headers_timeout"
        assert first_gate.detail["first_text_timeout_seconds"] == 10
        assert first_gate.detail["reason"] == "gate_fallback_closed"
        attempts = next(op["attempts"] for op in first.operations if op["kind"] == "llm")
        assert len(attempts) == 3
        assert all("留到下一轮处理" not in str(item["request_json"]) for item in attempts)
        [next_attempt] = next(op["attempts"] for op in second.operations if op["kind"] == "llm")
        assert "留到下一轮处理" in str(next_attempt["request_json"])
        assert next_attempt["http_status"] == 200
        await case.peer.expect_no_send()


async def test_passive_emoji_discovery_then_two_failures_cool_down(replay_store):
    async with _replay(
        *replay_store, gate={"enabled": True, "enable_gate_reactions": True}
    ) as case:
        await case.peer.notice("444")
        await _stored(
            lambda: case.store.load_emoji_catalog(case.bot_id),
            lambda entries: any(entry.emoji_id == "444" and entry.verified for entry in entries),
        )
        case.peer.reject_reactions = True
        for msg_id in (10, 11):
            case.models.plan("gate", _plan(False, [(msg_id - 9, "回应")]))
            case.models.plan("reaction", _choices(msg_id - 9, emoji="444"))
            await case.peer.message(msg_id, f"请测试反馈候选编号 {msg_id}。")
            assert (await case.peer.next_reaction())["params"]["emoji_id"] == "444"
            await case.trace(msg_id)
        entries = await _stored(
            lambda: case.store.load_emoji_catalog(case.bot_id),
            lambda entries: any(
                entry.emoji_id == "444" and entry.consecutive_failures == 2 for entry in entries
            ),
        )
        cooled = next(entry for entry in entries if entry.emoji_id == "444")
        assert cooled.cooldown_until > datetime.now(UTC) + timedelta(days=6)
        case.models.plan("gate", _plan(False, [(3, "回应")]))
        case.models.plan("reaction", _choices(3, emoji="444"))
        await case.peer.message(12, "进入冷却后的反馈。")
        await case.trace(12)
        assert "444" not in _model_text(case.models.requests[-1][1])
        assert case.peer._reactions.empty()


async def test_epoch_changes_b_only_after_compaction(replay_store):
    async with _replay(
        *replay_store,
        memory={"enabled": True, "dreaming_mode": "off"},
        compaction={"enabled": True, "epoch_soft_messages": 2, "epoch_trigger_messages": 5},
    ) as case:
        ts = int(time.time())
        await case.peer.message(10, "第 10 条未覆盖历史。", timestamp=ts)
        await case.trace(10)
        worker = case.manager.memory_worker
        assert worker is not None
        note = worker.schedule_note(case.runtime.profile, _GROUP_A, "等下一条补充")
        assert note is not None
        await note
        await case.peer.message(11, "第 11 条未覆盖历史。", timestamp=ts + 60)
        await case.trace(11)
        old, new = [body for role, body in case.models.requests if role == "gate"]
        assert old["messages"][:-1] == new["messages"][: len(old["messages"]) - 1]
        assert "[-" not in _model_text(new)
        assert "等下一条补充" in _model_text(new) and "等下一条补充" not in _model_text(old)
        for msg_id in range(12, 16):
            await case.peer.message(msg_id, f"第 {msg_id} 条消息用于触发纪元压缩。")
            await case.trace(msg_id)
        await _stored(lambda: case.store.load_recent_summaries(case.bot_id, _GROUP_A), bool)
        assert any(role == "summary" for role, _ in case.models.requests)
        assert any(
            "纪元压缩保留的重点" in body["messages"][0]["content"]
            for role, body in case.models.requests
            if role == "gate"
        )


async def test_memory_tail_extraction_attribution_and_dreaming(replay_store):
    bot_id, store = replay_store
    recalled = await _leaf(store, bot_id, "摄影")
    contradicted = await _leaf(store, bot_id, "显卡")
    folded = await _leaf(store, bot_id, "旧线稿", cost=12, folded=True)
    async with _replay(
        bot_id,
        store,
        memory={"enabled": True, "dreaming_mode": "off", "warm_trigger_messages": 1},
        compaction={"enabled": True, "epoch_soft_messages": 2, "epoch_trigger_messages": 6},
    ) as case:
        for msg_id in (10, 11):
            await case.peer.message(msg_id, "摄影和显卡都是今天要聊的题目。")
            await case.trace(msg_id)
        scratch = await _stored(
            lambda: store.load_scratchpad(bot_id, _GROUP_A),
            lambda rows: {item.source_node_id for item in rows} >= {recalled.id, contradicted.id},
        )
        assert len([item for item in scratch if item.source_node_id == recalled.id]) == 1
        case.models.plan("chat", "收到，我记下显卡这个话题。")
        await case.peer.message(12, "安雅，请确认刚才的约定。")
        await case.peer.next_send()
        await case.trace(12)
        attributions = await _stored(
            lambda: store.load_memory_attributions(
                bot_id, group_id=_GROUP_A, source_node_id=contradicted.id
            ),
            bool,
        )
        case.models.plan(
            "l4b",
            json.dumps(
                {
                    "verdicts": [
                        {
                            "id": attributions[0].id,
                            "verdict": "contradicted",
                            "reason": "群友纠正了事实",
                        }
                    ]
                }
            ),
        )
        await case.peer.message(13, "显卡的话题已经取消。")
        await case.trace(13)
        worker = case.manager.memory_worker
        assert worker is not None
        await worker.evaluate_attributions(
            case.runtime.profile, at=datetime.now(UTC) + timedelta(seconds=91)
        )
        attribution_trace = next(
            trace for trace in case.traces.list_recent(event_type="l4b") if trace.operations
        )
        assert attribution_trace.operations[0]["stage"] == "memory_model"
        nodes, _ = await store.load_memory_tree(bot_id, "group", _GROUP_A)
        assert next(node for node in nodes if node.id == contradicted.id).status == "superseded"
        for msg_id in (14, 15, 16):
            await case.peer.message(msg_id, f"继续这一轮，追加提问 {msg_id}。")
            await case.trace(msg_id)
        await _eventually(lambda: any(role == "l4a" for role, _ in case.models.requests))
        extraction = next(body for role, body in case.models.requests if role == "l4a")
        assert "evicted_messages" in _model_text(extraction)
        assert "m2_recalled" in _model_text(extraction)
        profile = case.runtime.profile
        profile.memory.dreaming_mode = "active"
        local = ZoneInfo(profile.schedule.timezone)
        at = (datetime.now(local) + timedelta(days=1)).replace(
            hour=4, minute=0, second=0, microsecond=0
        )
        await case.runtime.run_dreaming_due(at - timedelta(minutes=1))
        assert not await store.load_dreaming_logs(bot_id, local_date=at.date())
        await case.runtime.run_dreaming_due(at)
        [dreaming_trace] = case.traces.list_recent(event_type="l4d")
        assert dreaming_trace.group_id == 0
        assert [step.stage for step in dreaming_trace.steps] == [
            "dreaming_scan",
            "dreaming_plan",
            "dreaming_commit",
        ]
        assert any(trace.operations for trace in case.traces.list_recent(event_type="l4a"))
        audit = await store.load_dreaming_logs(bot_id, local_date=at.date())
        assert len(audit) == 1
        assert any(change["action"] == "skip_recalled" for change in audit[0].changes)
        await case.runtime.run_dreaming_due(at + timedelta(minutes=1))
        assert len(await store.load_dreaming_logs(bot_id, local_date=at.date())) == 1
        hits = await worker.recall_deep(
            case.runtime.profile, _GROUP_A, "旧线稿", list(case.runtime.sessions[_GROUP_A].buffer)
        )
        assert any(item.source_node_id == folded.id for item in hits)


async def test_think_and_note_actions_feed_later_turns(replay_store):
    bot_id, store = replay_store
    photo = await _leaf(store, bot_id, "摄影")
    draw = await _leaf(store, bot_id, "美术")
    async with _replay(
        bot_id,
        store,
        memory={
            "enabled": True,
            "dreaming_mode": "off",
            "warm_trigger_messages": 50,
        },
    ) as case:
        case.models.plan("l4c", '{"queries":["摄影"]}', '{"queries":["美术"]}')
        case.models.plan("chat", "发来我帮你看。<|act:think:灵感|><|act:note:等U1发图帮看构图|>")
        await case.peer.message(10, "安雅，等我发图再帮我看看。")
        sent = await case.peer.next_send()
        assert "发来我帮你看" in str(sent.segments) and "<|act:" not in str(sent.segments)
        await case.trace(10)
        await _stored(
            lambda: store.load_scratchpad(bot_id, _GROUP_A),
            lambda rows: (
                any(item.origin == "l2_note" and item.expires_at for item in rows)
                and any(
                    item.origin == "l4c_assoc" and item.source_node_id == photo.id for item in rows
                )
            ),
        )
        case.models.plan("gate", _plan(), _plan())
        case.models.plan("chat", "<|act:think:再想想|>", "看到了，构图很均衡。")
        await case.peer.message(11, "我再想一会儿。")
        await case.trace(11)
        await case.peer.expect_no_send()
        await _stored(
            lambda: store.load_scratchpad(bot_id, _GROUP_A),
            lambda rows: any(
                item.origin == "l4c_assoc" and item.source_node_id == draw.id for item in rows
            ),
        )
        await case.peer.message(12, [{"type": "image", "data": {"file": "fake.jpg"}}])
        assert "构图很均衡" in str((await case.peer.next_send()).segments)
        gate = [body for role, body in case.models.requests if role == "gate"][-1]
        assert "[图片]" in _model_text(gate) and "等U1发图帮看构图" in _model_text(gate)
        assert case.traces.list_recent(event_type="note")
        assert len(case.traces.list_recent(event_type="l4c")) == 2


async def test_cross_group_identity_uses_current_alias_and_hides_group_node(replay_store):
    bot_id, store = replay_store
    await _leaf(store, bot_id, "摄影")
    personal = await _leaf(store, bot_id, "喜欢摄影", owner=_USER)
    async with _replay(
        bot_id,
        store,
        memory={
            "enabled": True,
            "isolation_mode": "scoped_shared",
            "dreaming_mode": "off",
            "warm_trigger_messages": 1,
        },
    ) as case:
        for msg_id, alias, group in (
            (10, "甲群原名", _GROUP_A),
            (11, "甲群新名", _GROUP_A),
            (12, "乙群昵称", _GROUP_B),
        ):
            await case.peer.message(msg_id, f"聊聊摄影话题 {msg_id}。", alias=alias, group_id=group)
            await case.trace(msg_id)
        profiles = await _stored(
            lambda: store.load_global_profiles(bot_id, [_USER]),
            lambda rows: rows and len(rows[0].known_aliases) == 3,
        )
        assert {alias.alias for alias in profiles[0].known_aliases} == {
            "甲群原名",
            "甲群新名",
            "乙群昵称",
        }
        scratch = await _stored(
            lambda: store.load_scratchpad(bot_id, _GROUP_B),
            lambda rows: any(item.source_node_id == personal.id for item in rows),
        )
        assert {item.source_node_id for item in scratch} == {personal.id}
        await case.peer.message(13, "你能说说摄影吗？", alias="乙群昵称", group_id=_GROUP_B)
        await case.trace(13)
        gate = [body for role, body in case.models.requests if role == "gate"][-1]
        text = _model_text(gate)
        assert "乙群昵称" in text and "喜欢摄影" in text
        assert "甲群原名" not in text and "甲群新名" not in text


async def test_admin_budget_alias_lookup_and_five_zones(replay_store):
    bot_id, store = replay_store
    target = await _leaf(store, bot_id, "冷门叶子", cost=12, folded=True)
    await store.record_user_alias(bot_id, _GROUP_A, _USER, "历史测试昵称", datetime.now(UTC))
    async with _replay(bot_id, store, memory={"enabled": True, "dreaming_mode": "off"}) as case:
        case.models.plan("gate", _plan(False, reason="独立的门控理由"))
        await case.peer.message(10, "准备检查预览的真实内容。")
        await case.trace(10)
        params = f"/memory/tree?scope_type=group&scope_id={_GROUP_A}&budget="
        for budget, visible in [(10, False), (30, True)]:
            data = await case.api(params + str(budget))
            leaf = next(node for node in data["nodes"] if str(node["id"]) == str(target.id))
            assert leaf["visible_under_budget"] is visible
        users = await case.api("/memory/users?q=历史测试昵称")
        assert [str(user["user_qq"]) for user in users["users"]] == [str(_USER)]
        preview = await case.api(f"/groups/{_GROUP_A}/context")
        assert [part["zone"] for part in preview["zones"]] == ["A", "B", "C", "D1", "D2"]
        assert preview["gate_reason"] == "独立的门控理由"
