from runtime_config_fixture import preset_settings

"""Stage 1-C replay across OneBot, provider HTTP, Admin, and persistence."""

import asyncio
import base64
import json
import os
from collections import defaultdict, deque
from collections.abc import AsyncIterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import count
from pathlib import Path
from typing import Any
from uuid import uuid4

import aiohttp
import asyncpg
import httpx
import pytest
import yaml
from aiohttp import web
from structlog.processors import TimeStamper
from structlog.testing import capture_logs

from kairos.admin.server import AdminServer
from kairos.config import PostgresConfig, load_bot_profile, load_global_config
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.harness.tool_registry import ToolRegistry
from kairos.harness.tool_sandbox import EphemeralToolSandbox
from kairos.llm.router import LLMRouter
from kairos.main import MultiBotManager
from kairos.memory.pg_store import PgStore
from kairos.models import (
    BotFsmState,
    ContextSummary,
    InspirationItem,
    InspirationStatus,
    ToolDefinition,
    ToolSpec,
)
from kairos.runtime.bot_instance import BotRuntime
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

from .test_e2e_pipeline import _GROUP, MemoryStore, OneBotPeer, _cancel

_SELF_ID = 32_001
_ADMIN_TOKEN = "m3-loopback-admin"
_MODEL_TOKEN = "m3-loopback-model"
_IMAGE_TOKEN = "m3-loopback-image"
_TOOL_SECRET = "m3-synthetic-fact-secret"
_TIMEOUT = 4
_PNG_BASE64 = "iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAIAAAAmkwkpAAAAFElEQVR4nGNkYGhggAEmBiSAmwMAGYQAiDr6p20AAAAASUVORK5CYII="
_PNG = base64.b64decode(_PNG_BASE64)
_STICKER_BASE64 = "iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAIAAAAmkwkpAAAAE0lEQVR4nGP8v5QBDpgYGIjhAABUCwGslqCbDAAAAABJRU5ErkJggg=="
_RSS = """<rss version="2.0"><channel><title>本地资讯</title>
<item><guid>brick-building</guid><title>青砖老楼</title><description>雨后青砖的颜色</description></item>
<item><guid>low-interest</guid><title>超市折扣</title><description>本周折扣信息</description></item>
</channel></rss>"""


class _MemoryStore(MemoryStore):
    """Match PgStore's summary upsert and inspiration deduplication for offline replays."""

    def __init__(self) -> None:
        super().__init__()
        self._inspiration_ids = count(1)
        self.deliveries: set[tuple[str, int, int | None]] = set()
        self._inspirations: dict[tuple[str, str, str], InspirationItem] = {}

    async def save_summary(self, summary: ContextSummary) -> None:
        self.summaries[(summary.bot_id, summary.group_id, summary.covered_until_msg_id)] = summary

    async def save_inspirations(self, items: Sequence[InspirationItem]) -> None:
        for item in items:
            key = (item.bot_id, item.source, item.external_id)
            if key not in self._inspirations:
                self._inspirations[key] = item.model_copy(
                    update={"id": next(self._inspiration_ids)}
                )

    async def recall_latent_inspirations(
        self, bot_id: str, topics: Sequence[str], limit: int = 5, *, group_id: int | None = None
    ) -> list[InspirationItem]:
        now = datetime.now(UTC)
        return [
            item
            for item in self._inspirations.values()
            if item.bot_id == bot_id
            and item.status is InspirationStatus.LATENT
            and (bot_id, group_id, item.id) not in self.deliveries
            and now < item.expires_at
            and set(topics).intersection(item.topics)
        ][:limit]

    async def pick_shareable_inspiration(
        self, bot_id: str, min_score: float, *, group_id: int | None = None
    ) -> InspirationItem | None:
        return max(
            (
                item
                for item in self._inspirations.values()
                if item.bot_id == bot_id
                and item.status is InspirationStatus.LATENT
                and (bot_id, group_id, item.id) not in self.deliveries
                and item.score >= min_score
                and datetime.now(UTC) < item.expires_at
            ),
            key=lambda item: item.score,
            default=None,
        )

    async def mark_inspiration_status(
        self,
        bot_id: str,
        inspiration_id: int,
        status: InspirationStatus,
        *,
        group_id: int | None = None,
    ) -> bool:
        for key, item in self._inspirations.items():
            if item.bot_id == bot_id and item.id == inspiration_id:
                if group_id is not None:
                    delivery = (bot_id, group_id, inspiration_id)
                    if delivery in self.deliveries:
                        return False
                    self.deliveries.add(delivery)
                    return True
                self._inspirations[key] = item.model_copy(update={"status": status})
                return True
        return False

    async def expire_inspirations(self, bot_id: str) -> int:
        expired = 0
        for key, item in self._inspirations.items():
            if (
                item.bot_id == bot_id
                and item.status is InspirationStatus.LATENT
                and item.expires_at <= datetime.now(UTC)
            ):
                self._inspirations[key] = item.model_copy(
                    update={"status": InspirationStatus.EXPIRED}
                )
                expired += 1
        return expired


@pytest.fixture
def bot_id() -> str:
    return str(uuid4().int)


@pytest.fixture
async def store(bot_id: str) -> AsyncIterator[_MemoryStore | PgStore]:
    dsn = os.environ.get("KAIROS_TEST_PG_DSN")
    if not dsn:
        yield _MemoryStore()
        return

    async with AsyncExitStack() as resources:
        observer = await asyncpg.connect(dsn)
        resources.push_async_callback(observer.close)
        assert await observer.fetchval(
            "SELECT to_regclass('inspiration_queue') IS NOT NULL "
            "AND to_regclass('memory_scratchpad') IS NOT NULL"
        ), "Run Alembic upgrade head on the disposable test database first."
        pg = PgStore(PostgresConfig(dsn=dsn, pool_min_size=1, pool_max_size=2))
        await pg.connect()
        resources.push_async_callback(pg.close)
        try:
            yield pg
        finally:
            for table in (
                "reaction_emoji_catalog",
                "group_emoji_stats",
                "memory_attribution_log",
                "memory_scratchpad",
                "memory_tree_edges",
                "memory_tree_nodes",
                "memory_dreaming_logs",
                "memory_extraction_watermarks",
                "user_global_profiles",
                "inspiration_group_deliveries",
                "inspiration_queue",
                "media_group_usage",
                "media_assets",
                "context_summaries",
                "decision_audit_logs",
                "group_messages",
                "memory_notes",
                "user_impressions",
            ):
                await observer.execute(f"DELETE FROM {table} WHERE bot_id = $1", bot_id)


@dataclass
class _Completion:
    message: dict[str, Any]
    release: asyncio.Event | None = None


class _Providers:
    def __init__(self) -> None:
        self.responses: dict[str, deque[_Completion]] = defaultdict(deque)
        self.requests: list[dict[str, Any]] = []
        self.rss_started = asyncio.Event()
        self.release_rss: asyncio.Event | None = None
        self.image_requests: list[dict[str, Any]] = []

    def plan(self, model: str, *contents: str) -> None:
        self.responses[model].extend(_Completion({"content": content}) for content in contents)

    async def complete(self, request: web.Request) -> web.Response:
        assert request.headers.get("Authorization") == f"Bearer {_MODEL_TOKEN}"
        payload = await request.json()
        self.requests.append(payload)
        assert self.responses[payload["model"]], f"Unexpected {payload['model']} request"
        completion = self.responses[payload["model"]].popleft()
        if completion.release is not None:
            await asyncio.wait_for(completion.release.wait(), _TIMEOUT)
        return web.json_response({"choices": [{"message": completion.message}]})

    async def rss(self, _request: web.Request) -> web.Response:
        self.rss_started.set()
        if self.release_rss is not None:
            await asyncio.wait_for(self.release_rss.wait(), _TIMEOUT)
        return web.Response(text=_RSS, content_type="application/rss+xml")

    async def generate(self, request: web.Request) -> web.Response:
        assert request.headers.get("Authorization") == f"Bearer {_IMAGE_TOKEN}"
        self.image_requests.append(await request.json())
        return web.json_response({"data": [{"b64_json": _PNG_BASE64}]})

    async def wait_requests(self, count: int) -> None:
        async with asyncio.timeout(_TIMEOUT):
            while len(self.requests) < count:
                await asyncio.sleep(0.01)


@dataclass
class _Replay:
    bot_id: str
    store: _MemoryStore | PgStore
    providers: _Providers
    peer: OneBotPeer
    runtime: BotRuntime
    logs: LogRingBuffer
    client: aiohttp.ClientSession
    admin_url: str

    async def message(self, msg_id: int, text: str) -> None:
        await self.peer.group_message(msg_id, text, sender=40_000 + msg_id)

    async def decision(self, msg_id: int) -> dict[str, Any]:
        async with asyncio.timeout(_TIMEOUT):
            while True:
                for entry in self.logs.recent():
                    fields = entry["fields"]
                    if entry["event"] == "pipeline_decision" and fields["msg_id"] == str(msg_id):
                        return fields
                await asyncio.sleep(0.01)

    async def wait_saved(self, *ids: int) -> None:
        async with asyncio.timeout(_TIMEOUT):
            while True:
                history = await self.store.load_recent_messages(self.bot_id, _GROUP)
                if set(map(str, ids)) <= {message.msg_id for message in history}:
                    return
                await asyncio.sleep(0.01)

    async def api(self, path: str, *, method: str = "GET", **kwargs: Any) -> aiohttp.ClientResponse:
        return await self.client.request(
            method,
            self.admin_url + path,
            headers={"Authorization": f"Bearer {_ADMIN_TOKEN}"},
            **kwargs,
        )

    async def json(self, path: str, *, method: str = "GET", **kwargs: Any) -> Any:
        async with await self.api(path, method=method, **kwargs) as response:
            assert response.status == 200, await response.text()
            return await response.json()


@asynccontextmanager
async def _replay(
    tmp_path: Path,
    bot_id: str,
    store: _MemoryStore | PgStore,
    *,
    slow: bool = False,
    image: bool = False,
    gate_rpm_limit: int | None = None,
    tool_registry: ToolRegistry | None = None,
    tool_sandbox: EphemeralToolSandbox | None = None,
    **options: Any,
) -> AsyncIterator[_Replay]:
    providers = _Providers()
    app = web.Application()
    app.router.add_post("/v1/chat/completions", providers.complete)
    app.router.add_get("/feed.xml", providers.rss)
    app.router.add_post("/v1/images/generations", providers.generate)
    logs = LogRingBuffer(secrets=[_TOOL_SECRET])
    traces = PipelineTraceStore(secrets=[_TOOL_SECRET])

    async with AsyncExitStack() as resources:
        resources.enter_context(capture_logs(processors=[TimeStamper(fmt="iso"), logs.processor]))
        runner = web.AppRunner(app, shutdown_timeout=1)
        await runner.setup()
        resources.push_async_callback(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        provider_url = f"http://127.0.0.1:{runner.addresses[0][1]}"
        config_path = tmp_path / "global.yaml"
        settings = preset_settings()
        settings.update(nickname="安雅", persona_prompt="我是安雅，平时画插画，说话像群友。")
        settings["l1a"]["ambient_without_gate"] = True
        settings["l1b"].update(enabled=False, model="gate")
        settings["l1c"]["model"] = ""
        settings["l4a"]["model"] = "worker"
        settings["l4b"]["model"] = "worker"
        settings["l4c"]["model"] = "worker"
        settings["l4d"]["model"] = "worker"
        settings["l0"].update(
            dict.fromkeys(
                (
                    "calm_quiet_seconds",
                    "active_quiet_seconds",
                    "burst_quiet_seconds",
                    "fast_quiet_seconds",
                ),
                0,
            )
        )
        settings["schedule"].update(enabled=True, sleep_hours=[0, 0])
        settings["workspace"].update(enabled=slow, root_dir=str(tmp_path / "bots-data"))
        settings["activity"].update(
            model="worker",
            enabled=slow,
            rss_feeds=[provider_url + "/feed.xml"],
            max_daily_shares_per_group=0 if image else 2,
            min_share_gap_hours=0,
            quiet_window_minutes=[0, 120],
        )
        settings["image_gen"].update(
            enabled=image,
            model="m3-image",
            provider="openai_compatible",
            base_url=provider_url + "/v1",
            api_key=_IMAGE_TOKEN,
        )
        for stage, overrides in options.items():
            settings[stage].update(overrides)
        config_path.write_text(
            yaml.safe_dump(
                {
                    "postgres": {"dsn": "postgresql://unused"},
                    "onebot_ws": {"port": 0, "send_timeout_seconds": _TIMEOUT},
                    "admin_ui": {"enabled": True, "port": 0, "access_token": _ADMIN_TOKEN},
                    "llm_models": {
                        model: {
                            "model": model,
                            "base_url": provider_url + "/v1",
                            "api_key": _MODEL_TOKEN,
                            "max_retries": 0,
                            "rpm_limit": gate_rpm_limit if model == "gate" else None,
                        }
                        for model in ("chat", "gate", "reaction", "worker")
                    },
                    "bot": {
                        "preset": "anya",
                        "self_id": _SELF_ID,
                        "allowed_groups": [_GROUP],
                        "anya": settings,
                    },
                },
                allow_unicode=True,
            ),
            encoding="utf-8",
        )

        config = load_global_config(config_path)
        profile = load_bot_profile(config).model_copy(update={"bot_id": bot_id})
        llm = LLMRouter(
            config.llm_models, transport=httpx.AsyncHTTPTransport(http2=True, trust_env=False)
        )
        resources.push_async_callback(llm.aclose)
        activity_http = await resources.enter_async_context(httpx.AsyncClient(trust_env=False))
        audit = AuditLogger(store)
        resources.push_async_callback(audit.drain)
        gateway = OneBotWSGateway(config.onebot_ws)
        manager = MultiBotManager(
            [profile],
            store,
            llm,
            gateway,
            audit,
            bot_llm_clients={bot_id: llm.for_models(profile.llm)},
            summary_store=store,
            memory_store=store,
            inspiration_store=store,
            activity_http_client=activity_http,
            trace_store=traces,
            tool_registry=tool_registry,
            tool_sandbox=tool_sandbox,
        )
        resources.push_async_callback(manager.shutdown)
        gateway.on_group_event = manager.handle_group_event
        gateway.on_group_poke = manager.handle_group_poke
        await gateway.start()
        resources.push_async_callback(gateway.stop)

        async def reload_profiles() -> None:
            updated = load_bot_profile(load_global_config(config_path)).model_copy(
                update={"bot_id": bot_id}
            )
            await manager.reload_profiles([updated], {bot_id: llm.for_models(updated.llm)})

        admin = AdminServer(
            config.admin_ui,
            manager,
            gateway,
            logs,
            traces,
            reload_profiles=reload_profiles,
            request_restart=lambda: None,
            config_path=config_path,
        )
        await admin.start()
        resources.push_async_callback(admin.stop)
        client = await resources.enter_async_context(aiohttp.ClientSession())
        socket = await resources.enter_async_context(
            client.ws_connect(
                f"http://127.0.0.1:{gateway.port}{config.onebot_ws.path}",
                headers={"X-Self-ID": str(_SELF_ID)},
            )
        )
        peer = OneBotPeer(_SELF_ID, socket)
        resources.push_async_callback(_cancel, asyncio.create_task(peer.receive_actions()))
        yield _Replay(
            bot_id,
            store,
            providers,
            peer,
            manager.runtimes[_SELF_ID],
            logs,
            client,
            f"http://127.0.0.1:{admin.port}",
        )


def _texts(segments: list[dict[str, Any]]) -> list[str]:
    return [segment["data"]["text"] for segment in segments if segment["type"] == "text"]


async def test_e2e_gate_and_fsm_branches(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(
        tmp_path,
        bot_id,
        store,
        l1b={"enabled": True, "enable_gate_reactions": True},
        l1c={"model": "reaction"},
        gate_rpm_limit=4,
    ) as case:
        case.runtime.fsm.override(BotFsmState.SLEEPING)
        await case.message(101, "随便聊几句")
        asleep = await case.decision(101)
        assert asleep["fsm_state"] == "SLEEPING"
        assert "L1a:fsm_sleeping" in asleep["decision_branch"]
        assert asleep["outcome"] == "FILTERED"
        await case.peer.expect_no_send()
        assert case.providers.requests == []

        case.runtime.fsm.override(BotFsmState.CHATTING)
        case.providers.plan(
            "gate",
            '{"speak":false,"react_intents":[],"reason":"闲聊"}',
            '{"speak":false,"react_intents":[{"target_msg_id":"#3","mood":"赞"}],"reason":"画完了"}',
            '{"speak":true,"react_intents":[],"reason":"可以回应"}',
            '{"speak":true,"react_intents":[],"reason":"接得上"}',
        )
        case.providers.plan(
            "reaction", '{"reactions":[{"target_msg_id":"#3","emoji_id":"76","emoji_type":"1"}]}'
        )
        case.providers.plan("chat", "<|act:silent|>", "那条小巷挺好看", "我有空就去")
        await case.message(102, "纯水群")
        assert (await case.decision(102))["outcome"] == "GATE_SILENT"
        await case.message(103, "今天画完了")
        reaction = await case.peer.next_reaction()
        assert reaction["params"]["message_id"] == "103"
        assert reaction["params"]["emoji_id"] == "76"
        assert (await case.decision(103))["outcome"] == "GATE_REACT"
        await case.message(104, "这题不想说")
        veto = await case.decision(104)
        assert veto["outcome"] == "VETOED" and veto["vetoed"]
        await case.message(105, "青砖小巷")
        assert _texts((await case.peer.next_send()).segments) == ["那条小巷挺好看"]
        assert (await case.decision(105))["outcome"] == "SEND_DIRECT"
        await case.message(106, "刚才那句继续")
        assert "L1a:provider_rpm_limit" in (await case.decision(106))["decision_branch"]
        await case.message(107, f"[CQ:at,qq={_SELF_ID}]周末有空吗")
        assert _texts((await case.peer.next_send()).segments) == ["我有空就去"]
        assert "L1a:forced_trigger" in (await case.decision(107))["decision_branch"]
        await case.message(108, "又下雨了")
        assert "L1a:provider_rpm_limit" in (await case.decision(108))["decision_branch"]
        await case.peer.expect_no_send()


async def test_e2e_ephemeral_tool_sandbox_loop(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    registry = ToolRegistry(
        [
            ToolSpec(
                definition=ToolDefinition(
                    name="status", description="查询画室状态", parameters={"type": "object"}
                ),
                catalog_hint="查画室有没有开门",
            )
        ]
    )
    sandbox = EphemeralToolSandbox(registry, secrets=lambda: [_TOOL_SECRET])

    async def status(arguments: dict[str, Any]) -> object:
        assert arguments == {"place": "画室"}
        return {"开放时间": "晚上九点关门", "note": _TOOL_SECRET, "api_key": "m3-fake-key"}

    sandbox.register("status", status)
    async with _replay(
        tmp_path,
        bot_id,
        store,
        l1b={"enabled": True},
        l2={"enabled_tools": ["status"]},
        tool_registry=registry,
        tool_sandbox=sandbox,
    ) as case:
        case.providers.plan(
            "gate", '{"speak":true,"react_intents":[],"reason":"群友询问画室开放时间"}'
        )
        case.providers.responses["chat"].append(
            _Completion(
                {
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "status_1",
                            "type": "function",
                            "function": {"name": "status", "arguments": '{"place":"画室"}'},
                        }
                    ],
                }
            )
        )
        case.providers.plan("chat", "画室开到九点，来得及")
        await case.message(201, "画室今天几点关门")
        assert _texts((await case.peer.next_send()).segments) == ["画室开到九点，来得及"]
        decision = await case.decision(201)
        assert "Tool:1" in decision["decision_branch"]
        gate, request, follow_up = case.providers.requests
        assert gate["model"] == "gate"
        assert request["tools"][0]["function"]["name"] == "status"
        fact_context = json.dumps(follow_up["messages"], ensure_ascii=False)
        assert "晚上九点关门" in fact_context and "[REDACTED]" in fact_context
        assert _TOOL_SECRET not in fact_context and "m3-fake-key" not in fact_context
        trace = await case.json(f"/api/traces/{decision['trace_id']}")
        main = next(stage for stage in trace["steps"] if stage["stage"] == "main_llm")
        assert main["detail"]["tool_results"][0]["ok"] is True
        telemetry = json.dumps([trace, await case.json("/api/logs")], ensure_ascii=False)
        assert _TOOL_SECRET not in telemetry and "m3-fake-key" not in telemetry


async def test_e2e_slow_brain_workspace_rss_image_and_sticker(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(tmp_path, bot_id, store, slow=True, image=True) as case:
        workspace, slow_brain = case.runtime.workspace, case.runtime.slow_brain
        assert workspace is not None and slow_brain is not None
        workspace.write_file("stickers/wave.png", base64.b64decode(_STICKER_BASE64), tags=["挥手"])
        case.providers.plan(
            "worker",
            '{"score":9.5,"summary":"青砖老楼","inner_thought":"这雨色适合画下来","topics":["青砖"]}',
            '{"score":2,"summary":"超市折扣","inner_thought":"路过","topics":["折扣"]}',
        )
        case.runtime.fsm.override(BotFsmState.BROWSING)
        await asyncio.wait_for(slow_brain.run_cycle(), _TIMEOUT)
        assert case.providers.rss_started.is_set()
        assert (
            len([request for request in case.providers.requests if request["model"] == "worker"])
            == 2
        )
        notes = workspace.list_files("notes")
        assert len(notes) == 1 and "青砖老楼" in workspace.read_file(notes[0].rel_path).decode()
        items = await store.recall_latent_inspirations(bot_id, ["青砖"])
        assert any(item.source == "twitter_rss" and item.summary == "青砖老楼" for item in items)
        assert not await store.recall_latent_inspirations(bot_id, ["折扣"])
        [art] = workspace.list_files("media")
        assert workspace.read_file(art.rel_path) == _PNG
        assert case.runtime.media_service is not None
        asset = await case.runtime.media_service.get_visible_asset_by_path(
            bot_id, _GROUP, art.rel_path
        )
        assert asset is not None
        assert case.providers.image_requests[0]["model"] == "m3-image"

        case.providers.plan(
            "chat", f"刚画的<|act:media:{asset.id}|>", "<|act:sticker:stickers/wave.png|>"
        )
        for msg_id, prompt in [(301, "看看你刚画的"), (302, "来个挥手表情包")]:
            await case.message(msg_id, f"[CQ:at,qq={_SELF_ID}]{prompt}")
            sent = await case.peer.next_send()
            [segment] = [segment for segment in sent.segments if segment["type"] == "image"]
            expected = _PNG_BASE64 if msg_id == 301 else _STICKER_BASE64
            assert segment["data"]["file"] == f"base64://{expected}"
            assert (await case.decision(msg_id))["outcome"] == "SEND_DIRECT"

        with pytest.raises(ValueError):
            workspace.resolve_path("../outside.png")
        workspace_url = f"/api/bots/{bot_id}/workspace"
        listing = await case.json(workspace_url)
        assert {entry["category"] for entry in listing["files"]} == {
            "media",
            "notes",
            "stickers",
        }
        assert listing["usage"]["files"] == 3
        async with await case.api(f"{workspace_url}/file/{art.rel_path}") as response:
            assert response.status == 200
            assert await response.read() == _PNG
        outside = tmp_path / "outside.png"
        outside.write_bytes(_PNG)
        (workspace.resolve_path(art.rel_path).parent / "unavailable.png").symlink_to(outside)
        async with await case.api(
            f"{workspace_url}/file/{Path(art.rel_path).parent}/unavailable.png"
        ) as response:
            assert response.status in {400, 404}


async def test_e2e_fast_slow_isolation_nonblocking(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(tmp_path, bot_id, store, slow=True) as case:
        slow_brain = case.runtime.slow_brain
        assert slow_brain is not None
        now = datetime.now(UTC)
        await store.save_inspirations(
            [
                InspirationItem(
                    bot_id=bot_id,
                    source="test",
                    external_id="eligible",
                    summary="可主动分享的话题",
                    inner_thought="这个有意思",
                    score=10,
                    topics=["灵感"],
                    created_at=now,
                    expires_at=now + timedelta(hours=1),
                )
            ]
        )
        release = asyncio.Event()
        case.providers.release_rss = release
        case.providers.plan("chat", "我在，刚好忙完")
        case.providers.plan(
            "worker",
            '{"score":2,"summary":"测试一","inner_thought":"路过","topics":[]}',
            '{"score":2,"summary":"测试二","inner_thought":"路过","topics":[]}',
        )
        case.runtime.fsm.override(BotFsmState.BROWSING)
        async with asyncio.TaskGroup() as tasks:
            cycle = tasks.create_task(slow_brain.run_cycle())
            try:
                await asyncio.wait_for(case.providers.rss_started.wait(), _TIMEOUT)
                await case.message(401, f"[CQ:at,qq={_SELF_ID}]还在吗")
                assert _texts((await case.peer.next_send(timeout=1)).segments) == ["我在，刚好忙完"]
                assert not cycle.done()
                assert (await case.decision(401))["fsm_state"] == "BROWSING"
                case.runtime.fsm.override(BotFsmState.SLEEPING)
            finally:
                release.set()
        await case.message(402, "看看谁还醒着")
        assert "L1a:fsm_sleeping" in (await case.decision(402))["decision_branch"]
        await case.peer.expect_no_send()
        assert (
            len([request for request in case.providers.requests if request["model"] == "chat"]) == 1
        )
        assert await store.pick_shareable_inspiration(bot_id, 9.5) is not None


async def test_e2e_admin_manual_compact_reset_and_decision_logs(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    options = {"l4a": {"enabled": True, "epoch_soft_messages": 1}}
    ctx = f"/api/bots/{bot_id}/groups/{_GROUP}/context"
    async with _replay(tmp_path, bot_id, store, **options) as case:
        case.providers.plan("chat", "在窗边", "晚点吃", "准备好了", "这个好看")
        for msg_id in range(501, 505):
            await case.message(msg_id, f"重置前的青柠笔记 {msg_id}。今天聊了很久。")
            await case.peer.next_send()
            await case.decision(msg_id)
        case.providers.plan("worker", "群友把青柠记在了笔记里")
        compact = await case.json(f"{ctx}/compact", method="POST", json={})
        assert compact["status"] == "succeeded" and compact["attempts"] == 1
        assert compact["before_tokens"] > compact["after_tokens"]
        assert compact["summary_preview"] == "群友把青柠记在了笔记里"
        [saved] = await store.load_recent_summaries(bot_id, _GROUP, limit=1)
        assert saved.summary_text == compact["summary_preview"]
        [epoch_trace] = await case.json("/api/traces?event_type=epoch")
        assert epoch_trace["outcome"] == "COMPACTED"
        epoch_detail = await case.json(f"/api/traces/{epoch_trace['trace_id']}")
        assert any(call["stage"] == "epoch_compact" for call in epoch_detail["operations"])

        reset = await case.json(f"{ctx}/reset", method="POST", json={"clear_hot_memory": True})
        assert reset["status"] == "succeeded" and reset["cleared_messages"] >= 1
        assert reset["context_generation"] > compact["context_generation"]
        [marker] = await store.load_recent_summaries(bot_id, _GROUP, limit=1)
        assert marker.summary_text == "" and marker.token_estimate == 0
        [reset_trace] = await case.json("/api/traces?event_type=reset")
        assert reset_trace["outcome"] == "CONTEXT_RESET"
        assert any(
            "重置前的青柠笔记" in msg.content
            for msg in await store.load_recent_messages(bot_id, _GROUP)
        )

    async with _replay(tmp_path, bot_id, store, **options) as cold:
        cold.providers.plan("chat", "从这一条开始聊")
        await cold.peer.group_message(
            505,
            f"[CQ:at,qq={_SELF_ID}]刚才有什么话题",
            timestamp=int(datetime.now(UTC).timestamp()) + 1,
        )
        assert _texts((await cold.peer.next_send()).segments) == ["从这一条开始聊"]
        [request] = cold.providers.requests
        content = json.dumps(request["messages"], ensure_ascii=False)
        assert "刚才有什么话题" in content and "青柠" not in content
        decision = await cold.decision(505)
        logs = await cold.json("/api/logs")
        assert any(
            entry["event"] == "pipeline_decision" and entry["fields"] == decision for entry in logs
        )
        trace = await cold.json(f"/api/traces/{decision['trace_id']}")
        assert trace["trace_id"] == decision["trace_id"]
        assert trace["outcome"] == decision["outcome"] == "SEND_DIRECT"
        assert [step["stage"] for step in trace["steps"]] == [
            "onebot_event",
            "L0_ingest",
            "L0_coalesce",
            "L1a_rule_gate",
            "hot_memory_and_tools",
            "shared_context",
            "L1b_model_gate",
            "L1c_reaction",
            "L2_context_build",
            "main_llm",
            "postprocess",
            "L3_stale_check",
            "dispatch",
            "archive",
        ]
        by_kind = {op["kind"]: op for op in trace["operations"]}
        assert "ack" in by_kind["onebot"]["marks"]
        assert {"write_started", "finished"} <= by_kind["postgres"]["marks"].keys()
        assert "response_headers" in by_kind["llm"]["attempts"][0]["marks"]
        assert "operations" not in (await cold.json("/api/traces"))[0]


async def test_e2e_reply_split_trigger_names_and_poke(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(
        tmp_path,
        bot_id,
        store,
        l1a={"ambient_without_gate": False, "trigger_names": ["anya", "安雅"], "poke_reply": ""},
    ) as case:
        release = asyncio.Event()
        case.providers.responses["chat"].append(
            _Completion({"content": "今天在画画||是雨里的小巷"}, release)
        )
        try:
            await case.message(601, "ANYA 在做什么")
            await case.providers.wait_requests(1)
            await case.message(602, "tanya今天真冷")
            await case.message(603, "banyan的叶子绿了")
            await case.wait_saved(602, 603)
        finally:
            release.set()
        first, second = await case.peer.next_send(), await case.peer.next_send()
        assert first.segments == [
            {"type": "reply", "data": {"id": "601"}},
            {"type": "text", "data": {"text": "今天在画画"}},
        ]
        assert second.segments == [{"type": "text", "data": {"text": "是雨里的小巷"}}]
        split = await case.decision(601)
        assert split["sent_bubbles"] == 2 and split["outcome"] == "SEND_WITH_REPLY"
        trace = await case.json(f"/api/traces/{split['trace_id']}")
        dispatch = next(step for step in trace["steps"] if step["stage"] == "dispatch")
        assert dispatch["latency_ms"] >= 450

        case.providers.plan("chat", "这就来", "刚把画放下")
        await case.message(604, "安雅看看")
        assert _texts((await case.peer.next_send()).segments) == ["这就来"]
        await case.decision(604)
        await case.message(605, "anya 你好")
        assert _texts((await case.peer.next_send()).segments) == ["刚把画放下"]
        await case.decision(605)
        await case.peer.send_event(
            {
                "post_type": "notice",
                "notice_type": "notify",
                "sub_type": "poke",
                "group_id": _GROUP,
                "target_id": _SELF_ID,
                "user_id": 32_002,
            }
        )
        await case.peer.expect_no_send()
        assert len(case.providers.requests) == 3


async def test_preset_batches_reactions_and_reaches_main_without_rerunning_gate(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(
        tmp_path,
        bot_id,
        store,
        l1b={"enabled": True, "enable_gate_reactions": True, "pass_reason_to_main": False},
        l1c={
            "model": "reaction",
            "cooldown": {
                "max_per_turn": 2,
                "max_per_window": 3,
                "min_human_messages_between": 0,
                "same_emoji_cooldown_seconds": 0,
            },
        },
        schedule={"enabled": False},
    ) as case:
        assert not case.runtime.profile.schedule.enabled
        assert not case.runtime.profile.activity.enabled
        assert case.runtime.slow_brain is None

        case.providers.plan(
            "gate",
            json.dumps(
                {
                    "speak": True,
                    "react_intents": [
                        {"target_msg_id": "#1", "mood": "点赞"},
                        {"target_msg_id": "#1", "mood": "喜欢"},
                    ],
                    "reason": "门控模型的自由文本理由",
                },
                ensure_ascii=False,
            ),
        )
        case.providers.plan(
            "reaction",
            '{"reactions":[{"target_msg_id":"#1","emoji_id":"76","emoji_type":"1"},'
            '{"target_msg_id":"#1","emoji_id":"66","emoji_type":"1"}]}',
        )
        case.providers.plan("chat", "刚看到这张图\n颜色处理得真好")
        await case.message(701, "今天画了雨里的街道")
        for emoji_id in ("76", "66"):
            reaction = await case.peer.next_reaction()
            assert reaction["params"]["message_id"] == "701"
            assert reaction["params"]["emoji_id"] == emoji_id
            assert reaction["params"]["emoji_type"] == "1"
        assert _texts((await case.peer.next_send()).segments) == ["刚看到这张图"]
        second = await case.peer.next_send()
        assert _texts(second.segments) == ["颜色处理得真好"]
        decision = await case.decision(701)
        trace = await case.json(f"/api/traces/{decision['trace_id']}")
        steps = {step["stage"]: step for step in trace["steps"]}
        assert steps["L1a_rule_gate"]["detail"]["next_step"] == "L1b_model_gate"
        assert steps["L1b_model_gate"]["status"] == "ok"
        receipts = steps["L1c_reaction"]["detail"]["reactions"]
        assert [(item["status"], item["emoji_id"]) for item in receipts] == [
            ("sent", "76"),
            ("sent", "66"),
        ]
        assert len(steps["dispatch"]["detail"]["message_ids"]) == 2
        gate, mapper, main = case.providers.requests
        assert [request["model"] for request in (gate, mapper, main)] == [
            "gate",
            "reaction",
            "chat",
        ]
        assert [turn["role"] for turn in main["messages"][1:-1]] == ["user"]
        assert (
            main["messages"][1]["content"] == gate["messages"][1]["content"] + " [我贴了:赞 爱心]"
        )
        assert all(
            "<working_memory>" not in request["messages"][-1]["content"] for request in (gate, main)
        )
        assert "门控模型的自由文本理由" not in repr(main["messages"])
        assert "表情回执" not in main["messages"][-1]["content"]
        case.providers.plan(
            "gate",
            '{"speak":false,"react_intents":[{"target_msg_id":"#4","mood":"赞"}],"reason":"贴表情回应"}',
        )
        case.providers.plan(
            "reaction", '{"reactions":[{"target_msg_id":"#4","emoji_id":"76","emoji_type":"1"}]}'
        )
        await case.wait_saved(second.msg_id)
        await case.message(702, f"[CQ:reply,id={second.msg_id}]改好了")
        assert (await case.peer.next_reaction())["params"]["message_id"] == "702"
        assert (await case.decision(702))["outcome"] == "GATE_REACT"
        assert "is_reply_to_bot=true" in case.providers.requests[-2]["messages"][-1]["content"]
        model_calls = {op["stage"]: op for op in trace["operations"] if op["kind"] == "llm"}
        gate_call, mapper_call, main_call = (
            model_calls[key] for key in ("L1b_model_gate", "L1c_reaction", "main_llm")
        )
        assert gate_call["request_context"]["zones"]
        assert "门控模型的自由文本理由" in gate_call["output"]
        mapper_input = json.loads(mapper_call["request_context"]["turns"][-1]["content"])
        assert {entry["target_msg_id"] for entry in mapper_input["react_intents"]} == {"#1"}
        assert len(json.loads(mapper_call["output"])["reactions"]) == 2
        assert {"emoji_id", "source"} <= steps["L1c_reaction"]["detail"]["candidate_emojis"][
            0
        ].keys()
        assert "刚看到这张图" in main_call["output"]
        assert [request["model"] for request in case.providers.requests[-2:]] == [
            "gate",
            "reaction",
        ]
        await case.peer.expect_no_send()


async def test_preset_explicit_trigger_has_required_reply_but_model_route_can_veto(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(
        tmp_path,
        bot_id,
        store,
        l1b={"enabled": True},
        l0={
            "calm_quiet_seconds": 0.12,
            "calm_max_seconds": 0.12,
            "fast_quiet_seconds": 0.08,
            "fast_max_seconds": 0.12,
        },
    ) as case:
        case.providers.plan(
            "chat", "<|act:silent|>", "<|act:silent|>", "听到了", "这里", "<|act:silent|>"
        )
        await case.message(711, "ANYA 你在吗")
        first_reply = await case.peer.next_send()
        assert _texts(first_reply.segments) == ["我在。"]
        decision = await case.decision(711)
        first = await case.json(f"/api/traces/{decision['trace_id']}")
        steps = {step["stage"]: step for step in first["steps"]}
        assert steps["L1a_rule_gate"]["detail"]["forced_reply"] is True
        assert steps["L1b_model_gate"]["status"] == "skipped"
        assert steps["postprocess"]["detail"]["forced_reply_retried"] is True
        assert steps["postprocess"]["detail"]["forced_reply_fallback"] is True
        assert "上一次没有可发送内容" in next(
            zone["content"] for zone in first["request_context"]["zones"] if zone["zone"] == "D2"
        )
        assert [request["model"] for request in case.providers.requests] == ["chat", "chat"]
        assert "必须输出群聊回复正文" in case.providers.requests[0]["messages"][-1]["content"]

        for msg_id, text, reply in (
            (712, "安雅看看", "听到了"),
            (713, f"[CQ:at,qq={_SELF_ID}]看看这条", "这里"),
        ):
            await case.message(msg_id, text)
            assert _texts((await case.peer.next_send()).segments) == [reply]
            assert "L1a:forced_trigger" in (await case.decision(msg_id))["decision_branch"]

        case.providers.plan(
            "gate", '{"speak":true,"react_intents":[],"reason":"话题相关"}', "invalid JSON"
        )
        await case.message(714, "tanya 的画真漂亮")
        veto = await case.decision(714)
        assert veto["outcome"] == "VETOED" and "L1a:model_gate" in veto["decision_branch"]
        assert "只输出 <|act:silent|>" in case.providers.requests[-1]["messages"][-1]["content"]
        await case.peer.expect_no_send()

        await case.message(715, "继续聊那幅画")
        rejected = await case.decision(715)
        assert rejected["outcome"] == "GATE_SILENT"
        trace = await case.json(f"/api/traces/{rejected['trace_id']}")
        gate = next(item for item in trace["steps"] if item["stage"] == "L1b_model_gate")
        assert gate["detail"]["error_type"] == "invalid_json"
        await case.peer.expect_no_send()

        case.providers.plan("chat", "先回答点名的问题")
        await case.message(716, "Anya 听我说")
        await case.message(717, f"[CQ:reply,id={first_reply.msg_id}]跟着引用一句")
        assert _texts((await case.peer.next_send()).segments) == ["先回答点名的问题"]
        assert "L1a:forced_trigger" in (await case.decision(716))["decision_branch"]


async def test_preset_reset_records_only_the_confirmed_bubbles(
    tmp_path: Path, bot_id: str, store: _MemoryStore | PgStore
) -> None:
    async with _replay(tmp_path, bot_id, store, l1b={"enabled": True}) as case:
        case.providers.plan("chat", "发出的第一句\n等待的第二句")
        await case.message(721, "Anya 看一下")
        first = await case.peer.next_send()
        assert _texts(first.segments) == ["发出的第一句"]
        await case.wait_saved(first.msg_id)
        await case.json(f"/api/bots/{bot_id}/groups/{_GROUP}/context/reset", method="POST", json={})
        decision = await case.decision(721)
        trace = await case.json(f"/api/traces/{decision['trace_id']}")
        dispatch = next(step for step in trace["steps"] if step["stage"] == "dispatch")
        assert dispatch["detail"]["planned_bubbles"] == 2
        assert dispatch["detail"]["message_ids"] == [str(first.msg_id)]
        assert dispatch["detail"]["sent_preview"] == "发出的第一句"
        assert dispatch["detail"]["reason"] == "context_reset"
        await case.peer.expect_no_send()
