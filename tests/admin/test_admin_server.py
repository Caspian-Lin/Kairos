import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
import yaml
from aiohttp import ClientSession
from runtime_config_fixture import runtime_config

from kairos import main as entry_point
from kairos.admin.server import AdminServer
from kairos.config import (
    AdminUIConfig,
    OneBotWSConfig,
    WorkspaceConfig,
    load_bot_profile,
    load_global_config,
)
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.main import MultiBotManager
from kairos.memory.pg_store import PgStore
from kairos.models import (
    BotFsmState,
    ChatMessage,
    ContextSummary,
    DreamingAuditRecord,
    LLMResult,
    MemoryAttributionRecord,
    MemoryExtractionWatermark,
    MemoryScratchpadItem,
    MemoryTreeEdge,
    MemoryTreeNode,
    MessageSegment,
    NormalizedMessage,
    PipelineStep,
    PipelineTrace,
    RawGroupEvent,
    UserAlias,
    UserGlobalProfile,
)
from kairos.protocols import LLMClient, MessageStore, SummaryStore
from kairos.sandbox.workspace import BotWorkspaceSandbox
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

_TOKEN = "test-admin-private-token"
_AUTH = {"Authorization": f"Bearer {_TOKEN}"}


@pytest.fixture
async def admin(config_tree: Path) -> AsyncIterator[tuple[AdminServer, str, Path]]:
    config = load_global_config(config_tree)
    gateway = OneBotWSGateway(OneBotWSConfig(port=0))
    store = Mock(spec=MessageStore)
    store.load_recent_messages.return_value = []
    summaries = Mock(spec=SummaryStore)
    summaries.load_recent_summaries.return_value = []
    traces = PipelineTraceStore(secrets=[_TOKEN, config.postgres.dsn])
    logs = LogRingBuffer(secrets=[_TOKEN, config.postgres.dsn])
    manager = MultiBotManager(
        [load_bot_profile(config)],
        store,
        Mock(spec=LLMClient),
        gateway,
        AuditLogger(store),
        summary_store=summaries,
        trace_store=traces,
    )
    server = AdminServer(
        AdminUIConfig(enabled=True, port=0, access_token=_TOKEN),
        manager,
        gateway,
        logs,
        traces,
        reload_profiles=AsyncMock(),
        request_restart=Mock(),
        secrets=lambda: [_TOKEN, config.postgres.dsn],
        config_path=config_tree,
    )
    await server.start()
    try:
        yield server, f"http://127.0.0.1:{server.port}", config_tree
    finally:
        await server.stop()
        await manager.shutdown()


async def test_loopback_auth_and_cross_origin_controls(admin) -> None:
    server, url, _ = admin
    async with ClientSession() as client:
        async with client.get(url) as response:
            html = await response.text()
            assert response.status == 200 and "Kairos 管理台" in html
            assert response.headers["X-Content-Type-Options"] == "nosniff"
            assert "/assets/" in html
        assets_dir = Path("src/kairos/admin/static/assets")
        js_asset = next(assets_dir.glob("*.js"))
        async with client.get(f"{url}/assets/{js_asset.name}") as response:
            assert response.status == 200
            assert "immutable" in response.headers["Cache-Control"]
        async with client.get(f"{url}/assets/..%2Findex.html") as response:
            assert response.status == 404
        async with client.get(f"{url}/api/status?access_token={_TOKEN}") as response:
            assert response.status == 401
        async with client.get(f"{url}/api/status", headers=_AUTH) as response:
            payload = await response.json()
            assert payload["bots"][0]["bot_id"] == "1"
            assert payload["connected_self_ids"] == []
            assert payload["bots"][0]["features"]["prompt_style"] == "companion"
            assert _TOKEN not in json.dumps(payload)
        async with client.post(
            f"{url}/api/control/restart",
            headers={**_AUTH, "Origin": "http://foreign.invalid"},
            json={},
        ) as response:
            assert response.status == 403
        async with client.get(
            f"{url}/api/status", headers={**_AUTH, "Host": "foreign.invalid"}
        ) as response:
            assert response.status == 403
    server._request_restart.assert_not_called()


async def test_yaml_editor_needs_a_configured_token(admin) -> None:
    server, url, _ = admin
    server.config.access_token = None
    async with ClientSession() as client:
        async with client.get(f"{url}/api/status") as response:
            assert response.status == 200
        async with client.get(f"{url}/api/config/yaml") as response:
            assert response.status == 403
        async with client.put(f"{url}/api/config/yaml", json={}) as response:
            assert response.status == 403


async def test_yaml_upload_limit_applies_to_decoded_source(admin) -> None:
    _, url, path = admin
    endpoint = f"{url}/api/config/yaml"
    source = path.read_text(encoding="utf-8") + "\n#" + "注" * 80_000 + "\n"
    assert len(source.encode()) < 256 * 1024 < len(json.dumps(source).encode())

    async with ClientSession(headers=_AUTH) as client:
        async with client.get(endpoint) as response:
            revision = (await response.json())["revision"]
        async with client.put(endpoint, json={"source": source, "revision": revision}) as response:
            assert response.status == 200
            revision = (await response.json())["revision"]
        oversized = source + "#" + "注" * 10_000
        async with client.put(
            endpoint, json={"source": oversized, "revision": revision}
        ) as response:
            assert response.status == 422
            assert "256 KiB" in (await response.json())["message"]

    assert path.read_text(encoding="utf-8") == source


async def test_admin_yaml_auth_diagnostics_save_and_revision_conflict(admin) -> None:
    server, url, path = admin
    initial = path.read_text(encoding="utf-8").replace(
        "${GEMINI_API_KEY}", "fixture-literal-model-key"
    )
    path.write_text(initial, encoding="utf-8")
    endpoint = f"{url}/api/config/yaml"
    async with ClientSession() as client:
        async with client.get(endpoint) as response:
            assert response.status == 401
        async with client.put(endpoint, json={"source": initial, "revision": ""}) as response:
            assert response.status == 401
        async with client.put(
            endpoint,
            headers={**_AUTH, "Origin": "http://foreign.invalid"},
            json={"source": initial, "revision": ""},
        ) as response:
            assert response.status == 403
        async with client.put(endpoint, headers=_AUTH, data="{}") as response:
            assert response.status == 415
        async with client.put(endpoint, headers=_AUTH, json={"source": initial}) as response:
            assert response.status == 400
        async with client.get(endpoint, headers=_AUTH) as response:
            assert response.status == 200
            assert response.headers["Cache-Control"] == "no-store"
            loaded = await response.json()
            assert loaded["source"] == initial and loaded["diagnostic"] is None
            revision = loaded["revision"]
        async with client.get(f"{url}/api/bots/1/config", headers=_AUTH) as response:
            active = await response.json()
            assert response.status == 200 and active["preset"] == "anya"
            assert "fixture-literal-model-key" not in json.dumps(active)
            assert "test-gemini-key" not in json.dumps(active)
        async with client.put(
            f"{url}/api/bots/1/config", headers=_AUTH, json={"nickname": "旧接口"}
        ) as response:
            assert response.status == 405

        async with client.put(
            endpoint, headers=_AUTH, json={"source": "bot: [", "revision": revision}
        ) as response:
            assert response.status == 422
            diagnostic = await response.json()
            assert "YAML 语法错误" in diagnostic["message"]
            assert diagnostic["line"] >= 1 and diagnostic["column"] >= 1
        invalid = yaml.safe_load(initial)
        invalid["bot"]["preset"] = "missing"
        async with client.put(
            endpoint, headers=_AUTH, json={"source": yaml.safe_dump(invalid), "revision": revision}
        ) as response:
            assert response.status == 422
            diagnostic = await response.json()
            assert "bot.preset" in diagnostic["message"]
            assert "anya" in diagnostic["message"] and "strict" in diagnostic["message"]
            assert diagnostic["line"] is None and diagnostic["column"] is None
        assert path.read_text(encoding="utf-8") == initial

        edited = initial + "\n# 保存整份 YAML 时保留此注释\n"
        async with client.put(
            endpoint, headers=_AUTH, json={"source": edited, "revision": revision}
        ) as response:
            assert response.status == 200
            updated = await response.json()
            assert set(updated) == {"revision"} and updated["revision"] != revision
        async with client.put(
            endpoint, headers=_AUTH, json={"source": initial, "revision": revision}
        ) as response:
            assert response.status == 409
            assert (await response.json())["message"]
    assert path.read_text(encoding="utf-8") == edited
    server._reload_profiles.assert_not_awaited()


async def test_context_preview_uses_the_active_profile_and_real_group_session(admin) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    runtime.profile.system_reminders.l2 = f"核对格式 {_TOKEN}"
    session = await runtime._get_session(42)
    assert session is not None
    session.ingest_event(
        RawGroupEvent(
            self_id=runtime.profile.self_id,
            group_id=42,
            msg_id="11",
            sender_qq=17,
            sender_nickname="群友",
            sender_card="",
            segments=[MessageSegment(type="text", data={"text": "已有群消息"})],
            raw_message="已有群消息",
            timestamp=datetime.now(UTC),
        ),
        {runtime.profile.self_id},
    )
    endpoint = f"{url}/api/bots/1/context-preview"
    async with ClientSession(headers=_AUTH) as client:
        async with client.post(endpoint, json={"group_id": 42}) as response:
            assert response.status == 200
            preview = await response.json()
            zones = {part["zone"]: part["content"] for part in preview["zones"]}
            assert list(zones) == ["A", "B", "C", "D1", "D2"]
            assert "核对格式 [REDACTED]" in zones["D2"]
            assert preview["has_session"] and "已有群消息" in zones["C"]
            assert preview["total_tokens"] > 0
            assert {"system_rules", "persona"} == {
                part["name"] for part in preview["system_sections"]
            }
            assert _TOKEN not in json.dumps(preview)
        async with client.get(f"{url}/api/status?workspace=0") as response:
            (bot,) = (await response.json())["bots"]
            (group,) = bot["groups"]
            assert group["group_id_text"] == "42"
            assert group["estimated_input_tokens"] == preview["total_tokens"]
            assert group["estimated_tokens"] < group["estimated_input_tokens"]
            assert (group["quiet_wait_seconds"], group["max_wait_seconds"]) == (2, 5)
            assert group["inbound_rate_per_min"] == 0
            assert bot["workspace_usage"] is None
        async with client.post(
            endpoint, json={"group_id": 42, "patch": {"l2": {"reminder": "草稿"}}}
        ) as response:
            assert response.status == 400


async def test_status_and_history_return_redacted_group_names(admin, monkeypatch) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    group_id = 2**53 + 1
    runtime._group_names[group_id] = f"测试群 {_TOKEN}"
    await runtime._get_session(group_id)
    store = Mock(spec=PgStore)
    store.list_history_groups.return_value = [group_id, 42]
    monkeypatch.setattr(server.manager, "_store", store)
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/status?workspace=0") as response:
            assert response.status == 200
            (bot,) = (await response.json())["bots"]
            assert bot["group_names"] == {str(group_id): "测试群 [REDACTED]"}
            (group,) = bot["groups"]
            assert group["group_id_text"] == str(group_id)
            assert group["group_name"] == "测试群 [REDACTED]"
        async with client.get(f"{url}/api/bots/1/history/groups") as response:
            assert response.status == 200
            assert await response.json() == {
                "group_ids": [str(group_id), "42"],
                "groups": [
                    {"group_id": str(group_id), "group_name": "测试群 [REDACTED]"},
                    {"group_id": "42", "group_name": None},
                ],
            }


async def test_group_selection_includes_configured_groups_without_synthesizing_dialogue(
    admin,
) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    group_id = 2**53 + 1
    runtime.profile.allowed_groups = [group_id, 42]
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/status") as response:
            (bot,) = (await response.json())["bots"]
            assert bot["groups"] == []
            assert bot["configured_group_ids"] == [str(group_id), "42"]
        async with client.post(
            f"{url}/api/bots/1/context-preview",
            json={"group_id_text": str(group_id)},
        ) as response:
            assert response.status == 200
            preview = await response.json()
            assert preview["has_session"] is False
            assert preview["system_sections"]
            assert next(zone for zone in preview["zones"] if zone["zone"] == "C")["content"] == ""
    assert runtime.sessions == {}


def _trace() -> PipelineTrace:
    return PipelineTrace(
        trace_id="trace-1",
        bot_id="1",
        group_id=42,
        msg_id="101",
        sender_alias="U1",
        input_preview=_TOKEN,
        started_at=datetime.now(UTC),
        outcome="SEND_DIRECT",
        steps=[PipelineStep(stage="main_llm", status="ok", latency_ms=7)],
        request_context={"turns": [{"role": "user", "content": _TOKEN}], "total_tokens": 10},
    )


async def _next_event(response) -> dict:
    async with asyncio.timeout(2):
        while line := await response.content.readline():
            if line.startswith(b"data: "):
                return json.loads(line.removeprefix(b"data: "))
    raise AssertionError("SSE ended before emitting a record")


async def test_admin_trace_detail_and_bounded_sse_feeds(admin) -> None:
    server, url, _ = admin
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(
            f"{url}/api/logs/stream?level=warning&bot_id=1&query=memory"
        ) as response:
            assert response.headers["Content-Type"] == "text/event-stream"
            server.logs.processor(None, "info", {"event": "memory ignored", "bot_id": "1"})
            server.logs.processor(
                None, "warning", {"event": "memory read", "bot_id": "1", "dsn": _TOKEN}
            )
            event = await _next_event(response)
            assert event["event"] == "memory read" and event["fields"]["dsn"] == "[REDACTED]"
        async with client.get(f"{url}/api/traces/stream?group_id=42") as response:
            server.traces.record(_trace())
            event = await _next_event(response)
            assert event["trace_id"] == "trace-1" and event["group_id_text"] == "42"
        async with client.get(f"{url}/api/traces?bot_id=1&group_id=42") as response:
            (trace,) = await response.json()
            assert trace["outcome"] == "SEND_DIRECT" and trace["steps"][0]["latency_ms"] == 7
            assert trace["group_id_text"] == "42"
        async with client.get(f"{url}/api/traces/trace-1") as response:
            detail = await response.json()
            assert (
                detail["request_context"]["total_tokens"] == 10 and detail["group_id_text"] == "42"
            )
            assert _TOKEN not in json.dumps(detail)


async def test_admin_controls_call_reload_and_graceful_restart_hooks(admin) -> None:
    server, url, _ = admin
    async with ClientSession(headers=_AUTH) as client:
        async with client.post(f"{url}/api/control/reload", json={}) as response:
            assert response.status == 200
            assert (await response.json())["ok"]
        async with client.post(f"{url}/api/control/restart", json={}) as response:
            assert response.status == 202
    server._reload_profiles.assert_awaited_once()
    server._request_restart.assert_called_once()


async def test_context_operation_permissions_and_body_validation(admin) -> None:
    server, url, _ = admin
    server.manager.get_runtime("1").profile.allowed_groups = [42]
    context = f"{url}/api/bots/1/groups/42/context"
    async with ClientSession() as client:
        async with client.post(f"{context}/reset", json={}) as response:
            assert response.status == 401
        async with client.post(
            f"{context}/reset",
            json={},
            headers={
                **_AUTH,
                "Origin": "http://foreign.invalid",
            },
        ) as response:
            assert response.status == 403
        async with client.post(f"{context}/compact", data="{}", headers=_AUTH) as response:
            assert response.status == 415
        for endpoint, body, status in (
            (f"{context}/reset", {"clear_hot_memory": 1}, 400),
            (f"{context}/reset", {"unsupported": True}, 400),
            (f"{context}/compact", {"clear_hot_memory": True}, 400),
            (f"{context}/compact", ["not-an-object"], 400),
            (f"{url}/api/bots/1/groups/invalid/context/reset", {}, 400),
            (f"{url}/api/bots/1/groups/9223372036854775808/context/reset", {}, 400),
            (f"{url}/api/bots/1/groups/43/context/reset", {}, 404),
            (f"{url}/api/bots/missing/groups/42/context/compact", {}, 404),
        ):
            async with client.post(endpoint, headers=_AUTH, json=body) as response:
                assert response.status == status


async def test_context_preview_includes_live_manual_summary_without_auto_compaction(admin) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    assert not runtime.profile.compaction.enabled
    session = await runtime._get_session(42)
    now = datetime.now(UTC)
    session.summaries.append(
        ContextSummary(
            bot_id="1",
            group_id=42,
            summary_text="手动压缩生成的摘要",
            covered_until_msg_id="old",
            covered_until_at=now,
            created_at=now,
            token_estimate=10,
        )
    )

    async with (
        ClientSession(headers=_AUTH) as client,
        client.post(f"{url}/api/bots/1/context-preview", json={"group_id": 42}) as response,
    ):
        assert response.status == 200
        preview = await response.json()
        assert preview["has_session"]
        assert next(zone for zone in preview["zones"] if zone["zone"] == "C")["content"] == ""
        assert any(
            item["zone"] == "B" and "手动压缩生成的摘要" in item["content"]
            for item in preview["zones"]
        )


def _append_human(session, msg_id: str, text: str, at: datetime):
    event = RawGroupEvent(
        self_id=session.profile.self_id,
        group_id=session.group_id,
        msg_id=msg_id,
        sender_qq=123,
        sender_nickname="群友",
        sender_card="",
        segments=[],
        raw_message=text,
        timestamp=at,
    )
    message, _ = session.ingest_event(event, {session.profile.self_id})
    assert message is not None
    return message


async def test_context_admin_preserves_adjacent_group_ids_above_javascript_precision(admin) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    neighbor_id, target_id = 2**53, 2**53 + 1
    runtime.profile.allowed_groups = [neighbor_id, target_id]
    runtime.profile.worker_model_key = "chat"
    runtime._llm.chat_completion.return_value = LLMResult(
        content="生成摘要", model="test", latency_ms=1, prompt_tokens=None, completion_tokens=None
    )
    now = datetime.now(UTC)
    neighbor = await runtime._get_session(neighbor_id)
    target = await runtime._get_session(target_id)
    assert neighbor is not None and target is not None
    for session, text in ((neighbor, "相邻会话"), (target, "目标会话")):
        session.summaries.append(
            ContextSummary(
                bot_id="1",
                group_id=session.group_id,
                summary_text=text,
                covered_until_msg_id="earlier",
                covered_until_at=now - timedelta(seconds=1),
                created_at=now,
                token_estimate=4,
            )
        )
        _append_human(session, "1", "待压缩内容" * 20, now)
        _append_human(session, "2", "稍后消息", now + timedelta(seconds=1))

    preview_url = f"{url}/api/bots/1/context-preview"
    context_url = f"{url}/api/bots/1/groups/{target_id}/context"
    server.traces.record(_trace().model_copy(update={"group_id": target_id}))
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/status") as response:
            status = await response.json()
            (bot,) = status["bots"]
            assert status["trace_group_ids"] == {"1": [str(target_id)]}
            assert [(group["group_id"], group["group_id_text"]) for group in bot["groups"]] == [
                (neighbor_id, str(neighbor_id)),
                (target_id, str(target_id)),
            ]
        async with client.get(f"{url}/api/traces?group_id={target_id}") as response:
            (trace,) = await response.json()
            assert trace["group_id_text"] == str(target_id)
        async with client.post(preview_url, json={"group_id_text": str(target_id)}) as response:
            assert response.status == 200
            sections = (await response.json())["system_sections"]
            assert any("目标会话" in item["content"] for item in sections)
            assert all("相邻会话" not in item["content"] for item in sections)
        for body in (
            {"group_id": neighbor_id, "group_id_text": str(target_id)},
            {"group_id_text": target_id},
            {"group_id_text": str(2**63)},
        ):
            async with client.post(preview_url, json=body) as response:
                assert response.status == 400
        async with client.post(f"{context_url}/compact", json={}) as response:
            assert response.status == 200
            result = await response.json()
            assert result["group_id"] == target_id and result["group_id_text"] == str(target_id)
            assert result["status"] == "succeeded"
        async with client.post(f"{context_url}/reset", json={}) as response:
            assert response.status == 200
            result = await response.json()
            assert result["group_id_text"] == str(target_id)
            assert result["context_generation"] == 1

    assert not target.buffer and not target.summaries
    assert neighbor.context_generation == 0 and len(neighbor.buffer) == 2
    assert [item.summary_text for item in neighbor.summaries] == ["相邻会话"]


async def test_context_compact_and_reset_serialize_then_restore_from_watermark(
    admin, monkeypatch: pytest.MonkeyPatch
) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    runtime.profile.worker_model_key = "chat"
    runtime.fsm.override(BotFsmState.BROWSING)
    session = await runtime._get_session(42)
    assert session is not None
    start = datetime.now(UTC)
    messages = [
        _append_human(session, str(index), "旧对话" * 30, start + timedelta(seconds=index))
        for index in range(4)
    ]
    runtime._store.load_recent_messages.return_value = messages
    summaries = []
    runtime._summary_store.save_summary.side_effect = summaries.append
    runtime._summary_store.load_recent_summaries.return_value = summaries
    compact_started = asyncio.Event()
    finish_compaction = asyncio.Event()
    reset_requested = asyncio.Event()

    async def summarize(*_args, **_kwargs) -> LLMResult:
        assert session.pipeline_lock.locked()
        compact_started.set()
        await finish_compaction.wait()
        return LLMResult(
            content=f"当前计划 {_TOKEN}",
            model="test",
            latency_ms=1,
            prompt_tokens=None,
            completion_tokens=None,
        )

    original_reset = server.manager.manual_reset_group_context

    async def observe_reset(*args, **kwargs):
        reset_requested.set()
        return await original_reset(*args, **kwargs)

    runtime._llm.chat_completion.side_effect = summarize
    monkeypatch.setattr(server.manager, "manual_reset_group_context", observe_reset)
    context = f"{url}/api/bots/1/groups/42/context"
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/status") as response:
            (bot,) = (await response.json())["bots"]
            assert bot["fsm_state"] == "BROWSING"
            assert bot["groups"][0]["buffered_messages"] == 4
            assert bot["groups"][0]["estimated_tokens"] > 0
        compact = asyncio.create_task(client.post(f"{context}/compact", json={}))
        try:
            await asyncio.wait_for(compact_started.wait(), timeout=2)
            reset = asyncio.create_task(
                client.post(f"{context}/reset", json={"clear_hot_memory": True})
            )
            await asyncio.wait_for(reset_requested.wait(), timeout=2)
            assert not reset.done() and summaries == [] and session.context_generation == 0
        finally:
            finish_compaction.set()
        async with await asyncio.wait_for(compact, timeout=2) as response:
            result = await response.json()
            assert response.status == 200 and result["status"] == "succeeded"
            assert result["operation"] == "compact" and result["attempts"] == 1
            assert result["before_tokens"] > result["after_tokens"]
            assert result["summary_preview"] == "当前计划 [REDACTED]"
        async with await asyncio.wait_for(reset, timeout=2) as response:
            result = await response.json()
            assert response.status == 200 and result["status"] == "succeeded"
            assert result["context_generation"] == 1 and result["cleared_messages"] == 2

    compressed, watermark = summaries
    assert compressed.summary_text and watermark.summary_text == ""
    assert watermark.covered_until_msg_id == messages[-1].msg_id
    assert not session.buffer and not session.summaries
    session.close()
    del runtime.sessions[42]
    restored = await runtime._get_session(42)
    assert restored is not None
    assert not restored.buffer and not restored.summaries


async def test_workspace_gallery_requires_auth_and_serves_only_valid_workspace_images(
    admin, tmp_path: Path
) -> None:
    server, url, _ = admin
    base = f"{url}/api/bots/1/workspace"
    runtime = server.manager.get_runtime("1")
    png = b"\x89PNG\r\n\x1a\n" + b"image contents"
    workspace = BotWorkspaceSandbox(
        "1", runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path / "bots"))
    )
    workspace.write_file("artworks/painting.png", png, caption=f"Caption {_TOKEN}")
    workspace.write_file("stickers/invalid.png", b"not an image")
    workspace.write_file("notes/private.png", png)
    outside = tmp_path / "outside.png"
    outside.write_bytes(png)
    (workspace.root / "artworks/link.png").symlink_to(outside)
    runtime.workspace = workspace
    async with ClientSession() as client:
        async with client.get(f"{base}/file/artworks/painting.png") as response:
            assert response.status == 401
        async with client.get(base, headers=_AUTH) as response:
            data = await response.json()
            assert response.status == 200 and data["usage"]["files"] == 3
            assert data["files"][0]["caption"] == "Caption [REDACTED]"
            assert _TOKEN not in json.dumps(data)
        async with client.get(f"{base}/file/artworks/painting.png", headers=_AUTH) as response:
            assert response.status == 200 and response.content_type == "image/png"
            assert response.headers["Cache-Control"] == "no-store"
            assert await response.read() == png
        for rel_path in (
            "artworks/link.png",
            "artworks/..%2F..%2Foutside.png",
            "notes/private.png",
            "stickers/invalid.png",
            "artworks/settings.yaml",
        ):
            async with client.get(f"{base}/file/{rel_path}", headers=_AUTH) as response:
                assert response.status == 404


async def test_run_reloads_preset_and_model_from_yaml_then_shuts_down_before_restart(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = load_global_config(config_tree)
    config.admin_ui = AdminUIConfig(enabled=True, port=0, access_token=_TOKEN)
    config.onebot_ws.port = 0
    order: list[str] = []
    store = Mock(
        connect=AsyncMock(), close=AsyncMock(side_effect=lambda: order.append("postgres_closed"))
    )
    monkeypatch.setattr(entry_point, "PgStore", Mock(return_value=store))
    logger = Mock()
    monkeypatch.setattr(entry_point, "_log", logger)
    requests: list[httpx.Request] = []

    def complete(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"choices": [{"message": {"content": "严格回复"}}]})

    router = entry_point.LLMRouter

    def build_router(models, *, client=None):
        if client is not None:
            return router(models, client=client)
        return router(models, transport=httpx.MockTransport(complete))

    monkeypatch.setattr(entry_point, "LLMRouter", build_router)
    started: asyncio.Queue[AdminServer] = asyncio.Queue()
    original_start = AdminServer.start

    async def capture_server(server: AdminServer) -> None:
        await original_start(server)
        started.put_nowait(server)

    monkeypatch.setattr(AdminServer, "start", capture_server)
    controller = entry_point.RestartController(lambda: order.append("restart"))
    service = asyncio.create_task(
        entry_point.run(
            config,
            [load_bot_profile(config)],
            config_path=config_tree,
            log_buffer=LogRingBuffer(),
            restart_controller=controller,
        )
    )
    try:
        server = await asyncio.wait_for(started.get(), 3)
        url = f"http://127.0.0.1:{server.port}"
        logger.info.assert_any_call("kairos_admin_ready", port=server.port, url=f"{url}/")
        endpoint = f"{url}/api/config/yaml"
        original = server.manager.get_runtime("1")
        async with ClientSession(headers=_AUTH) as client:
            async with client.get(endpoint) as response:
                assert response.status == 200
                source = await response.json()
            draft = yaml.safe_load(source["source"])
            draft["bot"]["preset"] = "strict"
            strict = draft["bot"]["strict"]
            strict["nickname"] = "重载后的 Bot"
            strict["l2"].update(model="strict_chat", reminder="先写验收结论")
            strict["l1b"].update(timeout_seconds=7, first_text_timeout_seconds=11)
            strict["l1c"].update(timeout_seconds=3, recent_messages_limit=22)
            draft["llm_models"]["strict_chat"] = {
                "provider": "openai_compatible",
                "base_url": "https://model.example.invalid/v1",
                "api_key": "${GEMINI_API_KEY}",
                "model": "new-strict-model",
            }
            updated = yaml.safe_dump(draft, allow_unicode=True)
            async with client.put(
                endpoint, json={"source": updated, "revision": source["revision"]}
            ) as response:
                assert response.status == 200
            assert config_tree.read_text(encoding="utf-8") == updated
            assert server.manager.get_runtime("1") is original

            async with client.post(f"{url}/api/control/reload", json={}) as response:
                assert response.status == 200
            active = server.manager.get_runtime("2")
            assert active is not original and active.profile.self_id == original.profile.self_id
            async with client.get(f"{url}/api/status") as response:
                (bot,) = (await response.json())["bots"]
                assert bot["nickname"] == "重载后的 Bot"
                assert bot["features"]["prompt_style"] == "strict"
            async with client.get(f"{url}/api/bots/2/config") as response:
                profile = await response.json()
                assert profile["model_roles"]["chat"] == "strict_chat"
                assert profile["system_reminders"] == {"l1c": "", "l2": "先写验收结论"}
                assert profile["gate"]["timeout_seconds"] == 7
                assert profile["gate"]["first_text_timeout_seconds"] == 11
                assert profile["reaction"] == {"timeout_seconds": 3, "recent_messages_limit": 22}

            # Reload from an externally edited invalid file must keep the live runtime.
            malformed = "bot: [\n"
            config_tree.write_text(malformed, encoding="utf-8")
            async with client.post(f"{url}/api/control/reload", json={}) as response:
                assert response.status == 400
            async with client.get(endpoint) as response:
                assert response.status == 200
                invalid = await response.json()
                assert invalid["source"] == malformed
                assert invalid["diagnostic"]["line"] >= 1 and invalid["diagnostic"]["column"] >= 1
            assert server.manager.get_runtime("2") is active
            reply = await active._llm.chat_completion(
                active.profile.chat_model_key, [ChatMessage(role="user", content="测试")]
            )
            assert reply.content == "严格回复"
            (request,) = requests
            assert json.loads(request.content)["model"] == "new-strict-model"
            assert request.url.path == "/v1/chat/completions"
            async with client.post(f"{url}/api/control/restart", json={}) as response:
                assert response.status == 202
        await asyncio.wait_for(service, 3)
        assert order == ["postgres_closed", "restart"]
        assert server._runner is None
    finally:
        if not service.done():
            controller.stop.set()
            await asyncio.wait_for(service, 3)


async def test_memory_overview_reports_scoped_pipeline_without_credentials(admin) -> None:
    server, url, _ = admin
    route = f"{url}/api/bots/1/memory/overview"
    runtime = server.manager.get_runtime("1")
    runtime.profile.allowed_groups = [42]
    config = runtime.profile.memory
    config.embedding.enabled = True
    config.embedding.api_key = "admin-embedding-credential"
    async with (
        ClientSession(headers=_AUTH) as client,
        client.get(route, params={"group_id": "42"}) as response,
    ):
        assert response.status == 503

    now = datetime.now(UTC)
    store = Mock(spec=PgStore)
    server.manager._memory_store = store
    store.load_extraction_watermark.return_value = MemoryExtractionWatermark(
        bot_id="1",
        group_id=42,
        covered_until_msg_id="m100",
        covered_until_at=now,
    )
    note = MemoryScratchpadItem(
        bot_id="1",
        scope_group_id=42,
        origin="l4a_fact",
        summary_text="蓝色铁盒",
        corrected=True,
        expires_at=now + timedelta(hours=1),
    )
    store.load_scratchpad.return_value = [
        note,
        note.model_copy(update={"origin": "l2_note", "expires_at": now - timedelta(hours=1)}),
    ]
    nodes = [
        MemoryTreeNode(
            id=node_id,
            bot_id="1",
            scope_type="group",
            scope_group_id=42,
            node_type=node_type,
            title="节点",
            summary_text=summary,
            status=status,
            embedding_json=vector,
        )
        for node_id, node_type, summary, status, vector in [
            (1, "root", "", "active", None),
            (2, "topic", "主题印象", "active", [0.14]),
            (3, "topic", "", "active", None),
            (4, "leaf", "路线", "hot_shortcut", [0.25]),
            (5, "leaf", "集合点", "active", None),
            (6, "leaf", "旧集合点", "superseded", [0.52]),
        ]
    ]
    store.load_memory_tree.return_value = (
        nodes,
        [MemoryTreeEdge(bot_id="1", parent_id=1, child_id=4, edge_kind="shortcut")],
    )
    store.load_dreaming_logs.return_value = [
        DreamingAuditRecord(
            id=1,
            bot_id="1",
            local_date=now.date(),
            mode="dry_run",
            changes=[
                {"action": "promote", "group_id": 42},
                {"action": "adjust_edge", "node_id": 4, "edge_cost": 1.5},
                {"action": "compact_topic", "group_id": 43},
            ],
        )
    ]
    attribution = MemoryAttributionRecord(
        id=8,
        bot_id="1",
        group_id=42,
        source_node_id=4,
        verdict="used_positive",
        reply_msg_id="m110",
        reply_text=config.embedding.api_key,
    )

    def fetch(query, bot_id, ids):
        assert bot_id == "1"
        if "FROM memory_tree_nodes" in query:
            assert ids == [4]
            return [{"id": 4, "scope_type": "group", "scope_group_id": 42, "owner_user_qq": None}]
        assert ids == [42]
        if "GROUP BY verdict" in query:
            return [{"verdict": "used_positive", "total": 302}, {"verdict": "pending", "total": 2}]
        return [attribution.model_dump()]

    store._connected_pool.return_value = Mock(
        fetch=AsyncMock(side_effect=fetch),
        fetchval=AsyncMock(return_value=9),
    )
    for i, (event_type, group_id, detail) in enumerate(
        [
            ("l4a", 42, {}),
            ("message", 42, {"on_demand_recalled": True, "embedding_json": [0.42]}),
            ("message", 42, {"tool_results": [{"tool_name": "deep_recall_memory"}]}),
            ("message", 42, {"deep_recall_reinvoked": False}),
            ("l4c", 43, {}),
            ("l4d", 0, {}),
        ]
    ):
        server.traces.record(
            _trace().model_copy(
                update={
                    "trace_id": f"memory-{i}",
                    "event_type": event_type,
                    "group_id": group_id,
                    "input_preview": config.embedding.api_key,
                    "steps": [
                        PipelineStep(stage="hot_memory_and_tools", status="ok", detail=detail)
                    ],
                }
            )
        )

    async with ClientSession(headers=_AUTH) as client:
        async with client.get(route.replace("/bots/1/", "/bots/missing/")) as response:
            assert response.status == 404
        async with client.get(route, params={"group_id": "43"}) as response:
            assert response.status == 404
        async with client.get(route, params={"group_id": "42"}) as response:
            assert response.status == 200
            overview = await response.json()
        async with client.get(route) as response:
            assert response.status == 200
            unscoped = await response.json()
        async with client.get(route.replace("/overview", "/dreaming/logs")) as response:
            (log,) = (await response.json())["logs"]
            assert log["changes"][1]["scope_id"] == "42"

    assert overview["config"]["embedding"]["enabled"] is True
    assert overview["config"]["m1_snapshot_max_tokens"] == config.memory_snapshot_max_tokens
    assert set(overview["config"]["model_slots"]) == {"l4a", "l4b", "l4c", "l4d"}
    assert overview["m0"]["group_id"] == "42"
    assert overview["m0"]["watermark"]["covered_until_msg_id"] == "m100"
    assert overview["m1"]["total_items"] == overview["m1"]["by_origin"]["l4a_fact"] == 1
    assert overview["m1"]["staged_count"] == 1
    assert overview["config"]["m1_max_staged_items"] == 500
    assert overview["m1"]["corrected_count"] == overview["m1"]["expiring_count"] == 1
    assert overview["m1"]["estimated_tokens"] == 4
    assert overview["m2"] == {
        "total_nodes": 6,
        "topics": 2,
        "leaves": 3,
        "by_status": {"active": 4, "hot_shortcut": 1, "folded_archive": 0, "superseded": 1},
        "embedded_nodes": 2,
        "embeddable_nodes": 3,
        "shortcut_edges": 1,
        "known_users_count": 9,
    }
    attributions = overview["l4"]["attributions"]
    assert attributions["total"] == 304
    assert attributions["used_positive"] == 302 and attributions["pending"] == 2
    assert attributions["recent"][0]["reply_text"] == "[REDACTED]"
    dreaming = overview["l4"]["dreaming_latest"]
    assert dreaming["total_changes"] == 2
    assert dreaming["by_action"]["promote"] == dreaming["by_action"]["adjust_edge"] == 1
    events = overview["l4"]["recent_events"]
    assert [event["trace_id"] for event in events] == [
        "memory-5",
        "memory-2",
        "memory-1",
        "memory-0",
    ]
    assert events[1]["summary"] == "Deep Recall" and events[2]["summary"] == "On-Demand"
    serialized = json.dumps(overview)
    assert all(
        value not in serialized for value in ("api_key", "embedding_json", config.embedding.api_key)
    )
    assert unscoped["m0"] is unscoped["m1"] is unscoped["m2"] is None


async def test_memory_tree_reports_budget_paths_and_exact_ids(admin) -> None:
    server, url, _ = admin
    store = Mock(spec=PgStore)
    server.manager._memory_store = store
    group_id = 2**53 + 1
    runtime = server.manager.get_runtime("1")
    runtime.profile.allowed_groups = [group_id]
    root, topic, leaf = group_id + 1, group_id + 2, group_id + 3
    nodes = [
        MemoryTreeNode(
            id=node_id,
            bot_id="1",
            scope_type="group",
            scope_group_id=group_id,
            node_type=kind,
            title=title,
            status=status,
        )
        for node_id, kind, title, status in [
            (root, "root", "记忆树", "active"),
            (topic, "topic", "主题", "active"),
            (leaf, "leaf", _TOKEN, "folded_archive"),
        ]
    ]
    nodes[-1].embedding_json = [0.1, 0.2, 0.3]
    nodes[-1].source_msg_ids = [str(i) for i in range(25)]
    message = NormalizedMessage(
        bot_id="1",
        group_id=group_id,
        msg_id="0",
        last_msg_id="0",
        sender_qq=group_id + 8,
        sender_alias="阿青",
        content=f"蓝色铁盒 {_TOKEN}",
        reply_to_msg_id=None,
        is_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=datetime.now(UTC),
        latest_at=datetime.now(UTC),
    )
    store.load_memory_evidence.return_value = [message]
    store.load_memory_tree.return_value = (
        nodes,
        [
            MemoryTreeEdge(bot_id="1", parent_id=root, child_id=topic, edge_cost=3),
            MemoryTreeEdge(bot_id="1", parent_id=topic, child_id=leaf, edge_cost=12),
        ],
    )
    store.load_memory_attributions.return_value = [
        MemoryAttributionRecord(
            id=1,
            bot_id="1",
            group_id=group_id,
            source_node_id=leaf,
            reply_msg_id="m20",
            reply_text="答复",
        )
    ]
    store.load_dreaming_logs.return_value = [
        DreamingAuditRecord(
            id=1,
            bot_id="1",
            local_date=datetime.now(UTC).date(),
            mode="active",
            changes=[
                {"action": "adjust_edge", "node_id": leaf, "edge_cost": 12},
                {"action": "promote", "node_id": leaf + 1, "superseded_node_id": leaf},
                {"action": "compact_topic", "topic_id": topic, "compacted_leaf_ids": [leaf]},
                {"action": "compact_topic", "topic_id": topic, "new_leaf_id": leaf},
                {"action": "adjust_edge", "node_id": topic},
                {"action": "adjust_edge", "node_id": leaf, "group_id": 43},
            ],
        )
    ]
    route = f"{url}/api/bots/1/memory/tree"
    params = {"scope_type": "group", "scope_id": str(group_id)}
    async with ClientSession() as client:
        async with client.get(route, params=params) as response:
            assert response.status == 401
        async with client.get(route, params=params, headers=_AUTH) as response:
            normal = await response.json()
            assert response.status == 200 and normal["budget"] == 10
            assert normal["nodes"][-1]["id"] == str(leaf)
            assert normal["nodes"][-1]["title"] == "[REDACTED]"
            assert normal["nodes"][-1]["visible_under_budget"] is False
            assert normal["nodes"][-1]["full_path_cost"] == 15
            assert normal["nodes"][-1]["has_embedding"] is True
            assert normal["nodes"][-1]["embedding_dim"] == 3
            assert normal["nodes"][0]["has_embedding"] is False
            assert normal["nodes"][0]["embedding_dim"] == 0
            assert "embedding_json" not in json.dumps(normal)
        async with client.get(
            route, params={**params, "budget": "30", "node_id": str(leaf)}, headers=_AUTH
        ) as response:
            deep = await response.json()
            assert response.status == 200 and deep["budget"] == 30
            assert deep["nodes"][-1]["visible_under_budget"] is True
            assert deep["nodes"][-1]["path_cost"] == deep["edges"][-1]["path_cost"] == 15
            assert deep["attributions"][0]["source_node_id"] == str(leaf)
            adjust, promote, compacted, new_leaf = deep["dreaming"][0]["changes"]
            assert adjust["node_id"] == promote["superseded_node_id"] == str(leaf)
            assert compacted["compacted_leaf_ids_text"] == [str(leaf)]
            assert new_leaf["new_leaf_id_text"] == str(leaf)
            (evidence,) = deep["evidence_messages"]
            assert evidence == {
                **message.model_dump(
                    mode="json",
                    include={
                        "msg_id",
                        "last_msg_id",
                        "sender_alias",
                        "created_at",
                        "is_bot",
                    },
                ),
                "sender_qq": str(group_id + 8),
                "content": "蓝色铁盒 [REDACTED]",
            }
        async with client.get(
            route, params={**params, "scope_id": "42"}, headers=_AUTH
        ) as response:
            assert response.status == 404
        async with client.get(route, params={**params, "budget": "20"}, headers=_AUTH) as response:
            assert response.status == 400
    store.load_memory_tree.assert_awaited_with("1", "group", group_id)
    store.load_memory_evidence.assert_awaited_once_with(
        "1", group_id, nodes[-1].source_msg_ids[:20]
    )


async def test_memory_alias_search_scratchpad_and_dreaming_are_scoped(admin) -> None:
    server, url, _ = admin
    store = Mock(spec=PgStore)
    server.manager._memory_store = store
    runtime = server.manager.get_runtime("1")
    runtime.profile.allowed_groups = [42]
    now = datetime.now(UTC)
    qq = 2**53 + 1
    profile = UserGlobalProfile(
        bot_id="1",
        user_qq=qq,
        primary_alias="受限昵称",
        known_aliases=[
            UserAlias(group_id=42, alias="原名", first_seen_at=now, last_seen_at=now),
            UserAlias(group_id=43, alias="受限昵称", first_seen_at=now, last_seen_at=now),
        ],
    )
    store.search_memory.return_value = {
        "scratchpad": [],
        "nodes": [],
        "users": [profile.model_dump(mode="json")],
    }
    store.search_global_profiles.return_value = [profile]
    store.load_group_impressions.return_value = []
    store.load_memory_tree.return_value = (
        [
            MemoryTreeNode(
                bot_id="1",
                scope_type="user",
                owner_user_qq=qq,
                node_type=node_type,
                title="回忆",
                summary_text="喜欢海边散步",
                status=status,
                embedding_json=[0.71],
            )
            for node_type, status in (
                ("root", "active"),
                ("leaf", "active"),
                ("leaf", "superseded"),
            )
        ],
        [],
    )
    store.load_scratchpad.return_value = [
        MemoryScratchpadItem(
            id=42,
            bot_id="1",
            scope_group_id=42,
            origin="l2_note",
            summary_text="等待更新",
            expires_at=now + timedelta(minutes=60),
        )
    ]
    store.load_dreaming_logs.return_value = [
        DreamingAuditRecord(
            id=1,
            bot_id="1",
            local_date=now.date(),
            mode="dry_run",
            changes=[
                {"action": "skip_recalled", "group_id": 42, "count": 2},
                {"action": "skip_recalled", "group_id": 43, "count": 3},
            ],
        )
    ]
    base = f"{url}/api/bots/1/memory"
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{base}/search", params={"q": "原名"}) as response:
            users = (await response.json())["users"]
            assert response.status == 200
            assert users[0]["user_qq"] == str(qq)
            assert users[0]["primary_alias"] == "原名"
            assert [alias["group_id"] for alias in users[0]["known_aliases"]] == ["42"]
        async with client.get(f"{base}/users", params={"q": "原名"}) as response:
            assert response.status == 200
            (user,) = (await response.json())["users"]
            assert user["impressions"] == []
            assert user["root_impression"] == "喜欢海边散步"
            assert user["user_leaf_count"] == 1
            assert "embedding_json" not in json.dumps(user)
        store.load_memory_tree.side_effect = RuntimeError("unavailable")
        store.load_global_profiles.return_value = [profile]
        async with client.get(f"{base}/users", params={"user_qq": str(qq)}) as response:
            assert response.status == 200
            (user,) = (await response.json())["users"]
            assert user["root_impression"] == ""
            assert user["user_leaf_count"] == 0
        async with client.get(f"{base}/scratchpad", params={"group_id": "42"}) as response:
            (item,) = (await response.json())["items"]
            assert item["origin"] == "l2_note"
            assert 3500 < item["ttl_seconds"] <= 3600
        async with client.get(f"{base}/dreaming/logs") as response:
            (log,) = (await response.json())["logs"]
            assert log["mode"] == "dry_run"
            assert [item["group_id"] for item in log["changes"]] == ["42"]
    store.search_memory.assert_awaited_once_with(
        "1", "原名", group_id=None, user_qq=None, status=None, limit=50
    )


async def test_memory_user_browse_uses_exact_qq_cursor(admin) -> None:
    server, url, _ = admin
    store = Mock(spec=PgStore)
    server.manager._memory_store = store
    first_qq = 2**53 + 1
    profiles = [UserGlobalProfile(bot_id="1", user_qq=qq) for qq in (first_qq, first_qq + 1)]
    pool = Mock(
        fetch=AsyncMock(
            side_effect=[
                [{"user_qq": profile.user_qq} for profile in profiles],
                [{"user_qq": profiles[1].user_qq}],
            ]
        )
    )
    store._connected_pool.return_value = pool
    store.load_global_profiles.side_effect = [[profile] for profile in profiles]
    store.load_group_impressions.return_value = []
    store.load_memory_tree.return_value = ([], [])

    async with ClientSession(headers=_AUTH) as client:
        route = f"{url}/api/bots/1/memory/users"
        async with client.get(route, params={"after_qq": "", "limit": "1"}) as response:
            assert response.status == 200
            page = await response.json()
            assert page["next_cursor"] == page["users"][0]["user_qq"] == str(first_qq)
        async with client.get(
            route, params={"after_qq": page["next_cursor"], "limit": "1"}
        ) as response:
            assert response.status == 200
            page = await response.json()
            assert page["next_cursor"] is None
            assert page["users"][0]["user_qq"] == str(first_qq + 1)
    assert [call.args[2] for call in pool.fetch.await_args_list] == [0, first_qq]


async def test_group_context_gate_reason_is_independent_and_redacted(admin) -> None:
    server, url, _ = admin
    runtime = server.manager.get_runtime("1")
    runtime.profile.gate.pass_reason_to_main = False
    await runtime._get_session(42)
    trace = _trace().model_copy(
        update={
            "steps": [
                PipelineStep(
                    stage="L1b_model_gate",
                    status="ok",
                    latency_ms=3,
                    detail={"reason": f"判定 {_TOKEN}"},
                )
            ]
        }
    )
    server.traces.record(trace)
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/bots/1/groups/42/context") as response:
            data = await response.json()
            assert response.status == 200
            assert data["gate_reason"] == "判定 [REDACTED]"
            zones = {part["zone"]: part for part in data["zones"]}
            assert list(zones) == ["A", "B", "C", "D1", "D2"]
            assert "判定" not in zones["D2"]["content"]
            assert isinstance(zones["A"]["tokens"], int)
        async with client.get(f"{url}/api/status") as response:
            assert "energy" not in (await response.json())["bots"][0]["groups"][0]
