import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import ClientSession

from kairos import main as entry_point
from kairos.admin.config_editor import BotConfigEditor
from kairos.admin.server import AdminServer
from kairos.config import (
    AdminUIConfig,
    OneBotWSConfig,
    WorkspaceConfig,
    load_bot_profiles,
    load_global_config,
)
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.main import MultiBotManager
from kairos.models import BotFsmState, ContextSummary, LLMResult, PipelineStep, PipelineTrace
from kairos.protocols import LLMClient, MessageStore, SummaryStore
from kairos.sandbox.workspace import BotWorkspaceSandbox
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

_TOKEN = "test-admin-private-token"
_AUTH = {"Authorization": f"Bearer {_TOKEN}"}


@pytest.fixture
async def admin(config_tree: tuple[Path, Path]) -> AsyncIterator[tuple[AdminServer, str, Path]]:
    global_path, bots_dir = config_tree
    config = load_global_config(global_path)
    gateway = OneBotWSGateway(OneBotWSConfig(port=0))
    store = Mock(spec=MessageStore)
    store.load_recent_messages.return_value = []
    summaries = Mock(spec=SummaryStore)
    summaries.load_recent_summaries.return_value = []
    traces = PipelineTraceStore(secrets=[_TOKEN, config.postgres.dsn])
    logs = LogRingBuffer(secrets=[_TOKEN, config.postgres.dsn])
    manager = MultiBotManager(
        load_bot_profiles(bots_dir, config),
        store,
        Mock(spec=LLMClient),
        gateway,
        AuditLogger(store),
        summary_store=summaries,
        trace_store=traces,
    )
    editor = BotConfigEditor(bots_dir, config)
    server = AdminServer(
        AdminUIConfig(enabled=True, port=0, access_token=_TOKEN),
        manager,
        gateway,
        editor,
        logs,
        traces,
        reload_profiles=AsyncMock(),
        request_restart=Mock(),
        secrets=lambda: [_TOKEN, config.postgres.dsn],
    )
    await server.start()
    try:
        yield server, f"http://127.0.0.1:{server.port}", bots_dir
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
            assert payload["configurable_bots"] == ["1"]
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


async def test_admin_config_preserves_comments_and_secret_and_validates_draft(admin) -> None:
    _, url, bots_dir = admin
    path = bots_dir / "1.yaml"
    path.write_text(path.read_text().replace("${GEMINI_API_KEY}", "plaintext-private-model-key"))
    initial = path.read_text()
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/bots/1/config") as response:
            config = await response.json()
            assert config["llm"]["chat"]["api_key"] == "***"
            assert "plaintext-private-model-key" not in json.dumps(config)
        async with client.put(
            f"{url}/api/bots/1/config", json={"llm": {"chat": {"api_key": "bad"}}}
        ) as response:
            assert response.status == 400
        assert path.read_text() == initial
        draft = {
            "prompt_style": "strict",
            "instruction_reminder": "核对格式",
            "persona_prompt": "草稿示例",
        }
        async with client.post(
            f"{url}/api/bots/1/context-preview", json={"patch": draft}
        ) as response:
            preview = await response.json()
            assert preview["reminder"] == "核对格式"
            assert preview["budget_tokens"] == 65536 and preview["total_tokens"] > 0
            assert {"system_rules", "persona", "runtime_context"} <= {
                part["name"] for part in preview["system_sections"]
            }
            assert "plaintext-private-model-key" not in json.dumps(preview)
        async with client.post(
            f"{url}/api/bots/1/context-preview",
            json={"patch": {"instruction_reminder": "${GEMINI_API_KEY}"}},
        ) as response:
            assert response.status == 200
            payload = await response.text()
            assert "test-gemini-key" not in payload and "[REDACTED]" in payload
        assert path.read_text() == initial
        async with client.put(f"{url}/api/bots/1/config", json=draft) as response:
            assert response.status == 200
            assert (await response.json())["prompt_style"] == "strict"
    updated = path.read_text()
    assert "plaintext-private-model-key" in updated and "# gate_model_key: gate" in updated
    assert "草稿示例" in updated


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
            assert (await _next_event(response))["trace_id"] == "trace-1"
        async with client.get(f"{url}/api/traces?bot_id=1&group_id=42") as response:
            (trace,) = await response.json()
            assert trace["outcome"] == "SEND_DIRECT" and trace["steps"][0]["latency_ms"] == 7
        async with client.get(f"{url}/api/traces/trace-1") as response:
            detail = await response.json()
            assert detail["request_context"]["total_tokens"] == 10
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
        assert not preview["sample"]
        assert any("手动压缩生成的摘要" in item["content"] for item in preview["system_sections"])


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
        session.record_bot_message("1", "待压缩内容" * 20, now)
        session.record_bot_message("2", "稍后消息", now + timedelta(seconds=1))

    preview_url = f"{url}/api/bots/1/context-preview"
    context_url = f"{url}/api/bots/1/groups/{target_id}/context"
    async with ClientSession(headers=_AUTH) as client:
        async with client.get(f"{url}/api/status") as response:
            (bot,) = (await response.json())["bots"]
            assert [(group["group_id"], group["group_id_text"]) for group in bot["groups"]] == [
                (neighbor_id, str(neighbor_id)),
                (target_id, str(target_id)),
            ]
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
        session.record_bot_message(str(index), "旧对话" * 30, start + timedelta(seconds=index))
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
        "1", WorkspaceConfig(enabled=True, root_dir=str(tmp_path / "bots"))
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


async def test_run_mounts_admin_reloads_yaml_and_shuts_down_before_restart(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    global_path, bots_dir = config_tree
    config = load_global_config(global_path)
    config.admin_ui = AdminUIConfig(enabled=True, port=0)
    config.onebot_ws.port = 0
    order: list[str] = []
    store = Mock(
        connect=AsyncMock(), close=AsyncMock(side_effect=lambda: order.append("postgres_closed"))
    )
    monkeypatch.setattr(entry_point, "PgStore", Mock(return_value=store))
    started: asyncio.Queue[AdminServer] = asyncio.Queue()
    original_start = AdminServer.start

    async def capture_server(server: AdminServer) -> None:
        await original_start(server)
        started.put_nowait(server)

    monkeypatch.setattr(AdminServer, "start", capture_server)
    controller = entry_point.RestartController(lambda: order.append("restart"))
    logs = LogRingBuffer()
    service = asyncio.create_task(
        entry_point.run(
            config,
            load_bot_profiles(bots_dir, config),
            bots_dir=bots_dir,
            log_buffer=logs,
            restart_controller=controller,
        )
    )
    try:
        server = await asyncio.wait_for(started.get(), 3)
        url = f"http://127.0.0.1:{server.port}"
        async with ClientSession() as client:
            async with client.put(
                f"{url}/api/bots/1/config", json={"nickname": "重载后的 Bot"}
            ) as response:
                assert response.status == 200
            async with client.post(f"{url}/api/control/reload", json={}) as response:
                assert response.status == 200
            async with client.get(f"{url}/api/status") as response:
                assert (await response.json())["bots"][0]["nickname"] == "重载后的 Bot"
            async with client.post(f"{url}/api/control/restart", json={}) as response:
                assert response.status == 202
        await asyncio.wait_for(service, 3)
        assert order == ["postgres_closed", "restart"]
        assert server._runner is None
    finally:
        if not service.done():
            controller.stop.set()
            await asyncio.wait_for(service, 3)
