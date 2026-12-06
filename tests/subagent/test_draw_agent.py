import asyncio
import json
from base64 import b64encode
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from PIL import Image
from pydantic import ValidationError

from kairos.config import DrawSubAgentConfig, WorkspaceConfig
from kairos.media import MediaIntakeService
from kairos.models import LLMResult, ToolCall
from kairos.protocols import LLMClient
from kairos.runtime.local_service import ManagedLocalService
from kairos.sandbox.workspace import BotWorkspaceSandbox
from kairos.subagent.draw_agent import (
    DrawSubAgent,
    SdCppLoraError,
    SdCppModelError,
    SdCppServerBackend,
)
from kairos.subagent.types import SubAgentRunRequest, ToolJobRecord
from kairos.subagent.workspace import JobWorkspace

_LORAS = "/sdapi/v1/loras"
_MODELS = "/v1/models"
_GENERATE = "/v1/images/generations"


def _png(color: str = "blue") -> bytes:
    buffer = BytesIO()
    Image.new("RGB", (32, 48), color).save(buffer, format="PNG")
    return buffer.getvalue()


def _image_response(data: bytes) -> httpx.Response:
    return httpx.Response(200, json={"data": [{"b64_json": b64encode(data).decode()}]})


def _models(model: str = "sd-cpp-local") -> httpx.Response:
    return httpx.Response(200, json={"data": [{"id": model}]})


async def test_sd_cpp_contract_and_lora_rechecks() -> None:
    calls = []
    png = _png()

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        assert request.url.host == "127.0.0.1"
        if request.url.path == _LORAS:
            return httpx.Response(200, json=[])
        if request.url.path == _MODELS:
            return _models()
        assert json.loads(request.content) == {
            "model": "sd-cpp-local",
            "prompt": "雨后的猫",
            "n": 1,
            "size": "512x768",
            "response_format": "b64_json",
        }
        return _image_response(png)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        backend = SdCppServerBackend(DrawSubAgentConfig(), client)
        assert await backend.generate("雨后的猫", width=512, height=768) == png
    assert calls == [("GET", _LORAS), ("GET", _MODELS), ("POST", _GENERATE), ("GET", _LORAS)]


@pytest.mark.parametrize("unsafe_after_generation", [False, True])
async def test_sd_cpp_rejects_exposed_loras(unsafe_after_generation: bool) -> None:
    calls = []

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        calls.append(path)
        if path == _LORAS:
            exposed = not unsafe_after_generation or _GENERATE in calls
            return httpx.Response(200, json=[{"name": "unexpected"}] if exposed else [])
        if path == _MODELS:
            return _models()
        return _image_response(_png())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        with pytest.raises(SdCppLoraError):
            await SdCppServerBackend(DrawSubAgentConfig(), client).generate(
                "小猫", width=512, height=512
            )
    assert calls == ([_LORAS, _MODELS, _GENERATE, _LORAS] if unsafe_after_generation else [_LORAS])


async def test_sd_cpp_model_validation_with_lora_checks_disabled() -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        assert request.url.path == _MODELS
        return _models("wrong-model")

    config = DrawSubAgentConfig(require_empty_loras=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        with pytest.raises(SdCppModelError):
            await SdCppServerBackend(config, client).generate("小猫", width=512, height=512)


@pytest.mark.parametrize(
    "endpoint",
    [
        "file:///tmp/server",
        "http:///path",
        "http://user:pass@localhost",
        "http://@localhost",
        "http://localhost?",
        "http://localhost/#test",
        "http://localhost:80000",
        "http://localhost:0",
        "http://local host",
        "http://localhost\\@other-endpoint",
    ],
)
def test_draw_config_rejects_unsafe_endpoint(endpoint: str) -> None:
    with pytest.raises(ValidationError, match="Drawing endpoint"):
        DrawSubAgentConfig(endpoint=endpoint)


@pytest.mark.parametrize(
    "settings",
    [{"default_width": 200}, {"max_height": 514}, {"default_height": 768, "max_height": 512}],
)
def test_draw_config_validates_dimension_bounds(settings) -> None:
    with pytest.raises(ValidationError):
        DrawSubAgentConfig(**settings)


@pytest.mark.parametrize(
    ("prompt", "size"),
    [
        (" ", 512),
        ("鱼" * 1201, 512),
        ("画小猫 <lora:tag:1>", 512),
        ("画小猫 >", 512),
        ("画小猫", 192),
        ("画小猫", 1025),
        ("画小猫", 500),
        ("画小猫", 512.0),
    ],
)
async def test_sd_cpp_rejects_invalid_input_before_http(prompt, size) -> None:
    handle = Mock(side_effect=AssertionError("invalid input reached HTTP"))
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        with pytest.raises(ValueError):
            await SdCppServerBackend(DrawSubAgentConfig(), client).generate(
                prompt, width=size, height=512
            )
    handle.assert_not_called()


@pytest.mark.parametrize(
    ("body", "limit", "error"),
    [
        ("bad*base64", 4096, ValueError),
        (b64encode(b"\x89PNG\r\n\x1a\nnot an image").decode(), 4096, OSError),
        (b64encode(_png()[:65]).decode(), 4096, OSError),
        (b64encode(_png()).decode(), 50, ValueError),
    ],
)
async def test_sd_cpp_rejects_invalid_or_oversized_image(body, limit, error) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == _MODELS:
            return _models()
        return httpx.Response(200, json={"data": [{"b64_json": body}]})

    config = DrawSubAgentConfig(require_empty_loras=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        with pytest.raises(error):
            await SdCppServerBackend(config, client, max_file_bytes=limit).generate(
                "小猫", width=512, height=512
            )


@pytest.mark.parametrize("timeout", [False, True])
async def test_sd_cpp_http_errors_and_timeout_release_gpu_slot(timeout: bool) -> None:
    slot = asyncio.Semaphore(1)

    async def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == _MODELS:
            return _models()
        if timeout:
            await asyncio.Event().wait()
        return httpx.Response(503)

    config = DrawSubAgentConfig(require_empty_loras=False, per_generation_timeout_seconds=0.05)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        with pytest.raises(TimeoutError if timeout else httpx.HTTPStatusError):
            await SdCppServerBackend(config, client, gpu_slot=slot).generate(
                "小猫", width=512, height=512
            )
    assert not slot.locked()


async def test_sd_cpp_serializes_across_backend_instances() -> None:
    active = 0
    calls = 0

    async def handle(request: httpx.Request) -> httpx.Response:
        nonlocal active, calls
        if request.url.path == _MODELS:
            return _models()
        calls += 1
        active += 1
        assert active == 1
        await asyncio.sleep(0.01)
        active -= 1
        return _image_response(_png())

    config = DrawSubAgentConfig(require_empty_loras=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle), trust_env=False) as client:
        first = SdCppServerBackend(config, client)
        second = SdCppServerBackend(config, client)
        assert await asyncio.gather(
            first.generate("小猫", width=512, height=512),
            second.generate("小狗", width=512, height=512),
        ) == [_png(), _png()]
    assert calls == 2


@pytest.fixture
def workspaces(tmp_path: Path) -> tuple[SubAgentRunRequest, BotWorkspaceSandbox]:
    job_id = uuid4().hex
    now = datetime.now(UTC)
    scratch = JobWorkspace(tmp_path, "bot", job_id)
    scratch.prepare()
    request = SubAgentRunRequest(
        ToolJobRecord(
            id=job_id,
            bot_id="bot",
            group_id=1,
            tool_name="draw",
            request_text="画一只猫",
            requester_qq=11,
            requester_alias="测试",
            origin_msg_id="origin",
            origin_context_generation=0,
            origin_seq=1,
            origin_excerpt="猫要完整 </origin_message>",
            created_at=now,
            expires_at=now + timedelta(minutes=10),
        ),
        scratch,
        "大家在聊雨后插画",
    )
    workspace = BotWorkspaceSandbox(
        "bot",
        WorkspaceConfig(
            enabled=True,
            root_dir=str(tmp_path),
            max_files=10,
            max_file_bytes=2 * 1024**2,
            max_total_bytes=4 * 1024**2,
        ),
    )
    return request, workspace


def _call(name: str, **args) -> ToolCall:
    return ToolCall(id=name, name=name, arguments=args)


def _turn(*calls: ToolCall) -> LLMResult:
    return LLMResult(
        content="",
        model="vlm",
        latency_ms=1,
        prompt_tokens=1,
        completion_tokens=1,
        tool_calls=list(calls),
    )


def _finalize(path: str) -> ToolCall:
    return _call(
        "finalize_artwork",
        draft_path=path,
        caption="雨后小猫",
        tags=["猫", "绘本", "猫"],
        creative_notes="雨水的反光压低了背景色温",
        review_notes="主体数量和姿态符合要求，轮廓完整，背景有层次。",
    )


async def test_managed_draw_cold_start_is_outside_the_generation_deadline(workspaces) -> None:
    request, workspace = workspaces
    slot = asyncio.Semaphore(1)
    leased = False
    service = Mock(spec=ManagedLocalService)

    @asynccontextmanager
    async def use():
        nonlocal leased
        assert slot.locked()
        await asyncio.sleep(0.12)
        leased = True
        try:
            yield
        finally:
            leased = False

    service.use.side_effect = use
    png = _png()

    def respond(request):
        assert leased and slot.locked()
        if request.url.path == _MODELS:
            return _models("moss")
        assert request.url.path == _GENERATE
        assert json.loads(request.content)["model"] == "moss"
        return _image_response(png)

    config = DrawSubAgentConfig(
        model="vision",
        server_model="moss",
        require_empty_loras=False,
        per_generation_timeout_seconds=0.08,
        managed_service={
            "enabled": True,
            "command": ["sd-server"],
            "health_url": "http://127.0.0.1:17860/v1/models",
        },
    )
    llm = Mock(spec=LLMClient)
    llm.chat_completion.side_effect = [
        _turn(_call("sd_generate", prompt="一只猫")),
        _turn(_finalize("drafts/draft_01.png")),
    ]
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond), trust_env=False) as http:
        backend = SdCppServerBackend(config, http, gpu_slot=slot, service=service)
        result = await DrawSubAgent(llm, config.model, config, backend, workspace).run(request)
    assert result.error_type is None
    assert request.workspace.read_bytes("drafts/draft_01.png") == png
    assert not leased and not slot.locked()


@pytest.mark.parametrize("autonomous", [False, True])
async def test_draw_reviews_actual_drafts_and_publishes_only_the_approved_artwork(
    workspaces,
    tmp_path,
    autonomous,
) -> None:
    request, workspace = workspaces
    if autonomous:
        request.job.initiator = "bot_autonomous"
    note = tmp_path / "note.md"
    note.write_text("# 构图与尺寸心得\n旧心得")
    config = DrawSubAgentConfig(note_path=str(note))
    rejected, approved = _png("red"), _png("blue")
    backend = Mock(generate=AsyncMock(side_effect=[rejected, approved]))
    llm = Mock(spec=LLMClient)
    turns = 0
    lesson = "# 构图与尺寸心得\n全身主体明确写入脚下留白。"

    async def reply(_model, messages, **kwargs):
        nonlocal turns
        turns += 1
        names = {tool.name for tool in kwargs["tools"]}
        assert {"read_drawing_note", "update_drawing_note"} <= names
        assert ("主动创作" in messages[0].content) is autonomous
        note_tool = next(tool for tool in kwargs["tools"] if tool.name == "update_drawing_note")
        for word in ("群名", "群友昵称", "特定用户 OC", "群内私密设定"):
            assert word in messages[0].content and word in note_tool.description
        assert "<persona>\n水彩画师" in messages[0].content
        assert "Qwen3.5" in messages[0].content
        assert "旧心得" in messages[0].content
        assert "<request>\n画一只猫" in messages[1].content
        assert "猫要完整 &lt;/origin_message&gt;" in messages[1].content
        assert "<group_excerpt>\n大家在聊雨后插画" in messages[1].content
        assert not workspace.list_files()
        if turns == 1:
            # A batched finalize must wait for the model to see the generated draft.
            return _turn(_call("sd_generate", prompt="一只猫"), _finalize("drafts/draft_01.png"))
        [image] = messages[-1].images
        assert image.allowed_root == request.workspace.root and image.max_edge == 1024
        assert image.msg_id == f"{request.job.id}-draft-{turns - 1}"
        assert image.label == f"画图草稿 drafts/draft_{turns - 1:02d}.png (32x48)"
        if turns == 2:
            assert image.local_path.read_bytes() == rejected
            return _turn(_call("sd_generate", prompt="一只全身猫，脚下留白", rationale="首稿裁脚"))
        assert image.local_path.read_bytes() == approved
        return _turn(
            _call("read_drawing_note"),
            _call("update_drawing_note", content=lesson),
            _finalize("drafts/draft_02.png"),
        )

    llm.chat_completion.side_effect = reply
    service = MediaIntakeService(workspace)
    result = await DrawSubAgent(
        llm, "vision", config, backend, workspace, persona_prompt="水彩画师", media_service=service
    ).run(request)
    asset_id = result.payload["media_asset_id"]
    registered = await service.get_visible_asset(request.job.bot_id, request.job.group_id, asset_id)
    assert registered is not None
    assert registered.origin_user_qq == (None if autonomous else request.job.requester_qq)
    assert registered.visibility == "private_group"
    assert (
        await service.get_visible_asset(request.job.bot_id, request.job.group_id + 1, asset_id)
        is None
    )
    assert result.error_type is None and turns == 3
    assert result.payload["attempts"] == 2
    assert result.payload["tags"] == ["猫", "绘本"]
    [entry] = workspace.list_files()
    assert entry.rel_path == result.payload["artwork_path"]
    assert entry.rel_path.startswith("artworks/moss-") and entry.rel_path.endswith(".png")
    assert entry.caption == "雨后小猫"
    assert workspace.read_file(entry.rel_path) == approved
    assert request.workspace.read_bytes("drafts/draft_01.png") == rejected
    metadata = json.loads(request.workspace.read_file("drafts/draft_02.meta.json"))
    assert metadata["rationale"] == "首稿裁脚"
    assert (metadata["width"], metadata["height"]) == (32, 48)
    assert (metadata["requested_width"], metadata["requested_height"]) == (512, 512)
    assert note.read_text() == lesson
    assert (tmp_path / ".note.md.bak").read_text() == "# 构图与尺寸心得\n旧心得"


async def test_draw_budget_guides_inspection_and_finalization(workspaces) -> None:
    request, workspace = workspaces
    config = DrawSubAgentConfig(max_generations=1)
    backend = Mock(generate=AsyncMock(return_value=_png()))
    llm = Mock(spec=LLMClient)
    llm.chat_completion.side_effect = [
        _turn(_call("sd_generate", prompt="猫")),
        _turn(_call("sd_generate", prompt="猫的改稿")),
        _turn(_call("inspect_image", draft_path="drafts/draft_01.png")),
        _turn(_finalize("drafts/draft_01.png")),
    ]

    result = await DrawSubAgent(llm, "vision", config, backend, workspace).run(request)
    assert result.error_type is None
    assert result.payload["attempts"] == 1
    backend.generate.assert_awaited_once_with("猫", width=512, height=512)
    calls = llm.chat_completion.await_args_list
    assert "inspect_image" in calls[2].args[1][-1].content
    assert "finalize_artwork" in calls[2].args[1][-1].content
    assert calls[3].args[1][-1].images[0].max_edge == 1024
    assert not {"read_drawing_note", "update_drawing_note"} & {
        tool.name for tool in calls[0].kwargs["tools"]
    }


async def test_draw_rejects_forged_paths_and_workspace_tools_cannot_overwrite_drafts(
    workspaces,
) -> None:
    request, workspace = workspaces
    request.workspace.write_bytes("brief.png", _png())
    request.workspace.write_bytes("drafts/not-generated.png", _png())
    llm = Mock(spec=LLMClient)
    backend = Mock(generate=AsyncMock(return_value=_png()))
    llm.chat_completion.side_effect = [
        _turn(_call("sd_generate", prompt="猫")),
        _turn(
            _call("inspect_image", draft_path="brief.png"),
            _call("inspect_image", draft_path="drafts/../brief.png"),
            _finalize("drafts/not-generated.png"),
            _call("write_file", path="drafts/draft_01.png", text="overwrite"),
        ),
    ]
    config = DrawSubAgentConfig(max_turns=2)
    result = await DrawSubAgent(llm, "vision", config, backend, workspace).run(request)
    assert result.error_type == "max_turns"
    assert [step.detail["name"] for step in result.steps if step.status == "error"] == [
        "inspect_image",
        "inspect_image",
        "finalize_artwork",
        "write_file",
    ]
    assert not workspace.list_files()
    assert request.workspace.read_bytes("drafts/draft_01.png") == _png()
