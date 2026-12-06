import asyncio
import base64
import json
from datetime import UTC, datetime
from io import BytesIO
from threading import Event

import httpx
import pytest
from PIL import Image
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, LLMAPIFormat, LLMModelConfig, LLMProvider
from kairos.harness.context_builder import ContextBuilder
from kairos.harness.normalizer import MessageNormalizer, UidAliasTable, coalesce_message
from kairos.llm import vision
from kairos.llm.router import LLMRouter
from kairos.models import ChatMessage, MessageImage, MessageSegment, RawGroupEvent

_IMAGE_URL = "https://gchat.qpic.cn/gchatpic_new/demo.gif"


def _gif() -> bytes:
    data = BytesIO()
    first = Image.new("RGB", (1200, 600), "red")
    second = Image.new("RGB", first.size, "blue")
    first.save(data, "GIF", save_all=True, append_images=[second], duration=100, loop=0)
    return data.getvalue()


@pytest.mark.parametrize(
    ("provider", "api_format", "model"),
    [
        ("google_ai_studio", "gemini_generate_content", "gemini-3.5-flash-lite"),
        ("anthropic", "anthropic_messages", "claude-sonnet-4-6"),
        ("openai", "openai_chat_completions", "gpt-4o-mini"),
        ("openai", "openai_responses", "gpt-5-mini"),
        ("opencode_go", "openai_chat_completions", "kimi-k2.6"),
        ("opencode_go", "openai_chat_completions", "deepseek-v4.1-flash"),
    ],
)
async def test_qq_image_reaches_vision_model_as_resized_first_frame(
    provider: LLMProvider, api_format: LLMAPIFormat, model: str
) -> None:
    profile = runtime_config(
        BotProfile, bot_id="1", self_id=10, nickname="Anya", persona_prompt="你叫 Anya"
    )
    now = datetime.now(UTC)
    event = RawGroupEvent(
        self_id=10,
        group_id=20,
        msg_id="30",
        sender_qq=40,
        sender_nickname="测试群友",
        sender_card="",
        segments=[MessageSegment(type="image", data={"url": _IMAGE_URL})],
        raw_message="",
        timestamp=now,
    )
    normalizer = MessageNormalizer("1", 10, UidAliasTable())
    message = normalizer.normalize(event, (), ())
    assert message is not None and message.content == "[图片]"
    assert "images" not in message.model_dump()
    followup = normalizer.normalize(
        event.model_copy(update={"msg_id": "31", "segments": [], "raw_message": "这是什么颜色"}),
        (),
        (),
    )
    assert followup is not None
    combined, merged = coalesce_message([message], followup)
    assert merged and combined.images == message.images
    turns = ContextBuilder.prepare(profile, [combined], now).build_messages(profile, now=now)
    requested = []

    def complete(request: httpx.Request) -> httpx.Response:
        requested.append(request.method)
        if request.method == "GET":
            assert str(request.url) == _IMAGE_URL
            assert (
                "authorization" not in request.headers and "x-goog-api-key" not in request.headers
            )
            return httpx.Response(200, content=_gif())
        body = json.loads(request.content)
        if api_format == "gemini_generate_content":
            parts = body["contents"][-1]["parts"]
            assert parts[-1]["inlineData"]["mimeType"] == "image/jpeg"
            image_data = parts[-1]["inlineData"]["data"]
            response = {"candidates": [{"content": {"parts": [{"text": "红色"}]}}]}
        elif api_format == "anthropic_messages":
            parts = body["messages"][-1]["content"]
            assert parts[-1]["source"]["media_type"] == "image/jpeg"
            image_data = parts[-1]["source"]["data"]
            response = {"content": [{"type": "text", "text": "红色"}]}
        elif api_format == "openai_responses":
            parts = body["input"][-1]["content"]
            assert parts[-1]["type"] == "input_image"
            image_data = parts[-1]["image_url"].removeprefix("data:image/jpeg;base64,")
            response = {
                "output": [
                    {"type": "message", "content": [{"type": "output_text", "text": "红色"}]}
                ]
            }
        else:
            parts = body["messages"][-1]["content"]
            assert parts[-1]["type"] == "image_url"
            image_data = parts[-1]["image_url"]["url"].removeprefix("data:image/jpeg;base64,")
            response = {"choices": [{"message": {"content": "红色"}}]}

        assert (
            "这是什么颜色" in body["contents"][-2]["parts"][0]["text"]
            if api_format == "gemini_generate_content"
            else "这是什么颜色" in repr(body)
        )
        assert parts[-2]["text"] == "群消息 #1 的图片"
        with Image.open(BytesIO(base64.b64decode(image_data))) as image:
            assert image.format == "JPEG" and image.size == (768, 384)
            assert image.getpixel((0, 0)) == (254, 0, 0)
        return httpx.Response(200, json=response)

    router = LLMRouter(
        {
            "chat": LLMModelConfig(
                provider=provider, api_format=api_format, model=model, api_key="test"
            )
        },
        transport=httpx.MockTransport(complete),
    )
    try:
        assert (await router.chat_completion("chat", turns)).content == "红色"
        assert requested == ["GET", "POST"]
    finally:
        await router.aclose()


@pytest.mark.parametrize(
    ("model", "url"),
    [("gpt-3.5-turbo", _IMAGE_URL), ("gpt-4o-mini", "https://gchat.qpic.cn@127.0.0.1/a")],
)
async def test_unavailable_image_keeps_text_turn(model: str, url: str) -> None:
    def complete(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert json.loads(request.content)["messages"] == [{"role": "user", "content": "[图片]"}]
        return httpx.Response(200, json={"choices": [{"message": {"content": "OK"}}]})

    router = LLMRouter(
        {"chat": LLMModelConfig(provider="openai", model=model, api_key="test")},
        transport=httpx.MockTransport(complete),
    )
    try:
        turn = ChatMessage(role="user", content="[图片]", images=(MessageImage("1", url),))
        assert (await router.chat_completion("chat", [turn])).content == "OK"
    finally:
        await router.aclose()


def test_large_transparent_image_resizes_before_premultiplying_alpha(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = BytesIO()
    Image.new("RGBA", (2400, 1200), (255, 0, 0, 128)).save(source, "PNG")
    convert = Image.Image.convert

    def bounded_convert(
        image: Image.Image, mode: str | None = None, *args, **kwargs
    ) -> Image.Image:
        if mode == "RGBa":
            assert max(image.size) <= 1536
        return convert(image, mode, *args, **kwargs)

    monkeypatch.setattr(Image.Image, "convert", bounded_convert)
    output = vision._static_image(bytearray(source.getvalue()))
    assert output is not None
    with Image.open(BytesIO(base64.b64decode(output))) as image:
        assert image.size == (768, 384)


async def test_cancelled_image_request_keeps_slot_until_decode_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slots = asyncio.Semaphore(1)
    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    finish = Event()

    def decode(_data: bytearray) -> str:
        loop.call_soon_threadsafe(started.set)
        if not finish.wait(3):
            raise TimeoutError("Test did not release the image decoder")
        return "image"

    monkeypatch.setattr(vision, "_static_image", decode)
    transport = httpx.MockTransport(lambda _request: httpx.Response(200, content=b"source"))
    async with httpx.AsyncClient(transport=transport) as client:
        model = LLMModelConfig(provider="openai", model="gpt-4o", api_key="test")
        turns = [
            ChatMessage(role="user", content="test", images=(MessageImage("test", _IMAGE_URL),))
        ]
        download = asyncio.create_task(vision.prepare_images(client, model, turns, slots))
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
            download.cancel()
            with pytest.raises(asyncio.CancelledError):
                await download
            assert slots.locked()
        finally:
            finish.set()

        await asyncio.wait_for(slots.acquire(), timeout=1)
        slots.release()


async def test_local_sandbox_image_is_bounded_and_never_fetched(tmp_path) -> None:
    root = tmp_path / "job"
    root.mkdir()
    Image.new("RGB", (1800, 900), "blue").save(root / "art.png")
    Image.new("RGB", (8, 8)).save(tmp_path / "outside.png")
    (root / "link.png").symlink_to(root / "art.png")
    (root / "linked").symlink_to(tmp_path, target_is_directory=True)
    (tmp_path / "root-link").symlink_to(root, target_is_directory=True)
    (root / "oversize.png").touch()
    with (root / "oversize.png").open("wb") as stream:
        stream.truncate(vision._MAX_SOURCE_BYTES + 1)

    def no_http(_request):
        pytest.fail("Local artwork must use a descriptor under its allowed root")

    model = LLMModelConfig(provider="openai", model="gpt-4o", api_key="test")
    async with httpx.AsyncClient(transport=httpx.MockTransport(no_http)) as client:
        for index, path, allowed_root in [
            ("link", root / "link.png", root),
            ("ancestor-link", root / "linked/outside.png", root),
            ("root-link", tmp_path / "root-link/art.png", tmp_path / "root-link"),
            ("traversal", root / "../outside.png", root),
            ("external", tmp_path / "outside.png", root),
            ("no-root", root / "art.png", None),
            ("oversize", root / "oversize.png", root),
        ]:
            turns = [
                ChatMessage(
                    role="user",
                    content="test",
                    images=(MessageImage(index, local_path=path, allowed_root=allowed_root),),
                )
            ]
            assert not await vision.prepare_images(client, model, turns, asyncio.Semaphore(1))

        for requested, expected in [(128, 128), (4096, 1024)]:
            attachment = MessageImage(
                "art",
                local_path=root / "art.png",
                allowed_root=root,
                label="作品",
                max_edge=requested,
            )
            turns = [ChatMessage(role="user", content="查看", images=(attachment,))]
            prepared = await vision.prepare_images(client, model, turns, asyncio.Semaphore(1))
            assert prepared[0][0].label == "作品"
            with Image.open(BytesIO(base64.b64decode(prepared[0][0].data))) as image:
                assert image.size == (expected, expected // 2)
