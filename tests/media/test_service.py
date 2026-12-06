import json
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
from PIL import Image
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile, WorkspaceConfig
from kairos.media import MediaIntakeService
from kairos.models import LLMResult, NormalizedMessage
from kairos.protocols import EmbeddingClient, LLMClient
from kairos.sandbox.workspace import BotWorkspaceSandbox


def _png(color: str = "red", size: tuple[int, int] = (48, 48)) -> bytes:
    buffer = BytesIO()
    Image.new("RGB", size, color).save(buffer, format="PNG")
    return buffer.getvalue()


def _profile(tmp_path: Path) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="bot",
        workspace=runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path)),
    )


def _message(text: str, group_id: int) -> NormalizedMessage:
    now = datetime.now(UTC)
    return NormalizedMessage(
        bot_id="bot",
        group_id=group_id,
        msg_id="1",
        last_msg_id="1",
        sender_qq=42,
        sender_alias="U1:小明",
        content=text,
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        created_at=now,
        latest_at=now,
    )


def _result(payload: dict) -> LLMResult:
    return LLMResult(
        content=json.dumps(payload, ensure_ascii=False),
        model="vlm",
        latency_ms=0,
        prompt_tokens=None,
        completion_tokens=None,
    )


async def test_artwork_registration_is_scoped_and_operator_scan_preserves_provenance(
    tmp_path: Path,
) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    service = MediaIntakeService(workspace)
    private = await service.ingest_artwork(
        "bot",
        _png(),
        ".png",
        caption="画作",
        tags=["小狗"],
        origin_source="draw_subagent",
        group_id=1,
        user_qq=42,
        legacy_rel_path="artworks/moss-1234abcd.png",
    )
    public = await service.ingest_artwork(
        "bot", _png("blue"), "png", caption="插画", tags=["山"], origin_source="image_gen"
    )
    assert private.id is not None and public.id is not None
    assert (private.visibility, private.origin_group_id, private.origin_user_qq) == (
        "private_group",
        1,
        42,
    )
    assert (public.visibility, public.width, public.height) == ("bot_public", 48, 48)
    assert public.rel_path == f"media/{public.sha256[:2]}/{public.sha256}.png"
    assert await service.get_visible_asset("bot", 1, private.id) == private
    assert await service.get_visible_asset("bot", 2, private.id) is None
    assert await service.get_visible_asset("other", 1, private.id) is None
    assert await service.get_visible_asset("bot", 2, public.id) == public

    workspace.write_file("artworks/copied.png", _png())
    workspace.write_file("artworks/moss-8765abcd.png", _png("green"))
    workspace.write_file("stickers/hello.png", _png("orange"), caption="你好")
    [operator] = await service.sync_operator_files("bot")
    assert operator.origin_source == "operator" and operator.visibility == "bot_public"
    assert await service.sync_operator_files("bot") == []
    assert await service.get_visible_asset_by_path("bot", 2, private.rel_path) is None
    assert await service.get_visible_asset_by_path("bot", 2, "artworks/copied.png") is None


async def test_web_enrichment_validates_bytes_and_expires(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _result({"caption": "山景", "tags": ["山"]})
    service = MediaIntakeService(workspace, llm=llm)
    with pytest.raises(ValueError, match="does not match"):
        await service.ingest_web_image(
            "bot", _png(), ".gif", origin_url="https://example.org/a", summary="", tags=[]
        )
    web = await service.ingest_web_image(
        "bot",
        _png(),
        "png",
        origin_url="https://example.org/a",
        summary="帖子",
        tags=["旅行"],
        review_model_key="vision",
        ttl_hours=24,
    )
    assert web.id is not None
    assert web.caption == "山景" and web.tags == ["山", "旅行"]
    assert web.asset_kind == "web_find" and web.visibility == "bot_public"
    assert web.expires_at > datetime.now(UTC) + timedelta(hours=23)
    assert llm.chat_completion.await_args.args[1][-1].images[0].data == _png()
    expired = await service.ingest_web_image(
        "bot",
        _png("blue"),
        "",
        origin_url="https://example.org/expired",
        summary="过时",
        tags=[],
        ttl_hours=0,
    )
    assert expired.id is not None
    assert await service.get_visible_asset("bot", 1, expired.id) is None
    await service.prune_expired("bot")
    assert [entry.rel_path for entry in workspace.list_files("media")] == [web.rel_path]


async def test_sticker_rules_and_strict_visual_review(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    llm = AsyncMock(spec=LLMClient)
    service = MediaIntakeService(workspace, llm=llm)
    for data in (_png(size=(361, 120)), _png(size=(1201, 1200)), b"not an image"):
        assert (
            await service.collect_group_sticker(profile, 1, 42, data, review_model_key="v") is None
        )
    llm.chat_completion.assert_not_awaited()
    review = {
        "is_meme_sticker": True,
        "contains_personal_photo_or_screenshot": True,
        "safe": True,
        "caption": "摊手小狗",
        "usage_hint": "无奈时用",
        "tags": ["小狗"],
    }
    llm.chat_completion.return_value = _result(review)
    assert await service.collect_group_sticker(profile, 1, 42, _png(), review_model_key="v") is None
    assert workspace.list_files() == []
    review["contains_personal_photo_or_screenshot"] = False
    llm.chat_completion.return_value = _result({**review, "safe": "true"})
    assert await service.collect_group_sticker(profile, 1, 42, _png(), review_model_key="v") is None
    llm.chat_completion.return_value = _result(review)
    asset = await service.collect_group_sticker(profile, 1, 42, _png(), review_model_key="v")
    assert asset is not None and asset.id is not None
    assert asset.caption == "摊手小狗" and asset.usage_hint == "无奈时用"
    assert asset.visibility == "private_group" and asset.origin_group_id == 1
    assert await service.get_visible_asset("bot", 2, asset.id) is None
    assert await service.collect_group_sticker(profile, 1, 42, _png(), review_model_key="v") is None
    llm.chat_completion.assert_awaited()
    assert llm.chat_completion.await_count == 3
    second = await service.collect_group_sticker(profile, 2, 99, _png(), review_model_key="v")
    assert second is not None and second.id != asset.id and second.rel_path == asset.rel_path


async def test_recall_combines_dense_and_lexical_scores_and_group_cooldown(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    embedding = AsyncMock(spec=EmbeddingClient)

    async def embed(texts):
        return [
            [1.0, 0.0] if any(term in text for term in ("欢庆", "庆祝")) else [0.0, 1.0]
            for text in texts
        ]

    embedding.embed.side_effect = embed
    service = MediaIntakeService(workspace, embedding_client=embedding)
    dense = await service.ingest_artwork(
        "bot", _png(), ".png", caption="欢庆片段", tags=[], origin_source="image_gen"
    )
    web = await service.ingest_web_image(
        "bot", _png("blue"), ".png", origin_url="https://example.org", summary="庆祝玩法", tags=[]
    )
    sticker = await service.collect_group_sticker(
        profile, 1, 42, _png("green"), summary="庆祝小猫", is_mface=True
    )
    assert web.id is not None and sticker is not None

    def recent(group_id):
        return [_message("庆祝", group_id)]

    first = await service.recall_for_group("bot", 1, recent(1))
    assert {asset.id for asset in first} == {dense.id, web.id, sticker.id}
    assert next(asset.score for asset in first if asset.id == dense.id) > 0
    await service.record_usage("bot", 1, web.id)
    same = await service.recall_for_group("bot", 1, recent(1))
    other = await service.recall_for_group("bot", 2, recent(2))
    assert same[-1].id == web.id and same[-1].share_count == 1
    assert other[0].id == web.id and other[0].share_count == 0
    assert {asset.id for asset in other} == {dense.id, web.id}
    assert await service.recall_for_group("bot", 2, recent(1)) == []


async def test_download_is_public_bounded_and_refuses_redirects(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    requests = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/redirect":
            return httpx.Response(302, headers={"Location": "http://127.0.0.1"})
        return httpx.Response(200, content=_png())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        service = MediaIntakeService(workspace, http_client=http)
        with pytest.raises(OSError):
            await service.download_image("http://127.0.0.1/media")
        assert requests == []
        with pytest.raises(httpx.HTTPStatusError):
            await service.download_image("https://93.184.216.34/redirect")
        assert len(requests) == 1
        with pytest.raises(ValueError, match="download limit"):
            await service.download_image("https://93.184.216.34/media", limit=8)
        assert await service.download_image("https://93.184.216.34/media") == _png()


async def test_sticker_review_with_text_only_model_fails_closed(tmp_path: Path) -> None:
    from kairos.config import LLMModelConfig
    from kairos.llm.router import LLMRouter

    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    called = []

    def respond(request: httpx.Request) -> httpx.Response:
        called.append(request)
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        llm = LLMRouter(
            {
                "text": LLMModelConfig(
                    model="text-only", base_url="https://example.org", api_key="test"
                )
            },
            client=http,
        )
        service = MediaIntakeService(workspace, llm=llm)
        assert (
            await service.collect_group_sticker(profile, 1, 42, _png(), review_model_key="text")
            is None
        )
    assert called == [] and workspace.list_files() == []


async def test_rss_attachment_intake_records_public_media_and_configured_ttl(
    tmp_path: Path,
) -> None:
    from kairos.activities.twitter_rss import TwitterRssActivity

    profile = _profile(tmp_path)
    profile.activity.enabled = True
    profile.activity_model_key = "worker"
    profile.activity.rss_feeds = ["https://93.184.216.34/rss"]
    profile.workspace.media.web_find_ttl_hours = 11
    workspace = BotWorkspaceSandbox("bot", profile.workspace)
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _result(
        {"score": 10, "summary": "正在下雨", "topics": ["雨"]}
    )

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rss":
            return httpx.Response(
                200,
                content=b"""
                <rss><channel><item><title>A rainy day</title><guid>rain</guid>
                <enclosure url="/image.png" type="image/png" />
                </item></channel></rss>""",
            )
        assert request.url.path == "/image.png"
        return httpx.Response(200, content=_png())

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        service = MediaIntakeService(workspace, http_client=http)
        activity = TwitterRssActivity(http, llm, media_service=service)
        [item] = await activity.run(profile, workspace)
        assert item.media_asset_id is not None
        asset = await service.get_visible_asset("bot", 2, item.media_asset_id)
    assert asset is not None and item.media_relpath == asset.rel_path
    assert asset.asset_kind == "web_find" and asset.visibility == "bot_public"
    assert timedelta(hours=10) < asset.expires_at - datetime.now(UTC) <= timedelta(hours=11)
