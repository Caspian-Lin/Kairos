from runtime_config_fixture import runtime_config

"""Slow-brain activity and cache contracts using deterministic HTTP responses."""

import asyncio
import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import httpx

from kairos.activities.image_gen import AsyncImageGenActivity, OpenAICompatibleImageGen
from kairos.activities.sticker_curator import StickerCurator
from kairos.activities.twitter_rss import TwitterRssActivity
from kairos.config import (
    ActivityConfig,
    BotProfile,
    CompactionConfig,
    ImageGenConfig,
    MemoryConfig,
    WorkspaceConfig,
)
from kairos.llm.router import LLMRequestError
from kairos.memory.async_worker import AsyncMemoryWorker
from kairos.models import (
    CompactionOutcome,
    ContextSummary,
    InspirationItem,
    LLMResult,
    NormalizedMessage,
    WarmMemory,
)
from kairos.protocols import (
    ContextCompactor,
    InspirationStore,
    LLMClient,
    MemoryProvider,
    SummaryStore,
)
from kairos.sandbox.workspace import BotWorkspaceSandbox

_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+l9xkAAAAASUVORK5CYII="
)
_NOW = datetime(2026, 12, 1, tzinfo=UTC)


def _profile(tmp_path: Path, **settings: object) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="bot",
        self_id=10,
        nickname="小满",
        persona_prompt="喜欢阴天和旧建筑",
        worker_model_key="worker",
        activity_model_key="worker",
        workspace=runtime_config(WorkspaceConfig, enabled=True, root_dir=str(tmp_path)),
    ).model_copy(update=settings)


def _completion(content: str) -> LLMResult:
    return LLMResult(
        content=content, model="worker", latency_ms=1, prompt_tokens=None, completion_tokens=None
    )


async def test_rss_and_atom_scoring_notes_and_limited_url_storage(tmp_path: Path) -> None:
    urls = [
        "https://feeds.example.test/rss",
        "https://feeds.example.test/atom",
    ]
    profile = _profile(
        tmp_path, activity=runtime_config(ActivityConfig, enabled=True, rss_feeds=urls)
    )
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    bodies = {
        "/rss": """
            <rss><channel>
              <item><title>老车站</title><guid>1</guid>
                    <link>https://post.example.test/old?credential=secret</link>
                    <description>&lt;p&gt;阴天的老站&lt;/p&gt;</description></item>
              <item><title>广告</title><guid>2</guid></item>
            </channel></rss>
        """,
        "/atom": """
            <feed xmlns="http://www.w3.org/2005/Atom">
              <entry><title>石桥</title><id>3</id><summary>旧桥上的雨</summary>
                     <link rel="alternate" href="https://post.example.test/bridge"/></entry>
            </feed>
        """,
    }
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = [
        _completion(json.dumps(row))
        for row in (
            {
                "score": 9.5,
                "summary": "阴天车站",
                "inner_thought": "想去画一张",
                "topics": [" 车站 ", "车站"],
            },
            {"score": 1, "summary": "不感兴趣"},
            {"score": 9, "summary": "旧石桥", "topics": ["石桥"]},
        )
    ]
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, text=bodies[request.url.path])
        )
    ) as client:
        activity = TwitterRssActivity(client, llm)
        items = await activity.run(profile, workspace)
        repeated = await activity.run(profile, workspace)

    assert items == repeated
    assert [item.summary for item in items] == ["阴天车站", "旧石桥"]
    assert items[0].topics == ["车站"]
    assert items[0].url == "https://post.example.test/old"
    assert items[0].expires_at - items[0].created_at == timedelta(hours=8)
    assert llm.chat_completion.await_count == 3
    model_key, messages = llm.chat_completion.await_args_list[0].args
    assert model_key == "worker"
    assert "阴天的老站" in messages[-1].content
    assert "<p>" not in messages[-1].content
    notes = workspace.list_files("notes")
    assert {entry.caption for entry in notes} == {"阴天车站", "旧石桥"}
    assert all(b"credential" not in workspace.read_file(entry.rel_path) for entry in notes)


async def test_invalid_feed_and_redirect_do_not_stop_other_feeds(tmp_path: Path) -> None:
    profile = _profile(
        tmp_path,
        activity=runtime_config(
            ActivityConfig,
            enabled=True,
            rss_feeds=[
                f"https://feed.example.test/{path}" for path in ("xml", "redirect", "valid")
            ],
        ),
    )
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    paths: list[str] = []

    def response(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        paths.append(path)
        if path == "/xml":
            return httpx.Response(200, text="<!DOCTYPE rss><rss/>")
        if path == "/redirect":
            return httpx.Response(302, headers={"Location": "/unexpected"})
        return httpx.Response(
            200, text="<rss><channel><item><title>旧房子</title></item></channel></rss>"
        )

    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.return_value = _completion('{"score": 9}')
    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        result = await TwitterRssActivity(client, llm).run(profile, workspace)
    assert paths == ["/xml", "/redirect", "/valid"]
    assert [item.summary for item in result] == ["旧房子"]
    llm.chat_completion.assert_awaited_once()


async def test_rss_rating_error_preserves_valid_entries_before_and_after(tmp_path: Path) -> None:
    profile = _profile(
        tmp_path,
        activity=runtime_config(
            ActivityConfig, enabled=True, rss_feeds=["https://feed.example.test/rss"]
        ),
    )
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    feed = (
        "<rss><channel>"
        "<item><title>旧楼</title></item>"
        "<item><title>本条评分失败</title></item>"
        "<item><title>雨巷</title></item>"
        "</channel></rss>"
    )
    llm = AsyncMock(spec=LLMClient)
    llm.chat_completion.side_effect = [
        _completion('{"score": 9}'),
        LLMRequestError("Model temporarily unavailable", 503),
        _completion('{"score": 9}'),
    ]
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _request: httpx.Response(200, text=feed))
    ) as client:
        items = await TwitterRssActivity(client, llm).run(profile, workspace)

    assert [item.summary for item in items] == ["旧楼", "雨巷"]
    assert {entry.caption for entry in workspace.list_files("notes")} == {"旧楼", "雨巷"}
    assert llm.chat_completion.await_count == 3


async def test_image_provider_uses_inline_bytes_and_per_bot_cooldown(tmp_path: Path) -> None:
    profile = _profile(
        tmp_path,
        image_gen=runtime_config(
            ImageGenConfig,
            enabled=True,
            model="image-model",
            base_url="https://images.example.test/v1/",
            api_key="toy-image-key",
        ),
    )
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    calls: list[httpx.Request] = []
    now = [1.0]
    encoded = base64.b64encode(_PNG).decode()

    def response(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json={"data": [{"b64_json": encoded}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        plugin = AsyncImageGenActivity(OpenAICompatibleImageGen(client), clock=lambda: now[0])
        (item,) = await plugin.run(profile, workspace)
        assert await plugin.run(profile, workspace) == []
        now[0] += profile.image_gen.cooldown_minutes * 60
        (next_item,) = await plugin.run(profile, workspace)

    assert len(calls) == 2
    assert calls[0].url.path == "/v1/images/generations"
    assert calls[0].headers["Authorization"] == "Bearer toy-image-key"
    request_data = json.loads(calls[0].content)
    assert request_data["response_format"] == "b64_json"
    assert "旧建筑" in request_data["prompt"]
    assert item.media_relpath and workspace.read_file(item.media_relpath) == _PNG
    assert item.media_relpath != next_item.media_relpath
    assert {entry.rel_path for entry in workspace.list_files("artworks")} == {
        item.media_relpath,
        next_item.media_relpath,
    }


async def test_image_provider_rejects_url_results_without_fetching_them(tmp_path: Path) -> None:
    profile = _profile(
        tmp_path,
        image_gen=runtime_config(
            ImageGenConfig,
            enabled=True,
            model="image-model",
            base_url="https://images.example.test/v1",
        ),
    )
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    requests: list[httpx.Request] = []

    def response(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"data": [{"url": "https://elsewhere.example.test/a.png"}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        assert (
            await AsyncImageGenActivity(OpenAICompatibleImageGen(client)).run(profile, workspace)
            == []
        )
    assert len(requests) == 1
    assert workspace.list_files() == []


async def test_sticker_curator_indexes_local_label_hints(tmp_path: Path) -> None:
    profile = _profile(tmp_path)
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    workspace.write_file("stickers/happy-dance.png", _PNG)
    workspace.write_file("stickers/custom.png", _PNG, tags=["自定义"])
    workspace.write_file("stickers/description.txt", b"notes")

    entries = await StickerCurator().directory_summary(workspace)
    assert {entry.rel_path: entry.tags for entry in entries} == {
        "stickers/happy-dance.png": ["happy", "dance"],
        "stickers/custom.png": ["自定义"],
    }
    persisted = {entry.rel_path: entry.tags for entry in workspace.list_files("stickers")}
    assert persisted["stickers/happy-dance.png"] == ["happy", "dance"]


def _message(number: int) -> NormalizedMessage:
    at = _NOW + timedelta(seconds=number)
    return NormalizedMessage(
        bot_id="bot",
        group_id=1,
        msg_id=str(number),
        last_msg_id=str(number),
        sender_qq=20,
        sender_alias="U1",
        content="old architecture",
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        created_at=at,
        latest_at=at,
    )


def _summary(number: int, text: str) -> ContextSummary:
    at = _NOW + timedelta(seconds=number)
    return ContextSummary(
        bot_id="bot",
        group_id=1,
        summary_text=text,
        covered_until_msg_id=str(number),
        covered_until_at=at,
        token_estimate=len(text),
        created_at=at,
    )


async def test_hot_workspace_and_latent_recall_stay_off_the_calling_path(tmp_path: Path) -> None:
    profile = _profile(tmp_path, activity=runtime_config(ActivityConfig, enabled=True))
    workspace = BotWorkspaceSandbox(profile.bot_id, profile.workspace)
    artwork = workspace.write_file("artworks/cloud.png", _PNG, caption="雨天")
    now = datetime.now(UTC)
    item = InspirationItem(
        id=10,
        bot_id="bot",
        source="rss",
        external_id="test",
        summary="旧建筑",
        score=9,
        topics=["architecture"],
        created_at=now,
        expires_at=now + timedelta(hours=1),
    )
    store = AsyncMock(spec=InspirationStore)
    store.recall_latent_inspirations.return_value = [item]
    worker = AsyncMemoryWorker(inspiration_store=store)
    try:
        worker.seed_workspace_files("bot", [artwork], group_id=1)
        worker.on_messages_updated(profile, 1, [_message(1)])
        store.recall_latent_inspirations.assert_not_awaited()
        assert worker.get_warm_memory("bot", 1).workspace_files == [artwork]
        assert worker.get_warm_memory("other", 1).workspace_files == []
        assert worker.get_warm_memory("bot", 2).workspace_files == []
        await worker._groups[("bot", 1)].task
        store.recall_latent_inspirations.assert_awaited_once_with(
            "bot", ["old", "architecture"], limit=4, group_id=1
        )
        assert worker.get_warm_memory("bot", 1).inspirations == [item]
        worker.forget_inspiration("bot", 10)
        assert not worker.get_warm_memory("bot", 1).inspirations
    finally:
        await worker.shutdown()


async def test_durable_reset_disarms_inflight_warmup(tmp_path: Path) -> None:
    profile = _profile(tmp_path, memory=runtime_config(MemoryConfig, enabled=True))
    provider = AsyncMock(spec=MemoryProvider)
    entered, release = asyncio.Event(), asyncio.Event()

    async def recall(*_args: object) -> WarmMemory:
        entered.set()
        await release.wait()
        return WarmMemory(summaries=[_summary(1, "old conversation")])

    provider.recall.side_effect = recall
    store = AsyncMock(spec=SummaryStore)
    worker = AsyncMemoryWorker(provider, summary_store=store)
    try:
        worker.schedule_warmup(profile, 1, [_message(1)])
        await asyncio.wait_for(entered.wait(), timeout=1)
        old_job = worker._groups[("bot", 1)].task
        marker = _summary(2, "")
        await worker.reset_group("bot", 1, marker, clear_hot_memory=True)
        store.save_summary.assert_awaited_once_with(marker)
        release.set()
        await asyncio.wait_for(old_job, timeout=1)
        assert worker.get_warm_memory("bot", 1) == WarmMemory()
    finally:
        await worker.shutdown()


async def test_manual_compaction_supersedes_older_inflight_compaction(tmp_path: Path) -> None:
    profile = _profile(
        tmp_path, compaction=runtime_config(CompactionConfig, enabled=True, keep_recent_messages=1)
    )
    store = AsyncMock(spec=SummaryStore)
    compactor = Mock(spec=ContextCompactor)
    compactor.should_compact.return_value = True
    entered, release = asyncio.Event(), asyncio.Event()
    manual = _summary(2, "manual")

    async def compact(*args: object) -> CompactionOutcome:
        messages = args[2]
        if len(messages) == 2:
            entered.set()
            await release.wait()
            return CompactionOutcome(status="succeeded", summary=_summary(1, "older"))
        return CompactionOutcome(status="succeeded", summary=manual)

    compactor.compact_with_outcome.side_effect = compact
    worker = AsyncMemoryWorker(summary_store=store, compactor=compactor)
    try:
        batch = [_message(1), _message(2)]
        worker.on_messages_updated(profile, 1, batch)
        await asyncio.wait_for(entered.wait(), timeout=1)
        old_job = worker._groups[("bot", 1)].task
        outcome = await worker.compact_now(profile, 1, [*batch, _message(3)], ())
        assert outcome.summary == manual
        release.set()
        await asyncio.wait_for(old_job, timeout=1)
        store.save_summary.assert_awaited_once_with(manual)
        assert worker.get_warm_memory("bot", 1).summaries == [manual]
    finally:
        await worker.shutdown()
