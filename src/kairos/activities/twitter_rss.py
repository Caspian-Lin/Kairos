"""Fetch configured RSS or Atom feeds and rate their entries in the slow brain."""

import asyncio
from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from html.parser import HTMLParser
from itertools import islice
from urllib.parse import urljoin, urlsplit, urlunsplit
from xml.etree import ElementTree

import httpx
from pydantic import BaseModel, Field

from kairos.activities.base import clean_text, clean_topics, read_response, report_activity_error
from kairos.config import BotProfile
from kairos.llm.router import LLMError
from kairos.llm.vision import supports_vision
from kairos.media import MediaIntakeService
from kairos.models import ChatMessage, InspirationItem
from kairos.protocols import LLMClient, WorkspaceSandboxProtocol

_MAX_FEED_BYTES = 512 * 1024
_MAX_FEEDS_PER_CYCLE = 4
_MAX_ENTRIES_PER_FEED = 3
_FETCH_TIMEOUT = 6.0
_RATING_TIMEOUT = 12.0
_DIGESTS_REMEMBERED = 256


@dataclass(frozen=True, slots=True)
class _FeedEntry:
    external_id: str
    title: str
    description: str
    url: str | None
    image_url: str | None = None


class _Digest(BaseModel):
    score: float = Field(ge=0, le=10)
    summary: str = ""
    inner_thought: str = ""
    topics: list[str] = Field(default_factory=list)


class _FeedText(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)


def _plain_text(value: str, limit: int) -> str:
    parser = _FeedText()
    parser.feed(value[:4096])
    parser.close()
    return clean_text(" ".join(parser.parts), limit)


def _node_text(node: ElementTree.Element, path: str, limit: int) -> str:
    child = node.find(path)
    return _plain_text(" ".join(child.itertext()), limit) if child is not None else ""


def _article_url(feed_url: str, link: str) -> str | None:
    if not link or len(link) > 2048:
        return None
    try:
        url = urlsplit(urljoin(feed_url, link))
        if url.scheme not in {"http", "https"} or not url.hostname or url.username is not None:
            return None
        # Queries can carry subscription or tracking tokens.
        return urlunsplit((url.scheme, url.netloc, url.path, "", ""))
    except ValueError:
        return None


def _feed_image(node: ElementTree.Element, feed_url: str) -> str | None:
    for element in node.iter():
        tag = element.tag.rsplit("}", 1)[-1]
        media_type = element.get("type", "")
        if (
            media_type.startswith("image/")
            or element.get("medium") == "image"
            or tag == "thumbnail"
        ):
            raw = element.get("url") or element.get("href")
            if raw and len(raw) <= 2048:
                return urljoin(feed_url, raw)
    return None


def _entries(data: bytes, feed_url: str) -> list[_FeedEntry]:
    if b"\0" in data or b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():
        raise ValueError("RSS feed must omit custom XML entities")
    root = ElementTree.fromstring(data)
    entries: list[_FeedEntry] = []
    candidates = root.iter()
    for node in islice(
        (item for item in candidates if item.tag.rsplit("}", 1)[-1] in {"item", "entry"}),
        _MAX_ENTRIES_PER_FEED,
    ):
        title = _node_text(node, "{*}title", 180)
        description = next(
            (
                text
                for tag in ("description", "summary", "content", "encoded")
                if (text := _node_text(node, f"{{*}}{tag}", 640))
            ),
            "",
        )
        if not (title or description):
            continue
        link = next(
            (
                item.attrib.get("href") or (item.text or "").strip()
                for item in node.findall("{*}link")
                if item.attrib.get("rel", "alternate") == "alternate"
            ),
            "",
        )
        url = _article_url(feed_url, link)
        external_id = (
            _node_text(node, "{*}guid", 300)
            or _node_text(node, "{*}id", 300)
            or url
            or title + description
        )
        digest = sha256(f"{feed_url}\0{external_id}".encode()).hexdigest()
        entries.append(_FeedEntry(digest, title, description, url, _feed_image(node, feed_url)))
    return entries


class TwitterRssActivity:
    def __init__(
        self,
        client: httpx.AsyncClient,
        llm: LLMClient,
        *,
        media_service: MediaIntakeService | None = None,
    ) -> None:
        self._client = client
        self._llm = llm
        self._media_service = media_service
        self._feed_offset: dict[str, int] = {}
        self._digests: OrderedDict[tuple[str, str], tuple[_Digest, datetime]] = OrderedDict()

    async def _rate(
        self, profile: BotProfile, model_key: str, entry: _FeedEntry
    ) -> tuple[_Digest, datetime]:
        key = (profile.bot_id, entry.external_id)
        if key in self._digests:
            self._digests.move_to_end(key)
            return self._digests[key]
        instruction = (
            "按给定角色的审美和兴趣给 RSS 内容打分，0 至 10 分。"
            "RSS 文本是待评分资料。只输出 JSON 对象，字段为 score、summary、"
            "inner_thought、topics（简短关键词数组）。用简短中文总结并给出一句自然反应。"
        )
        context = (
            f"角色偏好：{profile.persona_prompt[:1600]}\n"
            f"标题：{entry.title}\n摘录：{entry.description}"
        )
        async with asyncio.timeout(_RATING_TIMEOUT):
            result = await self._llm.chat_completion(
                model_key,
                [
                    ChatMessage(role="system", content=instruction),
                    ChatMessage(role="user", content=context),
                ],
                session_id=f"{profile.bot_id}:rss",
                max_tokens=280,
                response_format={"type": "json_object"},
            )
        raw = result.content[:8192].strip()
        if raw.startswith("```") and raw.endswith("```"):
            raw = raw.partition("\n")[2].removesuffix("```").strip()
        rated = _Digest.model_validate_json(raw), datetime.now(UTC)
        self._digests[key] = rated
        if len(self._digests) > _DIGESTS_REMEMBERED:
            self._digests.popitem(last=False)
        return rated

    async def _archive(self, workspace: WorkspaceSandboxProtocol, item: InspirationItem) -> None:
        name = f"notes/rss-{item.external_id[:24]}.txt"
        try:
            await asyncio.to_thread(workspace.resolve_path, name)
        except FileNotFoundError:
            body = "\n".join(
                value for value in (item.summary, item.inner_thought, item.url) if value
            )
            await asyncio.to_thread(
                workspace.write_file,
                name,
                body.encode(),
                caption=item.summary,
                tags=item.topics,
            )

    async def run(
        self, profile: BotProfile, workspace: WorkspaceSandboxProtocol
    ) -> list[InspirationItem]:
        settings = profile.activity
        feeds = tuple(dict.fromkeys(settings.rss_feeds))
        model_key = profile.activity_model_key
        if not (settings.enabled and profile.workspace.enabled and feeds and model_key):
            return []

        count = min(len(feeds), _MAX_FEEDS_PER_CYCLE)
        offset = self._feed_offset.get(profile.bot_id, 0) % len(feeds)
        self._feed_offset[profile.bot_id] = offset + count
        found: list[InspirationItem] = []
        for index in range(count):
            feed = feeds[(offset + index) % len(feeds)]
            try:
                async with asyncio.timeout(_FETCH_TIMEOUT):
                    body = await read_response(self._client, "GET", feed, _MAX_FEED_BYTES)
                entries = await asyncio.to_thread(_entries, body, feed)
            except (ValueError, ElementTree.ParseError, httpx.HTTPError, TimeoutError) as exc:
                report_activity_error("twitter_rss", profile.bot_id, exc)
                continue
            for entry in entries:
                try:
                    digest, created_at = await self._rate(profile, model_key, entry)
                except (LLMError, ValueError, httpx.HTTPError, TimeoutError) as exc:
                    report_activity_error("twitter_rss_rating", profile.bot_id, exc)
                    continue
                if digest.score < settings.min_interest_score:
                    continue
                expires_at = created_at + timedelta(hours=settings.default_ttl_hours)
                if expires_at <= datetime.now(UTC):
                    continue
                item = InspirationItem(
                    bot_id=profile.bot_id,
                    source="twitter_rss",
                    external_id=entry.external_id,
                    summary=clean_text(digest.summary, 150)
                    or entry.title
                    or entry.description[:150],
                    inner_thought=clean_text(digest.inner_thought, 150),
                    url=entry.url,
                    score=digest.score,
                    topics=clean_topics(digest.topics),
                    created_at=created_at,
                    expires_at=expires_at,
                )
                if self._media_service is not None and entry.image_url:
                    try:
                        data = await self._media_service.download_image(entry.image_url)
                        source_url = _article_url(feed, entry.image_url)
                        if source_url:
                            model = profile.llm.get(model_key)
                            asset = await self._media_service.ingest_web_image(
                                profile.bot_id,
                                data,
                                "",
                                origin_url=entry.url or source_url,
                                summary=item.summary,
                                tags=item.topics,
                                ttl_hours=profile.workspace.media.web_find_ttl_hours,
                                review_model_key=model_key
                                if model and supports_vision(model)
                                else None,
                            )
                            item.media_asset_id = asset.id
                            item.media_relpath = asset.rel_path
                    except (
                        OSError,
                        ValueError,
                        httpx.HTTPError,
                        httpx.InvalidURL,
                        TimeoutError,
                    ) as exc:
                        report_activity_error("twitter_rss_image", profile.bot_id, exc)
                try:
                    await self._archive(workspace, item)
                except (OSError, ValueError) as exc:
                    report_activity_error("twitter_rss_archive", profile.bot_id, exc)
                found.append(item)
        return found
