"""Generate sandbox artwork through an asynchronous, pluggable image provider."""

import asyncio
import base64
import json
from collections.abc import Callable
from datetime import timedelta
from time import monotonic
from uuid import uuid4

import httpx

from kairos.activities.base import clean_text, read_response, report_activity_error
from kairos.config import BotProfile, ImageGenConfig
from kairos.media import MediaIntakeService
from kairos.models import InspirationItem
from kairos.protocols import ImageGenPlugin, WorkspaceSandboxProtocol

_MAX_IMAGE_BYTES = 5 * 1024 * 1024
_MAX_RESPONSE_BYTES = 4 * ((_MAX_IMAGE_BYTES + 2) // 3) + 32 * 1024


def _image_extension(data: bytes) -> str:
    if data.startswith(b"\x89PNG\r\n\x1a\n") and len(data) >= 24 and data[12:16] == b"IHDR":
        return ".png"
    if data.startswith(b"\xff\xd8\xff") and data.endswith(b"\xff\xd9"):
        return ".jpg"
    if data.startswith((b"GIF87a", b"GIF89a")) and len(data) >= 13:
        return ".gif"
    if data.startswith(b"RIFF") and data[8:12] == b"WEBP" and len(data) >= 20:
        return ".webp"
    if data.startswith(b"BM") and len(data) >= 26:
        return ".bmp"
    raise ValueError("Image provider returned an unsupported image")


def _decode_image(response: bytes) -> bytes:
    payload = json.loads(response)
    rows = payload.get("data") if isinstance(payload, dict) else None
    item = rows[0] if isinstance(rows, list) and rows else None
    encoded = item.get("b64_json") if isinstance(item, dict) else None
    if not isinstance(encoded, str):
        raise TypeError("Image provider must return inline base64 image data")
    decoded = base64.b64decode(encoded, validate=True)
    if len(decoded) > _MAX_IMAGE_BYTES:
        raise ValueError("Generated image exceeds the image byte limit")
    return decoded


class OpenAICompatibleImageGen:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self._client = client

    async def generate(self, prompt: str, config: ImageGenConfig) -> bytes:
        if config.provider != "openai_compatible":
            raise ValueError("Unsupported image provider")
        if not config.base_url:
            raise ValueError("Image generator base URL is required")
        base = config.base_url.rstrip("/")
        headers = {"Authorization": f"Bearer {config.api_key}"} if config.api_key else {}
        body: dict[str, object] = {"model": config.model, "prompt": prompt, "n": 1}
        if not config.model.startswith("gpt-image-"):
            body["response_format"] = "b64_json"
        async with asyncio.timeout(config.timeout_seconds):
            response = await read_response(
                self._client,
                "POST",
                f"{base}/images/generations",
                _MAX_RESPONSE_BYTES,
                headers=headers,
                request_body=body,
            )
            return await asyncio.to_thread(_decode_image, response)


class AsyncImageGenActivity:
    def __init__(
        self,
        generator: ImageGenPlugin,
        *,
        clock: Callable[[], float] = monotonic,
        media_service: MediaIntakeService | None = None,
    ) -> None:
        self._generator = generator
        self._media_service = media_service
        self._clock = clock
        self._last_attempt: dict[str, float] = {}
        self._active: set[str] = set()

    async def run(
        self,
        profile: BotProfile,
        workspace: WorkspaceSandboxProtocol,
        *,
        inspiration: InspirationItem | None = None,
    ) -> list[InspirationItem]:
        config = profile.image_gen
        bot_id = profile.bot_id
        elapsed = self._clock() - self._last_attempt.get(bot_id, float("-inf"))
        if (
            not config.enabled
            or not profile.workspace.enabled
            or not config.model
            or bot_id in self._active
            or elapsed < config.cooldown_minutes * 60
        ):
            return []
        self._active.add(bot_id)
        self._last_attempt[bot_id] = self._clock()
        caption = "刚画的小图"
        prompt = f"按角色的审美画一张小幅插画。角色偏好：{profile.persona_prompt[:1000]}"
        tags = ["画作", "插画"]
        if inspiration is not None:
            caption = clean_text(inspiration.summary, 100) or caption
            prompt += f"\n画面灵感：{caption}"
            tags.extend(inspiration.topics[:6])
        try:
            async with asyncio.timeout(config.timeout_seconds):
                data = await self._generator.generate(prompt, config)
            if len(data) > min(_MAX_IMAGE_BYTES, profile.workspace.max_file_bytes):
                raise ValueError("Generated image exceeds the workspace file limit")
            extension = _image_extension(data)
            external_id = uuid4().hex
            asset_id = None
            if self._media_service is not None:
                asset = await self._media_service.ingest_artwork(
                    bot_id, data, extension, caption=caption, tags=tags, origin_source="image_gen"
                )
                asset_id, rel_path, created_at = asset.id, asset.rel_path, asset.created_at
            else:
                entry = await asyncio.to_thread(
                    workspace.write_file,
                    f"artworks/{external_id}{extension}",
                    data,
                    caption=caption,
                    tags=tags,
                )
                rel_path, created_at = entry.rel_path, entry.created_at
        except (OSError, TypeError, ValueError, httpx.HTTPError) as exc:
            report_activity_error("image_gen", bot_id, exc)
            return []
        finally:
            self._active.discard(bot_id)
        return [
            InspirationItem(
                bot_id=bot_id,
                source="image_gen",
                external_id=external_id,
                summary=caption,
                inner_thought="刚把这个念头画成了小图。",
                media_relpath=rel_path,
                media_asset_id=asset_id,
                score=inspiration.score if inspiration is not None else 9.0,
                topics=tags,
                created_at=created_at,
                expires_at=created_at + timedelta(hours=profile.activity.default_ttl_hours),
            )
        ]
