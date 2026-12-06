"""Load QQ image attachments and prepare bounded, static model input."""

import asyncio
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from io import BytesIO
from itertools import islice
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from PIL import Image, ImageOps

from kairos.config import LLMModelConfig
from kairos.models import MAX_CHAT_IMAGES, ChatMessage, MessageImage
from kairos.sandbox.workspace import _absolute_directory, _parent, _read_bytes

_QQ_IMAGE_HOSTS = {"gchat.qpic.cn", "multimedia.nt.qq.com.cn", "gxh.vip.qq.com"}
_MAX_SOURCE_BYTES = 8 * 1024 * 1024
_MAX_SOURCE_PIXELS = 24_000_000
_MAX_EDGE = 768
# Large source images can briefly consume much more memory than their upload size.
_IMAGE_DECODER = ThreadPoolExecutor(max_workers=1, thread_name_prefix="kairos-image")
_OPENAI_VISION_FAMILIES = (
    "gpt-4o",
    "chatgpt-4o",
    "gpt-4.1",
    "gpt-5",
    "gpt-6",
    "o1",
    "o3",
    "o4-mini",
)
_TEXT_OR_OTHER_MODELS = (
    "audio",
    "tts",
    "realtime",
    "embedding",
    "transcribe",
    "search",
    "image",
)


@dataclass(frozen=True, slots=True)
class PreparedImage:
    msg_id: str
    data: str = field(repr=False)
    reference: str | None = None
    label: str | None = None


def supports_vision(config: LLMModelConfig) -> bool:
    model = config.model.rsplit("/", 1)[-1].casefold()
    if any(kind in model for kind in _TEXT_OR_OTHER_MODELS):
        return False
    if config.provider in {"openai_compatible", "opencode_go"} and (
        model in {"kimi-k2.5", "kimi-k2.6"} or model.startswith("deepseek-v4")
    ):
        return True
    match config.request_format:
        case "gemini_generate_content":
            return model.startswith("gemini-")
        case "anthropic_messages":
            return model.startswith(
                ("claude-3", "claude-4", "claude-opus-", "claude-sonnet-", "claude-haiku-")
            )
        case _:
            if model.startswith(("o1-mini", "o3-mini")):
                return False
            return any(
                model == family or model.startswith(f"{family}-")
                for family in _OPENAI_VISION_FAMILIES
            )


async def prepare_images(
    client: httpx.AsyncClient,
    config: LLMModelConfig,
    messages: list[ChatMessage],
    image_slots: asyncio.Semaphore,
) -> dict[int, list[PreparedImage]]:
    if not any(message.images for message in messages) or not supports_vision(config):
        return {}
    recent_images = (
        (index, image)
        for index in reversed(range(len(messages)))
        if messages[index].role == "user"
        for image in reversed(messages[index].images)
    )
    selected = list(reversed(list(islice(recent_images, MAX_CHAT_IMAGES))))

    def key(image: MessageImage) -> tuple[Path | bytes | None, Path | None, int | None, str]:
        if image.local_path is not None:
            return image.local_path, image.allowed_root, image.max_edge, ""
        return image.data, None, image.max_edge, image.url

    unique = {key(image): image for _, image in selected}
    prepared = await asyncio.gather(
        *(_prepare_image(client, image, image_slots) for image in unique.values())
    )
    by_source = dict(zip(unique, prepared, strict=True))
    turns: dict[int, list[PreparedImage]] = {}
    for index, image in selected:
        if data := by_source[key(image)]:
            turns.setdefault(index, []).append(
                PreparedImage(image.msg_id, data, image.reference, image.label)
            )
    return turns


async def _prepare_image(
    client: httpx.AsyncClient, image: MessageImage, image_slots: asyncio.Semaphore
) -> str | None:
    try:
        async with asyncio.timeout(2.0):
            await image_slots.acquire()
            decode: asyncio.Future[str | None] | None = None
            try:
                loop = asyncio.get_running_loop()
                if image.local_path is not None:
                    decode = loop.run_in_executor(_IMAGE_DECODER, _local_image, image)
                elif image.data is not None and len(image.data) <= _MAX_SOURCE_BYTES:
                    decode = loop.run_in_executor(
                        _IMAGE_DECODER, _static_image, image.data, image.max_edge or _MAX_EDGE
                    )
                elif (data := await _download_image(client, image.url)) is not None:
                    decode = loop.run_in_executor(_IMAGE_DECODER, _static_image, data)
                return await asyncio.shield(decode) if decode is not None else None
            finally:
                if decode is None or decode.done():
                    image_slots.release()
                else:
                    # Cancellation leaves the thread and its source buffer active.
                    def release_slot(done: asyncio.Future[str | None]) -> None:
                        image_slots.release()
                        if not done.cancelled():
                            done.exception()

                    decode.add_done_callback(release_slot)
    except (
        ValueError,
        httpx.HTTPError,
        httpx.InvalidURL,
        TimeoutError,
        OSError,
        Image.DecompressionBombError,
    ):
        return None


async def _download_image(client: httpx.AsyncClient, url: str) -> bytearray | None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc not in _QQ_IMAGE_HOSTS or parsed.fragment:
        return None
    request = httpx.Request("GET", url, headers={"Accept": "image/*"})
    response = await client.send(request, auth=None, follow_redirects=False, stream=True)
    try:
        response.raise_for_status()
        data = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=65536):
            if len(data) + len(chunk) > _MAX_SOURCE_BYTES:
                return None
            data.extend(chunk)
        return data
    finally:
        await response.aclose()


def _local_image(image: MessageImage) -> str | None:
    if image.allowed_root is None or image.local_path is None:
        return None
    root = image.allowed_root.absolute()
    path = image.local_path if image.local_path.is_absolute() else root / image.local_path
    parts = path.relative_to(root).parts
    if not parts or ".." in parts:
        return None
    with _absolute_directory(root) as directory, _parent(directory, parts[:-1]) as parent:
        data = _read_bytes(parent, parts[-1], _MAX_SOURCE_BYTES)
    max_edge = min(1024, max(1, image.max_edge if image.max_edge is not None else _MAX_EDGE))
    return _static_image(data, max_edge)


def _static_image(data: bytes | bytearray, max_edge: int = _MAX_EDGE) -> str | None:
    with Image.open(BytesIO(data), formats=("JPEG", "PNG", "GIF", "WEBP", "BMP")) as source:
        if source.width * source.height > _MAX_SOURCE_PIXELS:
            return None
        if source.format == "JPEG":
            source.draft("RGB", (max_edge, max_edge))
        if source.mode in {"LA", "RGBA"}:
            # Pillow copies the full alpha image before filtered resizing.
            intermediate = 2 * max_edge
            source.thumbnail((intermediate, intermediate), Image.Resampling.NEAREST)
        source.thumbnail((max_edge, max_edge), Image.Resampling.LANCZOS)
        frame = ImageOps.exif_transpose(source).convert("RGBA")
        rgb = Image.new("RGB", frame.size, "white")
        rgb.paste(frame, mask=frame.getchannel("A"))
        output = BytesIO()
        rgb.save(output, format="JPEG", quality=82, optimize=True)
        return b64encode(output.getvalue()).decode("ascii")
