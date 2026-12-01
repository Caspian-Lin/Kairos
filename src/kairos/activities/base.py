"""Shared limits and text normalization for slow-brain activities."""

from collections.abc import Sequence

import httpx
import structlog

from kairos.telemetry.log_buffer import redact_payload

_log = structlog.get_logger()


async def read_response(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    limit: int,
    *,
    headers: dict[str, str] | None = None,
    request_body: dict[str, object] | None = None,
) -> bytes:
    async with client.stream(
        method,
        url,
        headers={**(headers or {}), "Accept-Encoding": "identity"},
        json=request_body,
        auth=None,
        follow_redirects=False,
    ) as response:
        response.raise_for_status()
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise ValueError("Unexpected compressed activity response")
        if int(response.headers.get("Content-Length", "0")) > limit:
            raise ValueError("Activity response exceeds the size limit")
        body = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=16 * 1024):
            if len(body) + len(chunk) > limit:
                raise ValueError("Activity response exceeds the size limit")
            body.extend(chunk)
        return bytes(body)


def clean_text(text: str, limit: int) -> str:
    redacted = redact_payload(text, max_chars=64 + limit * 4)
    return " ".join(str(redacted).split())[:limit]


def clean_topics(topics: Sequence[str]) -> list[str]:
    return list(
        dict.fromkeys(clean_text(topic, 32).casefold() for topic in topics[:8] if topic.strip())
    )


def report_activity_error(activity: str, bot_id: str, exc: Exception) -> None:
    _log.warning(
        "slow_brain_activity_failed",
        activity=activity,
        bot_id=bot_id,
        error_type=type(exc).__name__,
    )
