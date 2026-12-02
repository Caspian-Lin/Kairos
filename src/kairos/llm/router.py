"""Route text completions through a shared asynchronous HTTP pool."""

import logging
import random
import time
from asyncio import CancelledError, Semaphore, sleep
from collections import deque
from dataclasses import dataclass, field
from hashlib import sha256
from time import monotonic
from typing import Any
from uuid import uuid4
from weakref import WeakValueDictionary

import httpx

from kairos.config import LLMModelConfig
from kairos.llm.formats import CompletionRequest, build_request, parse_response
from kairos.llm.streaming import read_completion_stream
from kairos.llm.vision import prepare_images
from kairos.models import ChatMessage, LLMResult, ToolDefinition
from kairos.telemetry.operations import Operation, request_context, start_operation

_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504, 529}
_WIRE_LOGGERS = ("hpack.hpack", "httpcore.http11", "httpcore.http2")
_RPM_WINDOW_SECONDS = 60.0


@dataclass(slots=True, weakref_slot=True)
class _RequestWindow:
    attempts: deque[float] = field(default_factory=deque)

    def count(self, now: float) -> int:
        while self.attempts and self.attempts[0] <= now - _RPM_WINDOW_SECONDS:
            self.attempts.popleft()
        return len(self.attempts)

    def record(self, now: float) -> None:
        self.count(now)
        self.attempts.append(now)


_REQUEST_WINDOWS: WeakValueDictionary[tuple[str, str, str, bytes], _RequestWindow] = (
    WeakValueDictionary()
)


def _request_window(config: LLMModelConfig) -> _RequestWindow:
    model = config.model
    if config.provider == "google_ai_studio":
        model = model.removeprefix("models/")
    key = (
        config.provider,
        config.endpoint_base_url.rstrip("/"),
        model,
        sha256(config.api_key.encode()).digest(),
    )
    return _REQUEST_WINDOWS.setdefault(key, _RequestWindow())


def _hide_debug_wire_logs(record: logging.LogRecord) -> bool:
    """Keep protocol traces that can contain headers out of application logs."""
    return record.levelno >= logging.INFO


class LLMError(Exception):
    """Base exception for model routing failures."""


class LLMConfigError(LLMError):
    """The model slot or request override is unsupported."""


class LLMRequestError(LLMError):
    """A provider request failed."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class LLMResponseError(LLMError):
    """A successful HTTP response did not contain a usable completion."""


class LLMRouter:
    """Route model slots through one client with per-slot concurrency limits."""

    def __init__(
        self,
        models: dict[str, LLMModelConfig],
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        client: httpx.AsyncClient | None = None,
        _image_slots: Semaphore | None = None,
    ) -> None:
        if client is not None and transport is not None:
            raise ValueError("Choose either a shared client or a transport")
        for name in _WIRE_LOGGERS:
            logging.getLogger(name).addFilter(_hide_debug_wire_logs)
        self._models = models.copy()
        self._slots = {key: Semaphore(cfg.max_concurrency) for key, cfg in self._models.items()}
        self._request_windows = {key: _request_window(cfg) for key, cfg in self._models.items()}
        self._image_slots = _image_slots if _image_slots is not None else Semaphore(2)
        self._go_sessions = {
            key: f"ses_{uuid4().hex}"
            for key, cfg in self._models.items()
            if cfg.provider == "opencode_go"
        }
        self._owns_client = client is None
        self._client = (
            client
            if client is not None
            else httpx.AsyncClient(
                http2=True,
                limits=httpx.Limits(max_connections=30, max_keepalive_connections=15),
                transport=transport,
            )
        )

    def for_models(self, models: dict[str, LLMModelConfig]) -> "LLMRouter":
        """Use independent model slots and concurrency limits with the same HTTP pool."""
        return LLMRouter(models, client=self._client, _image_slots=self._image_slots)

    async def aclose(self) -> None:
        """Close the HTTP pool owned by this router."""
        if self._owns_client:
            await self._client.aclose()

    def slot_utilization(self, model_key: str) -> float:
        """Return the share of the slot's RPM budget used by live requests and retries."""
        cfg = self._models.get(model_key)
        if cfg is None or cfg.rpm_limit is None:
            return 0.0
        return self._request_windows[model_key].count(monotonic()) / cfg.rpm_limit

    async def chat_completion(
        self,
        model_key: str,
        messages: list[ChatMessage],
        *,
        session_id: str | None = None,
        **overrides: Any,
    ) -> LLMResult:
        cfg = self._models.get(model_key)
        if cfg is None:
            raise LLMConfigError("Unknown model_key")
        operation = start_operation("llm", model_key)
        if operation:
            tool_list = overrides.get("tools") or []
            operation.data.update(
                provider=cfg.provider,
                api_format=cfg.request_format,
                model=cfg.model,
                request_context=request_context(
                    messages,
                    [tool for tool in tool_list if isinstance(tool, ToolDefinition)]
                    if isinstance(tool_list, (list, tuple))
                    else [],
                ),
                attempts=[],
            )
        try:
            result = await self._complete(
                model_key, cfg, messages, session_id, overrides, operation
            )
        except CancelledError:
            if operation:
                operation.finish("cancelled")
            raise
        except Exception as exc:
            if operation:
                operation.finish("error", error_type=type(exc).__name__)
            raise
        if operation:
            operation.finish(
                output=result.content,
                tool_calls=[tool.model_dump(mode="json") for tool in result.tool_calls],
                prompt_tokens=result.prompt_tokens,
                completion_tokens=result.completion_tokens,
            )
        return result

    async def _complete(
        self,
        model_key: str,
        cfg: LLMModelConfig,
        messages: list[ChatMessage],
        session_id: str | None,
        overrides: dict[str, Any],
        operation: Operation | None,
    ) -> LLMResult:
        started = time.perf_counter()
        async with self._slots[model_key]:
            if operation:
                operation.mark("slot_acquired")
            images = await prepare_images(self._client, cfg, messages, self._image_slots)
            if operation:
                operation.mark("request_ready")
                for index, turn in enumerate(operation.data["request_context"]["turns"]):
                    turn["image_count"] = len(images.get(index, []))
                operation.data["request_options"] = {
                    key: value for key, value in overrides.items() if key != "tools"
                }
            try:
                request = build_request(
                    cfg,
                    messages,
                    overrides,
                    session_id=session_id or self._go_sessions.get(model_key),
                    images=images,
                )
            except ValueError as exc:
                raise LLMConfigError(str(exc)) from None
            body = await self._request_completion(
                cfg, request, self._request_windows[model_key], operation
            )
        try:
            return parse_response(body, cfg, int((time.perf_counter() - started) * 1000))
        except (ValueError, TypeError) as exc:
            raise LLMResponseError(str(exc)) from None

    async def _request_completion(
        self,
        cfg: LLMModelConfig,
        request: CompletionRequest,
        window: _RequestWindow,
        operation: Operation | None,
    ) -> object:
        timeout = httpx.Timeout(cfg.timeout_read, connect=cfg.timeout_connect)
        retries_remaining = cfg.max_retries
        backoff = 0.5
        stream = cfg.stream if cfg.stream is not None else cfg.provider == "google_ai_studio"

        while True:
            status_code = None
            retryable = True
            attempt = Operation("http", "模型请求") if operation else None
            if operation and attempt:
                operation.data["attempts"].append(attempt.data)
            try:
                window.record(monotonic())
                status_code, body = await self._exchange(cfg, request, timeout, stream, attempt)
            except CancelledError:
                if attempt:
                    attempt.finish("cancelled")
                raise
            except httpx.TimeoutException:
                message = "LLM request timed out"
            except httpx.ConnectError:
                message = "Could not connect to the LLM provider"
            except (
                httpx.HTTPError,
                httpx.InvalidURL,
                TypeError,
                ValueError,
                KeyError,
                RecursionError,
            ):
                retryable = False
                message = "Could not complete the LLM request"
            else:
                if 200 <= status_code < 300:
                    return body
                if stream and status_code in {404, 405, 501}:
                    stream = False
                    continue
                retryable = status_code in _RETRYABLE_STATUS_CODES
                message = f"LLM provider returned HTTP {status_code}"
            if attempt and attempt.data["status"] == "pending":
                attempt.finish("error", error=message)

            # Provider bodies and HTTPX exceptions can contain credentials.
            if not retryable or retries_remaining == 0:
                raise LLMRequestError(message, status_code)
            await sleep(backoff + random.uniform(0.0, 0.1))
            backoff *= 2
            retries_remaining -= 1

    async def _exchange(
        self,
        cfg: LLMModelConfig,
        request: CompletionRequest,
        timeout: httpx.Timeout,
        stream: bool,
        attempt: Operation | None,
    ) -> tuple[int, object]:
        url, payload = request.url, request.body
        if stream and cfg.request_format == "gemini_generate_content":
            url = url.removesuffix(":generateContent") + ":streamGenerateContent?alt=sse"
        elif stream:
            payload = {**payload, "stream": True}
            if cfg.request_format == "openai_chat_completions" and cfg.provider == "openai":
                payload["stream_options"] = {"include_usage": True}

        async def wire_trace(event: str, _info: object) -> None:
            if attempt and event.endswith(".send_request_body.complete"):
                attempt.mark("request_sent")

        if attempt:
            attempt.data["stream_requested"] = stream
            attempt.mark("request_dispatched")
        async with self._client.stream(
            "POST",
            url,
            json=payload,
            headers=request.headers,
            timeout=timeout,
            extensions={"trace": wire_trace} if attempt else None,
        ) as response:
            streaming = "text/event-stream" in response.headers.get("content-type", "").lower()
            if attempt:
                attempt.mark("response_headers")
                attempt.data.update(http_status=response.status_code, streaming=streaming)
            body: object = None
            if response.is_success and streaming:
                body = await read_completion_stream(response, cfg.request_format, attempt)
            elif response.is_success:
                await response.aread()
                try:
                    body = response.json()
                except (ValueError, RecursionError):
                    body = None
            if attempt:
                attempt.mark("response_complete")
                attempt.finish("ok" if response.is_success else "error")
            return response.status_code, body
