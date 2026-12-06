"""Route text completions through a shared asynchronous HTTP pool."""

import json
import logging
import random
import time
from asyncio import CancelledError, Semaphore, get_running_loop, sleep, timeout_at
from asyncio import timeout as time_limit
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from hashlib import sha256
from time import monotonic
from typing import Any, Literal
from uuid import uuid4
from weakref import WeakValueDictionary

import httpx

from kairos.config import LLMModelConfig
from kairos.llm.formats import CompletionRequest, build_request, parse_response
from kairos.llm.streaming import read_completion_stream
from kairos.llm.vision import prepare_images
from kairos.models import ChatMessage, LLMResult, ToolDefinition
from kairos.telemetry.log_buffer import redact_payload
from kairos.telemetry.operations import Operation, request_context, start_operation

_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504, 529}
_WIRE_LOGGERS = ("hpack.hpack", "httpcore.http11", "httpcore.http2")
_RPM_WINDOW_SECONDS = 60.0
_WIRE_JSON_LIMIT = 48 * 1024
_WIRE_MARKS = {
    "connect_tcp.started": "tcp_connect_started",
    "connect_tcp.complete": "tcp_connected",
    "start_tls.started": "tls_started",
    "start_tls.complete": "tls_ready",
    "send_request_headers.started": "request_write_started",
    "send_request_body.complete": "request_sent",
    "receive_response_headers.started": "response_wait_started",
}


def _exception_details(exc: Exception, secret: str) -> dict[str, str]:
    return {
        "exception_type": type(exc).__name__,
        "error_detail": redact_payload(str(exc), secrets=(secret,), max_chars=2048),
    }


async def _read_error_json(response: httpx.Response) -> object:
    data = bytearray()
    try:
        async with time_limit(0.25):
            async for chunk in response.aiter_bytes(chunk_size=4096):
                data.extend(chunk)
                if len(data) > _WIRE_JSON_LIMIT:
                    return {"_truncated": True}
    except (TimeoutError, httpx.HTTPError):
        if not data:
            return None
    if not data:
        return None
    try:
        return json.loads(data)
    except (ValueError, RecursionError):
        return {"_non_json_body": data.decode("utf-8", errors="replace")}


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


@dataclass(frozen=True, slots=True)
class CompletionDeadlines:
    headers_seconds: float
    headers_retries: int
    first_token_seconds: float


type TimeoutPhase = Literal[
    "preparation_timeout",
    "response_headers_timeout",
    "first_token_timeout",
    "response_body_timeout",
]


class CompletionTimeout(TimeoutError):
    def __init__(self, phase: TimeoutPhase) -> None:
        super().__init__(phase)
        self.phase = phase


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
        deadlines: CompletionDeadlines | None = None,
        require_images: bool = False,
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
                model_key,
                cfg,
                messages,
                session_id,
                overrides,
                operation,
                deadlines,
                require_images=require_images,
            )
        except CancelledError:
            if operation:
                operation.finish("cancelled")
            raise
        except Exception as exc:
            if operation:
                if isinstance(exc, CompletionTimeout):
                    operation.finish("error", error_type=exc.phase)
                else:
                    operation.finish(
                        "error",
                        error_type=type(exc).__name__,
                        **_exception_details(exc, cfg.api_key),
                    )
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
        deadlines: CompletionDeadlines | None,
        *,
        require_images: bool = False,
    ) -> LLMResult:
        started = time.perf_counter()
        preparation = time_limit(deadlines.headers_seconds if deadlines else None)
        try:
            async with preparation, self._slots[model_key]:
                if operation:
                    operation.mark("slot_acquired")
                images = await prepare_images(self._client, cfg, messages, self._image_slots)
                if require_images and not images:
                    raise LLMConfigError("The model request requires a readable image")
                if operation:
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
                if operation:
                    operation.mark("request_ready")
                preparation.reschedule(None)
                body = await self._request_completion(
                    cfg, request, self._request_windows[model_key], operation, deadlines
                )
        except TimeoutError:
            if preparation.expired():
                raise CompletionTimeout("preparation_timeout") from None
            raise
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
        deadlines: CompletionDeadlines | None,
    ) -> object:
        timeout = httpx.Timeout(cfg.timeout_read, connect=cfg.timeout_connect)
        retries_remaining = cfg.max_retries
        header_retries = deadlines.headers_retries if deadlines else 0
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
                status_code, body = await self._exchange(
                    cfg, request, timeout, stream, attempt, deadlines
                )
            except CancelledError:
                if attempt:
                    attempt.finish("cancelled")
                raise
            except CompletionTimeout as exc:
                retry = exc.phase == "response_headers_timeout" and header_retries > 0
                if attempt:
                    attempt.finish("error", error_type=exc.phase, retry_scheduled=retry)
                if not retry:
                    raise
                header_retries -= 1
                continue
            except httpx.TimeoutException as exc:
                message = "LLM request timed out"
                if attempt:
                    attempt.data.update(
                        error_type=type(exc).__name__, **_exception_details(exc, cfg.api_key)
                    )
            except httpx.ConnectError as exc:
                message = "Could not connect to the LLM provider"
                if attempt:
                    attempt.data.update(
                        error_type=type(exc).__name__, **_exception_details(exc, cfg.api_key)
                    )
            except (
                httpx.HTTPError,
                httpx.InvalidURL,
                TypeError,
                ValueError,
                KeyError,
                RecursionError,
            ) as exc:
                retryable = False
                message = "Could not complete the LLM request"
                if attempt:
                    attempt.data.update(
                        error_type=type(exc).__name__, **_exception_details(exc, cfg.api_key)
                    )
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
        deadlines: CompletionDeadlines | None,
    ) -> tuple[int, object]:
        url, payload = request.url, request.body
        if stream and cfg.request_format == "gemini_generate_content":
            url = url.removesuffix(":generateContent") + ":streamGenerateContent?alt=sse"
        elif stream:
            payload = {**payload, "stream": True}
            if cfg.request_format == "openai_chat_completions" and cfg.provider == "openai":
                payload["stream_options"] = {"include_usage": True}

        async def wire_trace(event: str, _info: object) -> None:
            if attempt and (mark := _WIRE_MARKS.get(event.partition(".")[2])):
                attempt.mark(mark)

        if attempt:
            attempt.data["stream_requested"] = stream
            attempt.data["request_json"] = redact_payload(
                payload, secrets=(cfg.api_key,), max_chars=_WIRE_JSON_LIMIT, omit_images=True
            )
            attempt.mark("request_dispatched")
        loop = get_running_loop()
        started = loop.time()
        headers_due = (
            started + min(deadlines.headers_seconds, deadlines.first_token_seconds)
            if deadlines
            else None
        )
        first_token_due = started + deadlines.first_token_seconds if deadlines else None
        deadline = timeout_at(headers_due)
        phase: TimeoutPhase = "response_headers_timeout"

        def first_token_received() -> None:
            nonlocal phase
            if first_token_due is not None and loop.time() >= first_token_due:
                raise CompletionTimeout("first_token_timeout")
            phase = "response_body_timeout"
            deadline.reschedule(loop.time() + cfg.timeout_read)

        client_stream = self._client.stream(
            "POST",
            url,
            json=payload,
            headers=request.headers,
            timeout=timeout,
            extensions={"trace": wire_trace} if attempt else None,
        )
        try:
            async with deadline, client_stream as response:
                if deadlines:
                    phase = "first_token_timeout"
                    deadline.reschedule(first_token_due if response.is_success else None)
                return await self._read_response(
                    response, cfg, attempt, first_token_received if deadlines else None
                )
        except (TimeoutError, httpx.TimeoutException) as exc:
            if deadlines and not isinstance(exc, CompletionTimeout):
                if attempt:
                    attempt.data.update(_exception_details(exc, cfg.api_key))
                raise CompletionTimeout(phase) from None
            raise

    async def _read_response(
        self,
        response: httpx.Response,
        cfg: LLMModelConfig,
        attempt: Operation | None,
        on_first_token: Callable[[], None] | None,
    ) -> tuple[int, object]:
        streaming = "text/event-stream" in response.headers.get("content-type", "").lower()
        if attempt:
            attempt.mark("response_headers")
            attempt.data.update(http_status=response.status_code, streaming=streaming)
        body: object = None
        if response.is_success and streaming:
            body = await read_completion_stream(
                response,
                cfg.request_format,
                attempt,
                secret=cfg.api_key,
                on_first_token=on_first_token,
            )
        elif response.is_success:
            await response.aread()
            if on_first_token:
                on_first_token()
            try:
                body = response.json()
            except (ValueError, RecursionError):
                if attempt:
                    attempt.data["response_json"] = redact_payload(
                        {
                            "_non_json_body": response.content[:_WIRE_JSON_LIMIT].decode(
                                "utf-8", errors="replace"
                            )
                        },
                        secrets=(cfg.api_key,),
                        max_chars=_WIRE_JSON_LIMIT,
                    )
            else:
                if attempt:
                    attempt.data["response_json"] = redact_payload(
                        body,
                        secrets=(cfg.api_key,),
                        max_chars=_WIRE_JSON_LIMIT,
                        omit_images=True,
                    )
        elif attempt:
            body = await _read_error_json(response)
            if body is not None:
                attempt.data["response_json"] = redact_payload(
                    body, secrets=(cfg.api_key,), max_chars=_WIRE_JSON_LIMIT, omit_images=True
                )
        if attempt:
            attempt.mark("response_complete")
            attempt.finish("ok" if response.is_success else "error")
        return response.status_code, body
