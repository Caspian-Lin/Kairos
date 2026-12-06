"""OneBot v11 WebSocket gateway and action sender."""

import asyncio
import base64
import json
import os
import stat
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from secrets import compare_digest
from types import SimpleNamespace
from typing import Any, Never
from uuid import uuid4

import structlog
from aiohttp import (
    ClientError,
    ClientSession,
    ClientTimeout,
    ClientWebSocketResponse,
    ClientWSTimeout,
    TraceConfig,
    TraceRequestRedirectParams,
    WSCloseCode,
    WSMsgType,
    WSServerHandshakeError,
    web,
)

from kairos.config import OneBotWSConfig
from kairos.models import EmojiLikeNoticeEvent, MessageSegment, RawGroupEvent
from kairos.telemetry.log_buffer import redact_payload
from kairos.telemetry.operations import Operation, start_operation

_log = structlog.get_logger()
_MAX_IMAGE_BYTES = 5 * 1024 * 1024
_IMAGE_SUFFIXES = {".bmp", ".gif", ".jpeg", ".jpg", ".png", ".webp"}
_NAPCAT_SEND_CHECK_FAILED = (
    "EventChecker Failed: NTEvent serviceAndMethod:NodeIKernelMsgService/sendMsg "
    "ListenerName:NodeIKernelMsgListener/onMsgInfoListUpdate EventRet:"
)
_RECONNECT_INITIAL_SECONDS = 1.0
_RECONNECT_MAX_SECONDS = 30.0

type _Socket = web.WebSocketResponse | ClientWebSocketResponse


class OneBotSendError(RuntimeError):
    """A OneBot action failed or did not return a usable receipt."""


class BotOfflineError(OneBotSendError):
    """The bot's OneBot connection or QQ account is offline."""


@dataclass(slots=True)
class _PendingEcho:
    socket: _Socket
    future: asyncio.Future[dict[str, Any]]
    timing: Operation | None = None


class OneBotWSGateway:
    def __init__(
        self,
        config: OneBotWSConfig,
        on_group_event: Callable[[RawGroupEvent], Awaitable[None]] | None = None,
        *,
        on_emoji_like_notice: Callable[[EmojiLikeNoticeEvent], Awaitable[None]] | None = None,
        expected_self_id: int | None = None,
    ) -> None:
        self.config = config
        self.on_group_event = on_group_event
        self.on_bot_online: Callable[[int], Awaitable[None]] | None = None
        self.on_group_poke: Callable[[int, int], Awaitable[None]] | None = None
        self.on_emoji_like_notice = on_emoji_like_notice
        self.pending_echoes: dict[str, _PendingEcho] = {}
        self._connections: dict[int, _Socket] = {}
        self._sockets: set[_Socket] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self._runner: web.AppRunner | None = None
        self._forward_task: asyncio.Task[None] | None = None
        self._expected_self_id = expected_self_id
        self._lifecycle_lock = asyncio.Lock()
        self._image_send_lock = asyncio.Lock()
        self._closing = False

    @property
    def connected_self_ids(self) -> set[int]:
        return {self_id for self_id, socket in self._connections.items() if not socket.closed}

    @property
    def port(self) -> int:
        """Return the bound port while running, including for a port of zero."""
        if self._runner is not None and self._runner.addresses:
            return int(self._runner.addresses[0][1])
        return self.config.port

    def create_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get(self.config.path, self._handle_socket, allow_head=False)
        app.on_startup.append(self._open)
        app.on_shutdown.append(self._close_sockets)
        app.on_cleanup.append(self._cancel_tasks)
        return app

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._runner is not None or self._forward_task is not None:
                return
            if (url := self.config.remote_url) is not None:
                if self._expected_self_id is None:
                    raise ValueError("OneBot forward WebSocket requires bot.self_id")
                self._closing = False
                self._forward_task = asyncio.create_task(
                    self._run_forward(url, self._expected_self_id)
                )
                return
            # HTTP request logs would include credentials provided via the query string.
            runner = web.AppRunner(self.create_app(), access_log=None)
            try:
                await runner.setup()
                await web.TCPSite(runner, self.config.host, self.config.port).start()
            except BaseException:
                await runner.cleanup()
                raise
            self._runner = runner

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            if (task := self._forward_task) is not None:
                self._closing = True
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                self._forward_task = None
                await self._cancel_tasks()
            if self._runner is not None:
                await self._runner.cleanup()
                self._runner = None

    async def _run_forward(self, url: str, self_id: int) -> None:
        token = self.config.access_token
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        trace = TraceConfig()
        trace.on_request_redirect.append(_reject_redirect)
        delay = _RECONNECT_INITIAL_SECONDS
        async with ClientSession(timeout=ClientTimeout(total=10), trace_configs=[trace]) as client:
            while not self._closing:
                try:
                    async with client.ws_connect(
                        url, headers=headers, heartbeat=30, timeout=ClientWSTimeout(ws_close=1)
                    ) as socket:
                        account_id = await self._forward_account(socket)
                        if account_id != self_id:
                            raise OneBotSendError(
                                f"Expected QQ {self_id}, received QQ {account_id}"
                            )
                        delay = _RECONNECT_INITIAL_SECONDS
                        _log.info("onebot_forward_connected", self_id=self_id)
                        await self._read_socket(socket, self_id)
                    _log.info("onebot_forward_disconnected", self_id=self_id)
                except WSServerHandshakeError as exc:
                    _log.warning(
                        "onebot_forward_handshake_failed", self_id=self_id, status=exc.status
                    )
                except OneBotSendError as exc:
                    _log.warning("onebot_forward_account_failed", self_id=self_id, reason=str(exc))
                except (ClientError, OSError) as exc:
                    _log.warning(
                        "onebot_forward_connect_failed",
                        self_id=self_id,
                        error_type=type(exc).__name__,
                    )
                await asyncio.sleep(delay)
                delay = min(delay * 2, _RECONNECT_MAX_SECONDS)

    async def _forward_account(self, socket: ClientWebSocketResponse) -> int:
        echo = uuid4().hex
        async with asyncio.timeout(self.config.send_timeout_seconds):
            await socket.send_json({"action": "get_login_info", "params": {}, "echo": echo})
            async for frame in socket:
                if frame.type == WSMsgType.ERROR:
                    break
                if frame.type != WSMsgType.TEXT or (payload := _decode(frame.data)) is None:
                    continue
                if payload.get("echo") != echo:
                    continue
                if payload.get("status") == "ok" and isinstance(data := payload.get("data"), dict):
                    try:
                        return _integer(data.get("user_id"))
                    except ValueError:
                        pass
                break
        raise OneBotSendError("No valid QQ account in the get_login_info response")

    async def _open(self, _app: web.Application) -> None:
        self._closing = False

    async def _close_sockets(self, _app: web.Application) -> None:
        self._closing = True
        for self_id, socket in self._connections.items():
            self._fail_pending(self_id, socket)
        self._connections.clear()
        await asyncio.gather(*(_close_socket(socket) for socket in self._sockets))

    async def _cancel_tasks(self, _app: web.Application | None = None) -> None:
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _track(self, work: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _authorize(self, request: web.Request) -> None:
        token = self.config.access_token
        if token is None:
            return
        header = request.headers.get("Authorization")
        if header is None:
            provided = request.query.get("access_token", "")
        else:
            scheme, _, credential = header.partition(" ")
            provided = credential if scheme.lower() == "bearer" else ""
        if not provided or not compare_digest(
            provided.encode(errors="surrogatepass"), token.encode(errors="surrogatepass")
        ):
            raise web.HTTPUnauthorized(headers={"WWW-Authenticate": "Bearer"})

    def _register(self, self_id: int, socket: _Socket) -> None:
        old_socket = self._connections.get(self_id)
        self._connections[self_id] = socket
        if old_socket is not None:
            self._fail_pending(self_id, old_socket)
            self._track(_close_socket(old_socket))
        if (callback := self.on_bot_online) is not None:
            self._track(self._dispatch_online(self_id, socket, callback))

    def _unregister(self, self_id: int, socket: _Socket) -> None:
        if self._connections.get(self_id) is socket:
            del self._connections[self_id]
        self._fail_pending(self_id, socket)

    def _fail_pending(self, self_id: int, socket: _Socket) -> None:
        for echo, pending in tuple(self.pending_echoes.items()):
            if pending.socket is socket:
                del self.pending_echoes[echo]
                if not pending.future.done():
                    pending.future.set_exception(BotOfflineError(f"Bot {self_id} disconnected"))

    async def _handle_socket(self, request: web.Request) -> web.WebSocketResponse:
        self._authorize(request)
        if self._closing:
            raise web.HTTPServiceUnavailable()
        header_id = request.headers.get("X-Self-ID")
        try:
            self_id = int(header_id) if header_id is not None else None
        except ValueError:
            raise web.HTTPBadRequest(text="Invalid X-Self-ID") from None

        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await self._read_socket(socket, self_id)
        return socket

    async def _read_socket(self, socket: _Socket, self_id: int | None) -> None:
        self._sockets.add(socket)
        try:
            if self._closing:
                await _close_socket(socket)
                return
            if self_id is not None:
                self._register(self_id, socket)
            async for frame in socket:
                if self._closing or (
                    self_id is not None and self._connections.get(self_id) is not socket
                ):
                    break
                if frame.type == WSMsgType.ERROR:
                    break
                if frame.type != WSMsgType.TEXT:
                    continue
                payload = _decode(frame.data)
                if payload is None:
                    continue
                if "self_id" in payload:
                    try:
                        claimed_id = _integer(payload["self_id"])
                    except ValueError:
                        _log.warning("onebot_invalid_self_id")
                        continue
                    if self_id is None:
                        self_id = claimed_id
                        self._register(self_id, socket)
                    elif claimed_id != self_id:
                        _log.warning("onebot_mismatched_self_id", self_id=self_id)
                        continue
                if self_id is not None:
                    self._handle_payload(self_id, socket, payload)
        finally:
            self._sockets.discard(socket)
            if self_id is not None:
                self._unregister(self_id, socket)

    def _handle_payload(self, self_id: int, socket: _Socket, payload: dict[str, Any]) -> None:
        echo = payload.get("echo")
        if isinstance(echo, str) and (pending := self.pending_echoes.get(echo)) is not None:
            if pending.socket is socket and not pending.future.done():
                if pending.timing:
                    pending.timing.mark("ack")
                pending.future.set_result(payload)
            return
        if (
            payload.get("post_type") == "notice"
            and payload.get("notice_type") == "group_msg_emoji_like"
        ):
            callback_emoji = self.on_emoji_like_notice
            if callback_emoji is not None:
                for notice in _group_emoji_like_events(self_id, payload):
                    self._track(
                        self._dispatch_status(self_id, socket, partial(callback_emoji, notice))
                    )
            return
        if (callback_poke := self.on_group_poke) is not None:
            group_id = _group_poke_target(self_id, payload)
            if group_id is not None:
                self._track(
                    self._dispatch_status(self_id, socket, lambda: callback_poke(self_id, group_id))
                )
                return
        if payload.get("post_type") != "message" or payload.get("message_type") != "group":
            _log.debug("onebot_event_ignored", self_id=self_id)
            return
        try:
            event = _group_event(self_id, payload)
        except (KeyError, TypeError, ValueError, OSError, OverflowError):
            _log.warning("onebot_invalid_group_event", self_id=self_id)
            return
        callback = self.on_group_event
        if callback is not None:
            self._track(self._dispatch(callback, event))

    async def _dispatch(
        self, callback: Callable[[RawGroupEvent], Awaitable[None]], event: RawGroupEvent
    ) -> None:
        try:
            await callback(event)
        except Exception as exc:  # noqa: BLE001 - Callback failures must stay off the socket.
            _log.warning(
                "onebot_group_callback_failed",
                self_id=event.self_id,
                group_id=event.group_id,
                error_type=type(exc).__name__,
            )

    async def _dispatch_status(
        self,
        self_id: int,
        socket: _Socket,
        callback: Callable[[], Awaitable[None]],
    ) -> None:
        if self._connections.get(self_id) is not socket or socket.closed:
            return
        try:
            await callback()
        except Exception as exc:  # noqa: BLE001 - Keep status actions off the socket reader.
            _log.warning(
                "onebot_status_callback_failed", self_id=self_id, error_type=type(exc).__name__
            )

    async def _dispatch_online(
        self,
        self_id: int,
        socket: _Socket,
        callback: Callable[[int], Awaitable[None]],
    ) -> None:
        online = await self._qq_online(socket)
        if self._connections.get(self_id) is not socket or socket.closed:
            return
        if online is False:
            _log.warning(
                "onebot_qq_offline",
                self_id=self_id,
                reason="QQ 账号离线，请在 NapCat 重新登录",
            )
            return
        await self._dispatch_status(self_id, socket, lambda: callback(self_id))

    async def get_group_list(self, self_id: int) -> dict[int, str]:
        data = await self._group_directory_action(self_id, "get_group_list", {})
        names: dict[int, str] = {}
        if isinstance(data, list):
            for row in data:
                if not isinstance(row, dict) or not (name := _text(row.get("group_name")).strip()):
                    continue
                try:
                    group_id = _integer(row.get("group_id"))
                except ValueError:
                    continue
                if 0 < group_id < 2**63:
                    names[group_id] = name
        return names

    async def get_group_info(self, self_id: int, group_id: int) -> str | None:
        data = await self._group_directory_action(self_id, "get_group_info", {"group_id": group_id})
        return (_text(data.get("group_name")).strip() or None) if isinstance(data, dict) else None

    async def _group_directory_action(
        self, self_id: int, action: str, params: dict[str, Any]
    ) -> Any:
        try:
            response = await self._call_action(self_id, action, params, "read group names")
        except OneBotSendError as exc:
            _log.debug(
                "onebot_group_lookup_failed",
                self_id=self_id,
                action=action,
                error_type=type(exc).__name__,
            )
            return None
        return response.get("data")

    async def send_group_msg(
        self, self_id: int, group_id: int, text: str, reply_to_msg_id: str | None = None
    ) -> str | None:
        segments: list[dict[str, Any]] = [{"type": "text", "data": {"text": text}}]
        if reply_to_msg_id:
            segments.insert(0, {"type": "reply", "data": {"id": str(reply_to_msg_id)}})
        return await self._send_group_segments(self_id, group_id, segments)

    async def send_group_image(
        self,
        self_id: int,
        group_id: int,
        file_path: Path,
        *,
        workspace_root: Path,
        caption: str = "",
        reply_to_msg_id: str | None = None,
    ) -> str | None:
        async with self._image_send_lock:
            payload = await asyncio.to_thread(_workspace_image_payload, file_path, workspace_root)
            segments: list[dict[str, Any]] = []
            if reply_to_msg_id:
                segments.append({"type": "reply", "data": {"id": str(reply_to_msg_id)}})
            segments.append({"type": "image", "data": {"file": payload}})
            if caption:
                segments.append({"type": "text", "data": {"text": caption}})
            return await self._send_group_segments(self_id, group_id, segments)

    async def _send_group_segments(
        self, self_id: int, group_id: int, segments: list[dict[str, Any]]
    ) -> str:
        timing = start_operation("onebot", "send_group_msg")
        if timing:
            timing.data["group_message"] = {
                "group_id": str(group_id),
                "segments": [segment["type"] for segment in segments],
                "preview": "".join(
                    segment["data"]["text"] for segment in segments if segment["type"] == "text"
                )[:600],
                "reply_to_msg_id": next(
                    (segment["data"]["id"] for segment in segments if segment["type"] == "reply"),
                    None,
                ),
            }
        try:
            response = await self._call_action(
                self_id,
                "send_group_msg",
                {"group_id": group_id, "message": segments},
                "send a message",
                timing=timing,
                group_id=group_id,
            )
            try:
                message_id = _message_id(response["data"]["message_id"])
            except (KeyError, TypeError, ValueError):
                _log.warning("onebot_send_invalid_receipt", self_id=self_id, group_id=group_id)
                if timing:
                    timing.data["error_type"] = "invalid_receipt"
                raise OneBotSendError(
                    f"Bot {self_id} returned a receipt without a message ID"
                ) from None
        except BaseException as exc:
            if timing:
                status = "cancelled" if isinstance(exc, asyncio.CancelledError) else "error"
                timing.finish(status, error_type=timing.data.get("error_type", type(exc).__name__))
            raise
        if timing:
            timing.finish(msg_id=message_id)
        return message_id

    async def _qq_online(self, socket: _Socket) -> bool | None:
        try:
            async with asyncio.timeout(min(self.config.send_timeout_seconds, 1.0)):
                response = await self._exchange_action(socket, "get_status", {})
        except (TimeoutError, OSError, RuntimeError):
            return None
        if (
            response.get("status") == "ok"
            and isinstance(data := response.get("data"), dict)
            and isinstance(online := data.get("online"), bool)
        ):
            return online
        return None

    async def set_msg_emoji_like(
        self,
        self_id: int,
        message_id: str,
        emoji_id: str,
        *,
        set_like: bool = True,
        emoji_type: str | None = None,
    ) -> None:
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("message_id must be a non-empty string")
        if not isinstance(emoji_id, str) or not emoji_id.strip():
            raise ValueError("emoji_id must be a non-empty string")
        params = {"message_id": message_id.strip(), "emoji_id": emoji_id.strip(), "set": set_like}
        if emoji_type is not None:
            if not isinstance(emoji_type, str) or not emoji_type.strip():
                raise ValueError("emoji_type must be a non-empty string")
            params["emoji_type"] = emoji_type.strip()
        response = await self._call_action(
            self_id,
            "set_msg_emoji_like",
            params,
            "set a message emoji reaction",
            message_id=message_id.strip(),
            emoji_id=emoji_id.strip(),
        )
        if isinstance(data := response.get("data"), dict) and data.get("result") is False:
            raise OneBotSendError(f"Bot {self_id} rejected the set_msg_emoji_like action")

    async def _call_action(
        self,
        self_id: int,
        action: str,
        params: dict[str, Any],
        operation: str,
        *,
        timing: Operation | None = None,
        **log_fields: Any,
    ) -> dict[str, Any]:
        socket = self._connections.get(self_id)
        if socket is None or socket.closed:
            _log.warning("onebot_send_offline", self_id=self_id, **log_fields)
            raise BotOfflineError(f"Bot {self_id} is offline")

        try:
            async with asyncio.timeout(self.config.send_timeout_seconds):
                response = await self._exchange_action(socket, action, params, timing=timing)
        except BotOfflineError:
            _log.warning("onebot_send_disconnected", self_id=self_id, **log_fields)
            raise
        except TimeoutError:
            if timing:
                timing.data["error_type"] = "TimeoutError"
            _log.warning("onebot_send_timeout", self_id=self_id, **log_fields)
            raise OneBotSendError(f"Timed out waiting for bot {self_id} to {operation}") from None
        except (OSError, RuntimeError):
            _log.warning("onebot_send_transport_failed", self_id=self_id, **log_fields)
            raise OneBotSendError(f"Could not {operation} through bot {self_id}") from None

        if timing and type(retcode := response.get("retcode")) is int:
            timing.data["retcode"] = retcode
        if response.get("status") != "ok":
            await self._reject_action(self_id, socket, action, response, **log_fields)
        return response

    async def _exchange_action(
        self,
        socket: _Socket,
        action: str,
        params: dict[str, Any],
        *,
        timing: Operation | None = None,
    ) -> dict[str, Any]:
        echo = uuid4().hex
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        owns_timing = timing is None
        timing = timing or start_operation("onebot", action)
        self.pending_echoes[echo] = _PendingEcho(socket, future, timing)
        try:
            if timing:
                timing.mark("request_dispatched")
            await socket.send_json({"action": action, "params": params, "echo": echo})
            if timing:
                timing.mark("request_sent")
            response = await future
            if timing and owns_timing:
                data = response.get("data")
                result_ok = not isinstance(data, dict) or data.get("result") is not False
                timing.finish(
                    "ok" if response.get("status") == "ok" and result_ok else "error",
                    msg_id=str(data["message_id"])
                    if isinstance(data, dict) and "message_id" in data
                    else None,
                )
            return response
        except BaseException as exc:
            if timing and owns_timing:
                timing.finish("error", error_type=type(exc).__name__)
            raise
        finally:
            self.pending_echoes.pop(echo, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                # A disconnect can fail the receipt while send_json is still in progress.
                future.exception()

    async def _reject_action(
        self,
        self_id: int,
        socket: _Socket,
        action: str,
        response: dict[str, Any],
        **log_fields: Any,
    ) -> Never:
        retcode, wording = _response_error(response)
        qq_online = None
        if (
            action == "send_group_msg"
            and retcode == 1200
            and wording.startswith(_NAPCAT_SEND_CHECK_FAILED)
        ):
            if self._connections.get(self_id) is socket and not socket.closed:
                qq_online = await self._qq_online(socket)
                log_fields["qq_online"] = qq_online
            details = _napcat_send_error(wording)
            if type(result := details.get("result")) is int:
                log_fields["qq_result"] = result
            if detail := _text(details.get("errMsg")).strip():
                log_fields["qq_error"] = self._log_detail(detail)
            if qq_online is False:
                log_fields["hint"] = "QQ 账号离线，请在 NapCat 重新登录"
        reason = None
        if wording:
            reason = self._log_detail(wording.splitlines()[0])
        _log.warning(
            "onebot_send_rejected",
            self_id=self_id,
            action=action,
            retcode=retcode,
            reason=reason,
            **log_fields,
        )
        if qq_online is False:
            raise BotOfflineError(f"QQ account {self_id} is offline")
        raise OneBotSendError(f"Bot {self_id} rejected the {action} action")

    def _log_detail(self, text: str) -> str:
        detail = redact_payload(text, secrets=(self.config.access_token or "",), max_chars=512)
        return "".join(char if char.isprintable() else " " for char in detail)


def _response_error(response: dict[str, Any]) -> tuple[int | None, str]:
    try:
        retcode: int | None = _integer(response.get("retcode"))
    except ValueError:
        retcode = None
    wording = _text(response.get("wording")).strip() or _text(response.get("message")).strip()
    return retcode, wording


def _napcat_send_error(wording: str) -> dict[str, Any]:
    try:
        payload = json.loads(wording.removeprefix(_NAPCAT_SEND_CHECK_FAILED).strip())
    except (ValueError, RecursionError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _workspace_image_payload(file_path: Path, workspace_root: Path) -> str:
    path = file_path.absolute()
    root = workspace_root.absolute()
    try:
        relative = path.relative_to(root)
        if not relative.parts or ".." in path.parts or root.resolve(strict=True) != root:
            raise ValueError
        if path.resolve(strict=True) != path:
            raise ValueError
    except (OSError, RuntimeError, ValueError):
        raise OneBotSendError("Image path must stay inside the workspace") from None
    suffix = path.suffix.casefold()
    if suffix not in _IMAGE_SUFFIXES:
        raise OneBotSendError("Unsupported workspace image type")
    try:
        image = _read_workspace_image(root, relative)
    except OSError:
        raise OneBotSendError("Could not read workspace image") from None
    if not _valid_image_header(suffix, image):
        raise OneBotSendError("Invalid workspace image content")
    # Send the checked bytes so the OneBot peer never opens a local filesystem path.
    return "base64://" + base64.b64encode(image).decode("ascii")


def _read_workspace_image(root: Path, relative: Path) -> bytes:
    # Open each component without following symlinks, even if paths change after resolve().
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        directory = os.open(root.anchor, directory_flags)
        stack.callback(os.close, directory)
        for part in (*root.parts[1:], *relative.parts[:-1]):
            directory = os.open(part, directory_flags, dir_fd=directory)
            stack.callback(os.close, directory)
        descriptor = os.open(
            relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        with os.fdopen(descriptor, "rb") as file:
            info = os.fstat(file.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise OneBotSendError("Workspace image must be a regular file without links")
            if not 0 < info.st_size <= _MAX_IMAGE_BYTES:
                raise OneBotSendError("Workspace image size is outside the allowed range")
            data = file.read(_MAX_IMAGE_BYTES + 1)
            if not 0 < len(data) <= _MAX_IMAGE_BYTES:
                raise OneBotSendError("Workspace image size is outside the allowed range")
            return data


def _valid_image_header(suffix: str, data: bytes) -> bool:
    if suffix == ".webp":
        return data.startswith(b"RIFF") and data[8:12] == b"WEBP"
    headers = {
        ".bmp": (b"BM",),
        ".gif": (b"GIF87a", b"GIF89a"),
        ".jpeg": (b"\xff\xd8\xff",),
        ".jpg": (b"\xff\xd8\xff",),
        ".png": (b"\x89PNG\r\n\x1a\n",),
    }
    return data.startswith(headers[suffix])


async def _reject_redirect(
    _client: ClientSession, _context: SimpleNamespace, params: TraceRequestRedirectParams
) -> None:
    response = params.response
    raise WSServerHandshakeError(response.request_info, response.history, status=response.status)


async def _close_socket(socket: _Socket) -> None:
    if isinstance(socket, web.WebSocketResponse):
        await socket.close(code=WSCloseCode.GOING_AWAY, drain=False)
    else:
        await socket.close(code=WSCloseCode.GOING_AWAY)


def _decode(text: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(text)
        if isinstance(payload, dict):
            return payload
    except (ValueError, RecursionError):
        pass
    _log.warning("onebot_invalid_json")
    return None


def _integer(value: Any) -> int:
    if type(value) is int or isinstance(value, str):
        return int(value)
    raise ValueError("Expected an integer")


def _message_id(value: Any) -> str:
    if type(value) is int or (isinstance(value, str) and value):
        return str(value)
    raise ValueError("Expected a message ID")


def _group_poke_target(self_id: int, payload: dict[str, Any]) -> int | None:
    if (
        payload.get("post_type") != "notice"
        or payload.get("notice_type") != "notify"
        or payload.get("sub_type") != "poke"
        or "group_id" not in payload
    ):
        return None
    try:
        group_id = _integer(payload["group_id"])
        target = _integer(payload["target_id"])
        sender = _integer(payload["user_id"])
    except (KeyError, ValueError):
        _log.warning("onebot_invalid_group_poke", self_id=self_id)
        return None
    if group_id > 0 and target == self_id and sender != self_id:
        return group_id
    return None


def _group_emoji_like_events(self_id: int, payload: dict[str, Any]) -> list[EmojiLikeNoticeEvent]:
    try:
        group_id = _integer(payload["group_id"])
        user_qq = _integer(payload["user_id"])
        message_id = _message_id(payload["message_id"]).strip()
        is_add = payload["is_add"]
        if group_id <= 0 or user_qq <= 0 or not message_id or type(is_add) is not bool:
            raise ValueError("Invalid emoji notice")
    except (KeyError, ValueError):
        _log.warning("onebot_invalid_emoji_like_notice", self_id=self_id)
        return []

    likes = payload.get("likes")
    if likes is None:
        likes = [payload]
    if not isinstance(likes, list):
        return []
    events = []
    seen = set()
    for like in likes:
        if not isinstance(like, dict):
            continue
        try:
            emoji_id = _message_id(like["emoji_id"]).strip()
            raw_type = like.get("emoji_type", payload.get("emoji_type"))
            emoji_type = None if raw_type is None else _message_id(raw_type).strip()
            if not emoji_id.isascii() or not emoji_id.isdigit() or len(emoji_id) > 12:
                continue
            if emoji_type is not None and emoji_type not in {"1", "2"}:
                continue
        except (KeyError, ValueError):
            continue
        key = (emoji_id, emoji_type)
        if key in seen:
            continue
        seen.add(key)
        events.append(
            EmojiLikeNoticeEvent(
                self_id=self_id,
                group_id=group_id,
                message_id=message_id,
                user_qq=user_qq,
                emoji_id=emoji_id,
                emoji_type=emoji_type,
                is_add=is_add,
            )
        )
    return events


def _group_event(self_id: int, payload: dict[str, Any]) -> RawGroupEvent:
    sender = payload.get("sender")
    if not isinstance(sender, dict):
        sender = {}
    message = payload["message"]
    raw_message = _text(payload.get("raw_message"))
    if isinstance(message, list):
        segments = [MessageSegment.model_validate(segment) for segment in message]
    elif isinstance(message, str):
        segments = []
        raw_message = raw_message or message
    else:
        raise TypeError("Expected OneBot message segments or a CQ string")
    return RawGroupEvent(
        self_id=self_id,
        group_id=_integer(payload["group_id"]),
        msg_id=_message_id(payload["message_id"]),
        sender_qq=_integer(payload.get("user_id", sender.get("user_id"))),
        sender_nickname=_text(sender.get("nickname")),
        sender_card=_text(sender.get("card")),
        segments=segments,
        raw_message=raw_message,
        timestamp=datetime.fromtimestamp(_integer(payload["time"]), UTC),
    )


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""
