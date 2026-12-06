import asyncio
import base64
import shutil
import ssl
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from aiohttp import ClientSession, WSMsgType, WSServerHandshakeError, connector, web
from structlog.testing import capture_logs

from kairos.config import OneBotWSConfig
from kairos.gateway import onebot_ws
from kairos.gateway.onebot_ws import BotOfflineError, OneBotSendError, OneBotWSGateway
from kairos.models import EmojiLikeNoticeEvent, MessageSegment, RawGroupEvent
from kairos.telemetry.operations import capture_operations, set_operation_stage

_PNG_BASE64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j3ioAAAAASUVORK5CYII="
)
_NAPCAT_SEND_FAILURE = {
    "status": "failed",
    "retcode": 1200,
    "wording": (
        "EventChecker Failed: NTEvent serviceAndMethod:NodeIKernelMsgService/sendMsg "
        "ListenerName:NodeIKernelMsgListener/onMsgInfoListUpdate EventRet:\n"
        '{"result": -1, "errMsg": "网络连接异常 fixture-token"}'
    ),
}


@asynccontextmanager
async def _gateway(
    callback: Callable[[RawGroupEvent], Awaitable[None]] | None = None,
    **config: Any,
) -> AsyncIterator[tuple[OneBotWSGateway, ClientSession, str]]:
    settings = OneBotWSConfig(port=0, **config)
    gateway = OneBotWSGateway(settings, callback)
    await gateway.start()
    try:
        async with ClientSession() as client:
            yield gateway, client, f"http://127.0.0.1:{gateway.port}{settings.path}"
    finally:
        await gateway.stop()


def _message(self_id: int, msg_id: int, **overrides: Any) -> dict[str, Any]:
    return {
        "self_id": self_id,
        "post_type": "message",
        "message_type": "group",
        "group_id": 300,
        "message_id": msg_id,
        "user_id": 201,
        "sender": {"nickname": "测试群友", "card": "测试名片"},
        "time": 1_700_000_000,
        "message": [{"type": "text", "data": {"text": "hello"}}],
        **overrides,
    }


def _receipt(request: dict[str, Any], msg_id: int) -> dict[str, Any]:
    return {"echo": request["echo"], "status": "ok", "data": {"message_id": msg_id}}


def _status_receipt(request: dict[str, Any], online: bool) -> dict[str, Any]:
    assert request["action"] == "get_status"
    return {"echo": request["echo"], "status": "ok", "data": {"online": online, "good": True}}


async def test_group_directory_uses_onebot_actions_and_tolerates_failures() -> None:
    async with (
        _gateway() as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.timeout(3),
    ):
        listing = asyncio.create_task(gateway.get_group_list(101))
        action = await peer.receive_json()
        assert action["action"] == "get_group_list" and action["params"] == {}
        await peer.send_json(
            {
                "echo": action["echo"],
                "status": "ok",
                "retcode": 0,
                "data": [
                    {"group_id": "9007199254740993", "group_name": " 测试群 "},
                    {"group_id": 300, "group_name": "另一群"},
                    {"group_id": "invalid", "group_name": "忽略"},
                    {"group_id": 301, "group_name": ""},
                ],
            }
        )
        assert await listing == {9007199254740993: "测试群", 300: "另一群"}

        for group_id, status in [(300, "ok"), (301, "failed")]:
            info = asyncio.create_task(gateway.get_group_info(101, group_id))
            action = await peer.receive_json()
            assert action["action"] == "get_group_info" and action["params"] == {
                "group_id": group_id
            }
            await peer.send_json(
                {
                    "echo": action["echo"],
                    "status": status,
                    "retcode": 0 if status == "ok" else 100,
                    "data": {"group_name": "改名了"} if status == "ok" else None,
                }
            )
            assert await info == ("改名了" if status == "ok" else None)
        assert await gateway.get_group_list(999) == {}
        assert await gateway.get_group_info(999, 300) is None


@pytest.fixture(scope="module")
def wss_contexts(tmp_path_factory: pytest.TempPathFactory) -> tuple[ssl.SSLContext, ssl.SSLContext]:
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("OpenSSL is required to generate a temporary TLS certificate")
    tmp = tmp_path_factory.mktemp("onebot-wss")
    cert, key = tmp / "cert.pem", tmp / "key.pem"
    subprocess.run(
        [
            openssl,
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-nodes",
            "-keyout",
            str(key),
            "-out",
            str(cert),
            "-days",
            "2",
            "-subj",
            "/CN=onebot-test",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)
    return server, ssl.create_default_context(cafile=str(cert))


@asynccontextmanager
async def _wss_server(
    handler: Callable[[web.Request], Awaitable[web.StreamResponse]], context: ssl.SSLContext
) -> AsyncIterator[str]:
    app = web.Application()
    app.router.add_get("/", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context).start()
        yield f"wss://127.0.0.1:{runner.addresses[0][1]}/"
    finally:
        await runner.cleanup()


async def _receive_login_info(socket: web.WebSocketResponse, account_id: int) -> None:
    request = await socket.receive_json()
    assert request["action"] == "get_login_info"
    await socket.send_json(
        {"echo": request["echo"], "status": "ok", "retcode": 0, "data": {"user_id": account_id}}
    )


async def test_forward_wss_routes_events_actions_and_reconnects(
    wss_contexts: tuple[ssl.SSLContext, ssl.SSLContext], monkeypatch: pytest.MonkeyPatch
) -> None:
    server_context, trusted_context = wss_contexts
    monkeypatch.setattr(connector, "_SSL_CONTEXT_VERIFIED", trusted_context)
    monkeypatch.setattr(onebot_ws, "_RECONNECT_INITIAL_SECONDS", 0.05)
    events: asyncio.Queue[RawGroupEvent] = asyncio.Queue()
    online: asyncio.Queue[int] = asyncio.Queue()
    pending: asyncio.Queue[web.WebSocketResponse] = asyncio.Queue()
    connections = 0

    async def handle(request: web.Request) -> web.WebSocketResponse:
        nonlocal connections
        assert request.headers.get("Authorization") == "Bearer fixture-napcat-token"
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        connections += 1
        await _receive_login_info(socket, 101)
        await socket.send_json(_message(101, connections))
        async for frame in socket:
            if frame.type == WSMsgType.TEXT:
                action = frame.json()
                if action["action"] == "get_status":
                    await socket.send_json(_status_receipt(action, True))
                elif action["params"]["message"][0]["data"]["text"] == "pending":
                    pending.put_nowait(socket)
                else:
                    assert action["action"] == "send_group_msg"
                    await socket.send_json(_receipt(action, 42))
        return socket

    async with _wss_server(handle, server_context) as url, asyncio.timeout(5):
        config = OneBotWSConfig(remote_url=url, access_token="fixture-napcat-token")
        gateway = OneBotWSGateway(config, events.put, expected_self_id=101)
        gateway.on_bot_online = online.put
        await gateway.start()
        try:
            await gateway.start()
            assert await online.get() == 101
            assert gateway.connected_self_ids == {101}
            assert (await events.get()).msg_id == "1"
            assert await gateway.send_group_msg(101, 300, "reply") == "42"

            send = asyncio.create_task(gateway.send_group_msg(101, 300, "pending"))
            await (await pending.get()).close()
            with pytest.raises(BotOfflineError):
                await send
            assert await online.get() == 101
            assert (await events.get()).msg_id == "2"
            assert gateway.connected_self_ids == {101}
            assert await gateway.send_group_msg(101, 300, "again") == "42"
            assert connections == 2
        finally:
            await gateway.stop()
        assert not gateway.connected_self_ids
        assert not gateway.pending_echoes


@pytest.mark.parametrize(
    ("failure", "event", "fields"),
    [
        ("token", "onebot_forward_handshake_failed", {"status": 401}),
        ("tls", "onebot_forward_connect_failed", {"error_type": "ClientConnectorCertificateError"}),
        ("redirect", "onebot_forward_handshake_failed", {"status": 302}),
        (
            "account",
            "onebot_forward_account_failed",
            {"reason": "Expected QQ 101, received QQ 102"},
        ),
    ],
)
async def test_forward_wss_rejects_failed_handshakes(
    failure: str,
    event: str,
    fields: dict[str, Any],
    wss_contexts: tuple[ssl.SSLContext, ssl.SSLContext],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server_context, trusted_context = wss_contexts
    if failure != "tls":
        monkeypatch.setattr(connector, "_SSL_CONTEXT_VERIFIED", trusted_context)

    async def handle(request: web.Request) -> web.WebSocketResponse:
        if failure == "token":
            raise web.HTTPUnauthorized()
        if failure == "redirect":
            raise web.HTTPFound("/redirected/")
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        await _receive_login_info(socket, 102)
        await socket.receive()
        return socket

    async with _wss_server(handle, server_context) as url, asyncio.timeout(5):
        config = OneBotWSConfig(remote_url=url, access_token="fixture-napcat-token")
        gateway = OneBotWSGateway(config, expected_self_id=101)
        with capture_logs() as logs:
            await gateway.start()
            try:
                while not (matches := [entry for entry in logs if entry["event"] == event]):
                    await asyncio.sleep(0.01)
                assert all(matches[0].get(key) == value for key, value in fields.items())
                assert not gateway.connected_self_ids
                assert "fixture-napcat-token" not in str(logs)
            finally:
                await gateway.stop()


async def test_authentication_with_header_and_query() -> None:
    async with _gateway(access_token="fake-test-token", path="/reverse") as (
        gateway,
        client,
        url,
    ):
        for headers in ({}, {"Authorization": "Bearer wrong-token"}):
            with pytest.raises(WSServerHandshakeError) as refused:
                await client.ws_connect(url, headers=headers)
            assert refused.value.status == 401

        async with (
            client.ws_connect(
                url, headers={"Authorization": "Bearer fake-test-token", "X-Self-ID": "101"}
            ),
            client.ws_connect(f"{url}?access_token=fake-test-token", headers={"X-Self-ID": "102"}),
        ):
            assert gateway.connected_self_ids == {101, 102}


async def test_two_bots_share_a_port_and_accept_array_and_cq_frames() -> None:
    events: asyncio.Queue[RawGroupEvent] = asyncio.Queue()
    async with (
        _gateway(events.put) as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer_a,
        client.ws_connect(url, headers={"X-Self-ID": "102"}) as peer_b,
    ):
        cq = "[CQ:reply,id=89] 回应"
        await peer_a.send_json(_message(101, 501, raw_message="hello"))
        await peer_b.send_json(_message(102, 502, message=cq))
        async with asyncio.timeout(1):
            by_bot = {event.self_id: event for event in [await events.get(), await events.get()]}

        assert gateway.connected_self_ids == {101, 102}
        assert by_bot[101] == RawGroupEvent(
            self_id=101,
            group_id=300,
            msg_id="501",
            sender_qq=201,
            sender_nickname="测试群友",
            sender_card="测试名片",
            segments=[MessageSegment(type="text", data={"text": "hello"})],
            raw_message="hello",
            timestamp=datetime.fromtimestamp(1_700_000_000, UTC),
        )
        assert by_bot[102].msg_id == "502"
        assert by_bot[102].raw_message == cq
        assert by_bot[102].segments == []


async def test_bot_online_callback_runs_after_each_connection_registers() -> None:
    online: asyncio.Queue[int] = asyncio.Queue()
    async with _gateway() as (gateway, client, url):
        gateway.on_bot_online = online.put
        async with client.ws_connect(url, headers={"X-Self-ID": "101"}) as first:
            request = await first.receive_json(timeout=1)
            assert online.empty()
            await first.send_json(_status_receipt(request, online=True))
            assert await asyncio.wait_for(online.get(), 1) == 101
            await first.send_json({"self_id": 101, "post_type": "meta_event"})
        async with client.ws_connect(url) as second:
            assert online.empty()
            await second.send_json({"self_id": 101, "post_type": "meta_event"})
            await second.send_json(
                _status_receipt(await second.receive_json(timeout=1), online=True)
            )
            assert await asyncio.wait_for(online.get(), 1) == 101


async def test_offline_qq_account_skips_startup_greeting() -> None:
    online: asyncio.Queue[int] = asyncio.Queue()
    with capture_logs() as logs:
        async with _gateway() as (gateway, client, url):
            gateway.on_bot_online = online.put
            async with client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer:
                await peer.send_json(
                    _status_receipt(await peer.receive_json(timeout=1), online=False)
                )
                with pytest.raises(TimeoutError):
                    await asyncio.wait_for(online.get(), timeout=0.05)
                assert gateway.connected_self_ids == {101}
    assert any(log["event"] == "onebot_qq_offline" and log["self_id"] == 101 for log in logs)


async def test_first_frame_registration_and_invalid_events_are_isolated() -> None:
    events: asyncio.Queue[RawGroupEvent] = asyncio.Queue()
    failed_callback = asyncio.Event()

    async def consume(event: RawGroupEvent) -> None:
        if event.msg_id == "506":
            failed_callback.set()
            raise RuntimeError("event handler failed")
        await events.put(event)

    async with _gateway(consume) as (gateway, client, url), client.ws_connect(url) as peer:
        assert gateway.connected_self_ids == set()
        await peer.send_str("{invalid")
        await peer.send_json(["not an object"])
        await peer.send_json({"post_type": "meta_event", "self_id": 101})
        await peer.send_json(_message(102, 503))
        await peer.send_json(_message(101, 504, message_type="private"))
        await peer.send_json(_message(101, 505, time="bad timestamp"))
        await peer.send_json(_message(101, 506))
        await peer.send_json(_message(101, 507))
        async with asyncio.timeout(1):
            await failed_callback.wait()
            assert (await events.get()).msg_id == "507"
        assert gateway.connected_self_ids == {101}
        assert events.empty()
        assert not peer.closed


async def test_concurrent_echoes_match_in_reverse_order_and_ignore_foreign_peer() -> None:
    events: asyncio.Queue[RawGroupEvent] = asyncio.Queue()
    async with (
        _gateway(events.put) as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer_a,
        client.ws_connect(url, headers={"X-Self-ID": "102"}) as peer_b,
        asyncio.TaskGroup() as tasks,
    ):
        direct = tasks.create_task(gateway.send_group_msg(101, 300, "direct"))
        reply = tasks.create_task(gateway.send_group_msg(101, 301, "quoted", "505"))
        requests = [await peer_a.receive_json(timeout=1), await peer_a.receive_json(timeout=1)]
        by_group = {request["params"]["group_id"]: request for request in requests}
        assert by_group[300]["echo"] != by_group[301]["echo"]
        assert by_group[300]["action"] == by_group[301]["action"] == "send_group_msg"
        assert by_group[300]["params"]["message"] == [{"type": "text", "data": {"text": "direct"}}]
        assert by_group[301]["params"]["message"] == [
            {"type": "reply", "data": {"id": "505"}},
            {"type": "text", "data": {"text": "quoted"}},
        ]

        await peer_b.send_json(_receipt(by_group[300], 999))
        await peer_b.send_json(_message(102, 509))
        assert (await asyncio.wait_for(events.get(), timeout=1)).self_id == 102
        assert not direct.done()

        await peer_a.send_json(_receipt(by_group[301], 702))
        assert await asyncio.wait_for(reply, timeout=1) == "702"
        assert not direct.done()
        await peer_a.send_json(_receipt(by_group[300], 701))
        assert await asyncio.wait_for(direct, timeout=1) == "701"
        assert not gateway.pending_echoes


@pytest.mark.parametrize("reconnect", [False, True])
async def test_disconnect_and_reconnect_fail_only_old_pending_echoes(reconnect: bool) -> None:
    async with (
        _gateway() as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as old_peer,
        asyncio.TaskGroup() as tasks,
    ):

        async def send_on_old_socket() -> None:
            with pytest.raises(BotOfflineError, match="disconnected"):
                await gateway.send_group_msg(101, 300, "old connection")

        async def verify_disconnected() -> None:
            await asyncio.wait_for(disconnected, timeout=1)
            assert not gateway.pending_echoes

        disconnected = tasks.create_task(send_on_old_socket())
        await old_peer.receive_json(timeout=1)
        if reconnect:
            async with client.ws_connect(url, headers={"X-Self-ID": "101"}) as replacement:
                assert (await old_peer.receive(timeout=1)).type == WSMsgType.CLOSE
                await verify_disconnected()
                assert gateway.connected_self_ids == {101}
                sent = tasks.create_task(gateway.send_group_msg(101, 300, "new connection"))
                await replacement.send_json(
                    _receipt(await replacement.receive_json(timeout=1), 703)
                )
                assert await asyncio.wait_for(sent, timeout=1) == "703"
        else:
            await old_peer.close()
            await verify_disconnected()
            assert not gateway.connected_self_ids
            with pytest.raises(BotOfflineError, match="offline"):
                await gateway.send_group_msg(101, 300, "offline")


async def test_timeout_and_cancellation_clean_pending_echoes() -> None:
    operations = []
    async with (
        _gateway(send_timeout_seconds=0.1) as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.TaskGroup() as tasks,
    ):

        async def send_without_receipt() -> None:
            with pytest.raises(OneBotSendError, match="Timed out"):
                await gateway.send_group_msg(101, 300, "timeout")

        with capture_operations(operations):
            set_operation_stage("dispatch")
            timed_out = tasks.create_task(send_without_receipt())
            await asyncio.wait_for(timed_out, timeout=1)
            await peer.receive_json(timeout=1)
            assert not gateway.pending_echoes

            cancelled = tasks.create_task(gateway.send_group_msg(101, 300, "cancelled"))
            await peer.receive_json(timeout=1)
            cancelled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled
            assert not gateway.pending_echoes

    timeout, cancelled_op = operations
    assert timeout["stage"] == "dispatch" and timeout["status"] == "error"
    assert timeout["error_type"] == "TimeoutError" and "ack" not in timeout["marks"]
    assert cancelled_op["status"] == "cancelled"


@pytest.mark.parametrize(
    ("response", "error", "reason"),
    [
        (
            {"status": "failed", "retcode": 1200, "wording": "发送被拒 fixture-token\nstack trace"},
            "rejected",
            "发送被拒 [REDACTED]",
        ),
        (
            {"status": "failed", "retcode": 1200, "wording": " ", "message": "发送失败"},
            "rejected",
            "发送失败",
        ),
        ({"status": "ok", "data": {}}, "without a message ID", None),
    ],
)
async def test_failed_or_invalid_receipts_clean_pending_echoes(
    response: dict[str, Any], error: str, reason: str | None
) -> None:
    operations = []
    with capture_logs() as logs, capture_operations(operations):
        async with (
            _gateway(access_token="fixture-token") as (gateway, client, url),
            client.ws_connect(
                url, headers={"X-Self-ID": "101", "Authorization": "Bearer fixture-token"}
            ) as peer,
            asyncio.TaskGroup() as tasks,
        ):

            async def send_bad_receipt() -> None:
                with pytest.raises(OneBotSendError, match=error):
                    await gateway.send_group_msg(101, 300, "bad receipt")

            send = tasks.create_task(send_bad_receipt())
            action = await peer.receive_json(timeout=1)
            await peer.send_json({**response, "echo": action["echo"]})
            await asyncio.wait_for(send, timeout=1)
            assert not gateway.pending_echoes

    [operation] = operations
    assert operation["status"] == "error" and "ack" in operation["marks"]
    assert "msg_id" not in operation
    if response["status"] == "ok":
        assert operation["error_type"] == "invalid_receipt"

    if reason is not None:
        (rejection,) = (log for log in logs if log["event"] == "onebot_send_rejected")
        assert rejection["action"] == "send_group_msg"
        assert rejection["group_id"] == 300
        assert rejection["retcode"] == 1200
        assert rejection["reason"] == reason


@pytest.mark.parametrize("online", [False, True])
async def test_napcat_send_rejection_reports_qq_status_and_kernel_error(online: bool) -> None:
    with capture_logs() as logs:
        async with (
            _gateway(access_token="fixture-token") as (gateway, client, url),
            client.ws_connect(
                url, headers={"X-Self-ID": "101", "Authorization": "Bearer fixture-token"}
            ) as peer,
            asyncio.TaskGroup() as tasks,
        ):

            async def attempt_send() -> None:
                with pytest.raises(OneBotSendError) as rejected:
                    await gateway.send_group_msg(101, 300, "hello")
                assert type(rejected.value) is (OneBotSendError if online else BotOfflineError)

            sending = tasks.create_task(attempt_send())
            request = await peer.receive_json(timeout=1)
            assert request["action"] == "send_group_msg"
            await peer.send_json({**_NAPCAT_SEND_FAILURE, "echo": request["echo"]})
            await peer.send_json(_status_receipt(await peer.receive_json(timeout=1), online))
            await asyncio.wait_for(sending, timeout=1)
            assert not gateway.pending_echoes

    (rejection,) = (log for log in logs if log["event"] == "onebot_send_rejected")
    assert rejection["qq_online"] is online
    assert rejection["qq_result"] == -1
    assert rejection["qq_error"] == "网络连接异常 [REDACTED]"
    assert ("hint" in rejection) is not online


@pytest.mark.parametrize(("caption", "reply_to"), [("", None), ("旧建筑的画", "505")])
async def test_workspace_image_sends_segments_and_accepts_receipt(
    tmp_path: Path, caption: str, reply_to: str | None
) -> None:
    workspace = tmp_path / "workspace"
    folder = workspace / "artworks"
    folder.mkdir(parents=True)
    image = folder / "画作.PNG"
    image.write_bytes(base64.b64decode(_PNG_BASE64))
    operations = []

    async with (
        _gateway() as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.TaskGroup() as tasks,
    ):
        with capture_operations(operations):
            set_operation_stage("dispatch")
            sent = tasks.create_task(
                gateway.send_group_image(
                    101,
                    300,
                    image,
                    workspace_root=workspace,
                    caption=caption,
                    reply_to_msg_id=reply_to,
                )
            )
        request = await peer.receive_json(timeout=1)
        segments = [{"type": "image", "data": {"file": f"base64://{_PNG_BASE64}"}}]
        if reply_to:
            segments.insert(0, {"type": "reply", "data": {"id": reply_to}})
        if caption:
            segments.append({"type": "text", "data": {"text": caption}})
        assert request["action"] == "send_group_msg"
        assert request["params"] == {"group_id": 300, "message": segments}
        await peer.send_json(_receipt(request, 705))
        assert await asyncio.wait_for(sent, timeout=1) == "705"
        assert not gateway.pending_echoes

    [operation] = operations
    assert operation["status"] == "ok" and operation["msg_id"] == "705"
    assert operation["group_message"] == {
        "group_id": "300",
        "segments": [segment["type"] for segment in segments],
        "preview": caption,
        "reply_to_msg_id": reply_to,
    }
    assert {"request_dispatched", "request_sent", "ack", "finished"} == operation["marks"].keys()
    assert _PNG_BASE64 not in repr(operation)


async def test_workspace_image_rejects_outside_paths_and_symlinks(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    folder = workspace / "artworks"
    folder.mkdir(parents=True)
    valid = folder / "inside.png"
    outside = tmp_path / "outside.png"
    for image in (valid, outside):
        image.write_bytes(base64.b64decode(_PNG_BASE64))
    inside_link = folder / "inside_link.png"
    outside_link = folder / "outside_link.png"
    inside_link.symlink_to(valid)
    outside_link.symlink_to(outside)
    gateway = OneBotWSGateway(OneBotWSConfig())

    for path in (outside, folder / ".." / "artworks" / "inside.png", inside_link, outside_link):
        with pytest.raises(OneBotSendError, match="inside the workspace"):
            await gateway.send_group_image(101, 300, path, workspace_root=workspace)
        assert not gateway.pending_echoes


@pytest.mark.parametrize(
    ("filename", "content", "error"),
    [
        ("note.txt", b"text", "Unsupported workspace image type"),
        ("fake.png", b"text", "Invalid workspace image content"),
        ("empty.png", b"", "Workspace image size"),
        ("large.png", None, "Workspace image size"),
    ],
)
async def test_workspace_image_rejects_invalid_content(
    tmp_path: Path, filename: str, content: bytes | None, error: str
) -> None:
    image = tmp_path / filename
    if content is None:
        with image.open("wb") as file:
            file.truncate(5 * 1024 * 1024 + 1)
    else:
        image.write_bytes(content)
    gateway = OneBotWSGateway(OneBotWSConfig())

    with pytest.raises(OneBotSendError, match=error):
        await gateway.send_group_image(101, 300, image, workspace_root=tmp_path)
    assert not gateway.pending_echoes


@pytest.mark.parametrize("set_like", [True, False])
async def test_emoji_like_sends_action_and_accepts_receipt(set_like: bool) -> None:
    async with (
        _gateway() as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.TaskGroup() as tasks,
    ):
        reaction = tasks.create_task(
            gateway.set_msg_emoji_like(101, " 505 ", "76", set_like=set_like)
        )
        request = await peer.receive_json(timeout=1)
        assert request == {
            "action": "set_msg_emoji_like",
            "params": {"message_id": "505", "emoji_id": "76", "set": set_like},
            "echo": request["echo"],
        }
        assert request["echo"] in gateway.pending_echoes
        await peer.send_json({"status": "ok", "echo": request["echo"]})
        assert await asyncio.wait_for(reaction, timeout=1) is None
        assert not gateway.pending_echoes


async def test_emoji_like_notice_delivers_valid_likes_and_preserves_signed_ids() -> None:
    notices: asyncio.Queue[EmojiLikeNoticeEvent] = asyncio.Queue()
    async with _gateway() as (gateway, client, url):
        gateway.on_emoji_like_notice = notices.put
        async with client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer:
            event = {
                "self_id": 101,
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "group_id": 300,
                "user_id": 201,
                "message_id": -1024,
                "is_add": True,
                "likes": [
                    {"emoji_id": "76", "count": 1},
                    {},
                    {"emoji_id": 128514, "emoji_type": 2},
                ],
            }
            await peer.send_json({**event, "is_add": "false"})
            await peer.send_json(event)
            first = await asyncio.wait_for(notices.get(), timeout=1)
            second = await asyncio.wait_for(notices.get(), timeout=1)
            assert (first.self_id, first.group_id, first.message_id, first.user_qq) == (
                101,
                300,
                "-1024",
                201,
            )
            assert first.is_add and first.emoji_id == "76" and first.emoji_type is None
            assert second.is_add and second.emoji_id == "128514" and second.emoji_type == "2"
            await peer.send_json({**event, "is_add": False, "likes": [{"emoji_id": "76"}]})
            removed = await asyncio.wait_for(notices.get(), timeout=1)
            assert not removed.is_add and removed.emoji_id == "76"
            assert notices.empty()


async def test_typed_emoji_like_treats_false_action_result_as_failure() -> None:
    async with (
        _gateway() as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.TaskGroup() as tasks,
    ):

        async def react() -> None:
            with pytest.raises(OneBotSendError, match="rejected"):
                await gateway.set_msg_emoji_like(101, "-505", "128514", emoji_type="2")

        reaction = tasks.create_task(react())
        request = await peer.receive_json(timeout=1)
        assert request["params"] == {
            "message_id": "-505",
            "emoji_id": "128514",
            "emoji_type": "2",
            "set": True,
        }
        await peer.send_json({"status": "ok", "echo": request["echo"], "data": {"result": False}})
        await asyncio.wait_for(reaction, timeout=1)
        assert not gateway.pending_echoes


@pytest.mark.parametrize(
    ("message_id", "emoji_id", "field"),
    [
        ("", "76", "message_id"),
        ("  ", "76", "message_id"),
        ("505", " ", "emoji_id"),
        (505, "76", "message_id"),
        ("505", 76, "emoji_id"),
    ],
)
async def test_emoji_like_validates_ids(message_id: Any, emoji_id: Any, field: str) -> None:
    gateway = OneBotWSGateway(OneBotWSConfig())
    with pytest.raises(ValueError, match=field):
        await gateway.set_msg_emoji_like(101, message_id, emoji_id)
    assert not gateway.pending_echoes


async def test_emoji_like_bot_offline() -> None:
    gateway = OneBotWSGateway(OneBotWSConfig())
    with pytest.raises(BotOfflineError, match="offline"):
        await gateway.set_msg_emoji_like(101, "505", "76")
    assert not gateway.pending_echoes


@pytest.mark.parametrize(
    ("outcome", "error", "message"),
    [
        ("rejected", OneBotSendError, "rejected"),
        ("timeout", OneBotSendError, "Timed out"),
        ("disconnect", BotOfflineError, "disconnected"),
    ],
)
async def test_emoji_like_cleans_pending_on_failure(
    outcome: str, error: type[OneBotSendError], message: str
) -> None:
    async with (
        _gateway(send_timeout_seconds=0.1) as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        asyncio.TaskGroup() as tasks,
    ):

        async def send_reaction() -> None:
            with pytest.raises(error, match=message):
                await gateway.set_msg_emoji_like(101, "505", "76")

        reaction = tasks.create_task(send_reaction())
        request = await peer.receive_json(timeout=1)
        if outcome == "rejected":
            await peer.send_json({"status": "failed", "echo": request["echo"]})
        elif outcome == "disconnect":
            await peer.close()
        await asyncio.wait_for(reaction, timeout=1)
        assert not gateway.pending_echoes


async def test_stop_cleans_connections_and_waits_for_cancellation() -> None:
    started = asyncio.Event()
    finished = asyncio.Event()

    async def consume(_event: RawGroupEvent) -> None:
        started.set()
        try:
            await asyncio.Future()
        finally:
            finished.set()

    async with (
        _gateway(consume) as (gateway, client, url),
        client.ws_connect(url, headers={"X-Self-ID": "101"}) as peer,
        client.ws_connect(url) as unregistered_peer,
        asyncio.TaskGroup() as tasks,
    ):
        await peer.send_json(_message(101, 511))
        await asyncio.wait_for(started.wait(), timeout=1)
        stop = tasks.create_task(gateway.stop())
        assert (await peer.receive(timeout=1)).type == WSMsgType.CLOSE
        assert (await unregistered_peer.receive(timeout=1)).type == WSMsgType.CLOSE
        await asyncio.wait_for(stop, timeout=1)
        assert finished.is_set()
        assert not gateway.connected_self_ids
        assert not gateway.pending_echoes
