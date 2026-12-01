import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from urllib.parse import parse_qs, urlsplit

import pytest
from aiohttp import ClientSession
from structlog.testing import capture_logs

from kairos import main as entry_point
from kairos.admin import server as admin_module
from kairos.admin.server import AdminServer
from kairos.config import AdminUIConfig, OneBotWSConfig, load_bot_profile, load_global_config
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.main import MultiBotManager
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

_MASTER = "fixture-admin-master-token"
_MASTER_HEADER = {"Authorization": f"Bearer {_MASTER}"}


@pytest.fixture
async def admin_server(config_tree: Path) -> AsyncIterator[AdminServer]:
    manager = Mock(spec=MultiBotManager, runtimes={})
    server = AdminServer(
        AdminUIConfig(enabled=True, port=0, access_token=_MASTER),
        manager,
        OneBotWSGateway(OneBotWSConfig(port=0)),
        LogRingBuffer(),
        PipelineTraceStore(),
        reload_profiles=AsyncMock(),
        request_restart=Mock(),
        config_path=config_tree,
    )
    await server.start()
    try:
        yield server
    finally:
        await server.stop()


def _launch_ticket(server: AdminServer) -> tuple[str, str]:
    link = server.issue_local_login_url()
    assert link is not None
    assert _MASTER not in link
    url = urlsplit(link)
    assert url.path == "/" and not url.query
    return f"{url.scheme}://{url.netloc}", parse_qs(url.fragment)["login"][0]


async def _exchange(client: ClientSession, origin: str, ticket: str) -> tuple[int, str]:
    async with client.post(
        f"{origin}/api/auth/local", headers={"Origin": origin}, json={"ticket": ticket}
    ) as response:
        assert response.headers["Cache-Control"] == "no-store"
        token = (await response.json())["access_token"] if response.status == 200 else ""
        return response.status, token


async def test_ticket_can_be_redeemed_once_without_changing_master_authentication(
    admin_server: AdminServer,
) -> None:
    origin, ticket = _launch_ticket(admin_server)
    async with ClientSession() as client:
        async with client.get(f"{origin}/api/status") as response:
            assert response.status == 401
        async with client.get(
            f"{origin}/api/config/yaml", headers={"Authorization": f"Bearer {ticket}"}
        ) as response:
            assert response.status == 401
        assert await _exchange(client, origin, _MASTER) == (401, "")
        responses = await asyncio.gather(
            _exchange(client, origin, ticket), _exchange(client, origin, ticket)
        )
        assert sorted(status for status, _ in responses) == [200, 401]
        credential = next(token for status, token in responses if status == 200)
        assert credential not in ("", ticket, _MASTER)
        session_header = {"Authorization": f"Bearer {credential}"}
        for headers in (session_header, _MASTER_HEADER):
            async with client.get(f"{origin}/api/status", headers=headers) as response:
                assert response.status == 200
            async with client.get(f"{origin}/api/config/yaml", headers=headers) as response:
                assert response.status == 200


async def test_local_auth_exchange_rejects_other_origins_hosts_and_content_types(
    admin_server: AdminServer,
) -> None:
    origin, ticket = _launch_ticket(admin_server)
    endpoint = f"{origin}/api/auth/local"
    async with ClientSession() as client:
        for headers in (
            {},
            {"Origin": "http://different-origin.invalid"},
            {"Origin": origin, "Host": "different-host.invalid"},
        ):
            async with client.post(endpoint, headers=headers, json={"ticket": ticket}) as response:
                assert response.status == 403
        async with client.post(endpoint, headers={"Origin": origin}, data=ticket) as response:
            assert response.status == 415
        async with client.post(endpoint, headers={"Origin": origin}, json={}) as response:
            assert response.status == 400
        assert (await _exchange(client, origin, ticket))[0] == 200


async def test_ticket_and_session_expire_on_separate_deadlines(
    admin_server: AdminServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 100.0

    def clock() -> float:
        return now

    monkeypatch.setattr(admin_module, "monotonic", clock)
    origin, expired = _launch_ticket(admin_server)
    now += 120
    async with ClientSession() as client:
        assert await _exchange(client, origin, expired) == (401, "")
        _, valid = _launch_ticket(admin_server)
        now += 119
        status, credential = await _exchange(client, origin, valid)
        assert status == 200
        headers = {"Authorization": f"Bearer {credential}"}
        now += 8 * 60 * 60 - 1
        async with client.get(f"{origin}/api/status", headers=headers) as response:
            assert response.status == 200
        now += 1
        async with client.get(f"{origin}/api/status", headers=headers) as response:
            assert response.status == 401
        async with client.get(f"{origin}/api/status", headers=_MASTER_HEADER) as response:
            assert response.status == 200


async def test_yaml_restriction_remains_when_admin_master_token_is_unset(
    admin_server: AdminServer,
) -> None:
    admin_server.config.access_token = None
    origin = f"http://127.0.0.1:{admin_server.port}"
    assert admin_server.issue_local_login_url() is None
    async with ClientSession() as client:
        async with client.get(f"{origin}/api/status") as response:
            assert response.status == 200
        assert await _exchange(client, origin, "nothing-issued") == (401, "")
        async with client.get(f"{origin}/api/config/yaml", headers=_MASTER_HEADER) as response:
            assert response.status == 403


@pytest.mark.parametrize("interactive", [False, True])
async def test_service_start_keeps_credentials_out_of_ready_logs(
    config_tree: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    interactive: bool,
) -> None:
    config = load_global_config(config_tree)
    config.onebot_ws.port = 0
    config.admin_ui = AdminUIConfig(enabled=True, port=0, access_token=_MASTER)
    monkeypatch.setattr(
        entry_point, "PgStore", Mock(return_value=Mock(connect=AsyncMock(), close=AsyncMock()))
    )
    started: asyncio.Queue[AdminServer] = asyncio.Queue()
    start = AdminServer.start

    async def capture_server(server: AdminServer) -> None:
        await start(server)
        started.put_nowait(server)

    monkeypatch.setattr(AdminServer, "start", capture_server)
    controller = entry_point.RestartController()
    logs = LogRingBuffer()
    with capture_logs(processors=[logs.processor]) as events:
        service = asyncio.create_task(
            entry_point.run(
                config,
                [load_bot_profile(config)],
                restart_controller=controller,
                log_buffer=logs,
                config_path=config_tree,
                show_admin_login=interactive,
            )
        )
        try:
            server = await asyncio.wait_for(started.get(), timeout=3)
            origin = f"http://127.0.0.1:{server.port}"
            [ready] = [event for event in events if event["event"] == "kairos_admin_ready"]
            assert ready["url"] == origin + "/"
            [stored] = logs.recent(query="kairos_admin_ready")
            assert stored["fields"]["url"] == origin + "/"

            output = capsys.readouterr().out
            assert _MASTER not in output
            if interactive:
                [line] = output.splitlines()
                link = line.rsplit(" ", 1)[-1]
                parsed = urlsplit(link)
                assert parsed.geturl().startswith(origin + "/#login=") and not parsed.query
                ticket = parse_qs(parsed.fragment)["login"][0]
                async with ClientSession() as client:
                    status, session = await _exchange(client, origin, ticket)
                assert status == 200
                assert all(
                    secret not in json.dumps(entries)
                    for entries in (events, logs.recent())
                    for secret in (_MASTER, ticket, session)
                )
            else:
                assert output == ""
                async with ClientSession() as client:
                    assert await _exchange(client, origin, "nothing-issued") == (401, "")
        finally:
            controller.stop.set()
            await asyncio.wait_for(service, timeout=3)


@pytest.mark.parametrize("tty", [False, True])
def test_cli_requests_startup_link_only_on_stdout_tty(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch, tty: bool
) -> None:
    run = AsyncMock()
    monkeypatch.setattr(entry_point, "run", run)
    monkeypatch.setattr(entry_point, "_configure_logging", Mock())
    monkeypatch.setattr(entry_point.sys.stdout, "isatty", lambda: tty)

    assert entry_point.main(["--config", str(config_tree)]) == 0
    assert run.await_args.kwargs["show_admin_login"] is tty
