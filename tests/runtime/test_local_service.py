import asyncio
import signal
from contextlib import AsyncExitStack
from unittest.mock import AsyncMock

import httpx
import pytest

from kairos.config import ManagedLocalServiceConfig
from kairos.runtime import local_service
from kairos.runtime.local_service import ManagedLocalService


class Process:
    pid = 123

    def __init__(self) -> None:
        self.returncode: int | None = None
        self.exited = asyncio.Event()

    def exit(self, code: int) -> None:
        self.returncode = code
        self.exited.set()

    async def wait(self) -> int:
        await self.exited.wait()
        assert self.returncode is not None
        return self.returncode


@pytest.fixture
async def service_case(monkeypatch):
    async with AsyncExitStack() as resources:

        def make(*, healthy=True, external=False, exits_early=False, **settings):
            processes = []
            signals = []

            def spawn(*_args, **_kwargs):
                process = Process()
                if exits_early:
                    process.exit(2)
                processes.append(process)
                return process

            factory = AsyncMock(side_effect=spawn)

            def kill_group(pid, sig):
                process = processes[-1]
                assert pid == process.pid
                signals.append(sig)
                process.exit(-sig)

            def health(request):
                assert request.url.path == "/health"
                running = processes and processes[-1].returncode is None
                return httpx.Response(200 if external or (running and healthy) else 503)

            monkeypatch.setattr(local_service.os, "killpg", kill_group)
            config = ManagedLocalServiceConfig(
                enabled=True,
                command=["llama-server", "--embedding"],
                cwd="/model-directory",
                health_url="http://127.0.0.1:1234/health",
                **settings,
            )
            http = httpx.AsyncClient(transport=httpx.MockTransport(health), trust_env=False)
            resources.push_async_callback(http.aclose)
            service = ManagedLocalService(
                "embedding", config, http_client=http, process_factory=factory
            )
            resources.push_async_callback(service.aclose)
            return service, factory, processes, signals, http

        yield make


async def test_concurrent_uses_start_once_and_restart_after_idle(service_case) -> None:
    service, factory, processes, signals, _ = service_case(idle_shutdown_seconds=0.02)
    assert not factory.called
    both_active = asyncio.Event()
    entered = 0

    async def request() -> None:
        nonlocal entered
        async with service.use():
            entered += 1
            if entered == 2:
                both_active.set()
            await both_active.wait()
            assert not signals

    await asyncio.wait_for(asyncio.gather(request(), request()), timeout=1)
    # Reacquiring a warm service cancels the first idle timer.
    async with service.use():
        await asyncio.sleep(0.04)
        assert processes[0].returncode is None
    factory.assert_awaited_once_with(
        "llama-server",
        "--embedding",
        cwd="/model-directory",
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )
    await asyncio.wait_for(processes[0].exited.wait(), timeout=1)
    assert signals == [signal.SIGTERM]
    async with service.use():
        assert len(processes) == 2


async def test_external_service_is_reused_and_left_running(service_case) -> None:
    service, factory, _, signals, http = service_case(external=True, idle_shutdown_seconds=0.01)
    async with service.use():
        pass
    await service.aclose()
    await service.aclose()
    factory.assert_not_awaited()
    assert not signals and not http.is_closed
    with pytest.raises(RuntimeError, match="closed"):
        async with service.use():
            pytest.fail("A closed manager cannot be used")


@pytest.mark.parametrize("startup_failure", ["timeout", "early_exit", "spawn", "probe"])
async def test_startup_failures_release_the_lease_and_clean_up(
    service_case, monkeypatch, startup_failure
) -> None:
    service, factory, processes, signals, _ = service_case(
        healthy=False, exits_early=startup_failure == "early_exit", startup_timeout_seconds=0.05
    )
    if startup_failure == "spawn":
        factory.side_effect = FileNotFoundError
    elif startup_failure == "probe":
        monkeypatch.setattr(service, "_healthy", AsyncMock(side_effect=[False, ValueError()]))
    with pytest.raises(
        RuntimeError, match="startup timed out|exited during startup|failed to start"
    ):
        async with service.use():
            pytest.fail("Unhealthy service was leased")
    await asyncio.wait_for(service.stop(), timeout=1)
    assert all(process.returncode is not None for process in processes)
    assert signals == ([signal.SIGTERM] if startup_failure in {"timeout", "probe"} else [])


async def test_close_waits_for_request_and_escalates_after_grace_period(
    service_case, monkeypatch
) -> None:
    service, _, processes, signals, _ = service_case(
        idle_shutdown_seconds=0, shutdown_grace_seconds=0.02
    )

    def kill_group(_pid, sig):
        signals.append(sig)
        if sig == signal.SIGKILL:
            processes[0].exit(-sig)

    monkeypatch.setattr(local_service.os, "killpg", kill_group)
    async with service.use():
        closing = asyncio.create_task(service.aclose())
        await asyncio.sleep(0.04)
        assert not signals
    await asyncio.wait_for(closing, timeout=1)
    assert signals == [signal.SIGTERM, signal.SIGKILL]
    assert processes[0].returncode == -signal.SIGKILL


async def test_cancellation_during_spawn_still_reaps_child(service_case) -> None:
    service, factory, processes, signals, _ = service_case()
    spawning, continue_spawn = asyncio.Event(), asyncio.Event()
    spawn = factory.side_effect

    async def delayed_spawn(*args, **kwargs):
        spawning.set()
        await continue_spawn.wait()
        return spawn(*args, **kwargs)

    factory.side_effect = delayed_spawn

    async def request():
        async with service.use():
            pytest.fail("Startup should have been cancelled")

    task = asyncio.create_task(request())
    await asyncio.wait_for(spawning.wait(), timeout=1)
    task.cancel()
    continue_spawn.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(processes) == 1 and signals == [signal.SIGTERM]


async def test_close_releases_owned_health_client() -> None:
    service = ManagedLocalService("embedding", ManagedLocalServiceConfig())
    assert not service._client.trust_env
    await service.aclose()
    await service.aclose()
    assert service._client.is_closed
