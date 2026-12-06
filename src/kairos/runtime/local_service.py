"""Start local inference servers on demand and stop them after the last use."""

import asyncio
import os
import signal
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress

import httpx

from kairos.config import ManagedLocalServiceConfig


class ManagedLocalService:
    def __init__(
        self,
        name: str,
        config: ManagedLocalServiceConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        process_factory: Callable[..., Awaitable[asyncio.subprocess.Process]] | None = None,
    ) -> None:
        if http_client is not None and http_client.trust_env:
            raise ValueError("The health check HTTP client must disable environment proxies")
        self._name = name
        self._config = config.model_copy(deep=True)
        self._client = (
            http_client if http_client is not None else httpx.AsyncClient(trust_env=False)
        )
        self._owns_client = http_client is None
        self._process_factory = process_factory or asyncio.create_subprocess_exec
        self._condition = asyncio.Condition()
        self._process: asyncio.subprocess.Process | None = None
        self._active_uses = 0
        self._idle_task: asyncio.Task[None] | None = None
        self._close_task: asyncio.Task[None] | None = None

    @asynccontextmanager
    async def use(self) -> AsyncIterator[None]:
        async with self._condition:
            if self._close_task is not None:
                raise RuntimeError(f"{self._name} is closed")
            self._cancel_idle()
            self._active_uses += 1
            try:
                if self._active_uses == 1:
                    await self._ensure_running()
            except BaseException:
                self._release_use()
                raise
        try:
            yield
        finally:
            async with self._condition:
                self._release_use()

    def _release_use(self) -> None:
        self._active_uses -= 1
        if self._active_uses == 0:
            self._condition.notify_all()
            if (
                self._process is not None
                and self._config.idle_shutdown_seconds > 0
                and self._close_task is None
            ):
                self._idle_task = asyncio.create_task(self._stop_after_idle())

    def _cancel_idle(self) -> None:
        if self._idle_task is not None:
            self._idle_task.cancel()
            self._idle_task = None

    async def _stop_after_idle(self) -> None:
        await asyncio.sleep(self._config.idle_shutdown_seconds)
        async with self._condition:
            self._idle_task = None
            if self._active_uses == 0:
                await self._stop_process()

    async def _healthy(self) -> bool:
        try:
            async with self._client.stream(
                "GET", self._config.health_url, follow_redirects=False, timeout=1.0
            ) as response:
                return response.status_code == 200
        except httpx.HTTPError:
            return False

    async def _ensure_running(self) -> None:
        if self._process is not None and self._process.returncode is None:
            return
        self._process = None
        config = self._config
        ready = False
        try:
            async with asyncio.timeout(config.startup_timeout_seconds):
                if await self._healthy():
                    return
                spawn = asyncio.ensure_future(
                    self._process_factory(
                        *config.command,
                        cwd=config.cwd or None,
                        stdin=asyncio.subprocess.DEVNULL,
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.DEVNULL,
                        start_new_session=True,
                    )
                )
                try:
                    self._process = await asyncio.shield(spawn)
                except asyncio.CancelledError:
                    # Keep the process handle if startup is cancelled while the child is spawning.
                    self._process = await spawn
                    raise
                while self._process.returncode is None:
                    ready = await self._healthy() and self._process.returncode is None
                    if ready:
                        return
                    await asyncio.sleep(0.1)
                raise RuntimeError(
                    f"{self._name} exited during startup ({self._process.returncode})"
                )
        except TimeoutError as exc:
            raise RuntimeError(f"{self._name} startup timed out") from exc
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(f"{self._name} failed to start ({type(exc).__name__})") from exc
        finally:
            if not ready:
                await self._stop_process()

    @staticmethod
    def _signal_process(process: asyncio.subprocess.Process, sig: signal.Signals) -> None:
        try:
            os.killpg(process.pid, sig)
        except (AttributeError, OSError):
            with suppress(ProcessLookupError):
                if sig == signal.SIGTERM:
                    process.terminate()
                else:
                    process.kill()

    async def _stop_process(self) -> None:
        process = self._process
        if process is None:
            return
        if process.returncode is None:
            self._signal_process(process, signal.SIGTERM)
            try:
                await asyncio.wait_for(process.wait(), self._config.shutdown_grace_seconds)
            except TimeoutError:
                pass
            finally:
                if process.returncode is None:
                    self._signal_process(process, signal.SIGKILL)
                    await process.wait()
        self._process = None

    async def stop(self) -> None:
        """Stop the owned process after all callers release it. A later use can restart it."""
        async with self._condition:
            await self._condition.wait_for(lambda: self._active_uses == 0)
            self._cancel_idle()
            await self._stop_process()

    async def _close(self) -> None:
        try:
            await self.stop()
        finally:
            if self._owns_client:
                await self._client.aclose()

    async def aclose(self) -> None:
        """Stop the owned process and close the owned health check client."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close())
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await self._close_task
            raise
