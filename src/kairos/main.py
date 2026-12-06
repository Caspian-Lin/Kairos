"""Compose the shared Kairos infrastructure and serve configured bots."""

import argparse
import asyncio
import logging
import os
import signal
import sys
from collections.abc import AsyncIterator, Callable, Coroutine, Iterable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import structlog

from kairos.activities.image_gen import AsyncImageGenActivity, OpenAICompatibleImageGen
from kairos.activities.sticker_curator import StickerCurator
from kairos.activities.twitter_rss import TwitterRssActivity
from kairos.admin.server import AdminServer
from kairos.config import (
    BotProfile,
    GlobalConfig,
    LoggingConfig,
    ManagedLocalServiceConfig,
    load_bot_profile,
    load_global_config,
)
from kairos.gateway.onebot_ws import OneBotWSGateway
from kairos.harness.compactor import DefaultContextCompactor
from kairos.harness.emoji_catalog import EmojiCatalogManager
from kairos.harness.gate import ModelGate
from kairos.harness.tool_registry import ToolRegistry
from kairos.harness.tool_sandbox import EphemeralToolSandbox, make_default_tool_sandbox
from kairos.llm.router import LLMRouter
from kairos.llm.vision import supports_vision
from kairos.media import MediaIntakeService
from kairos.memory import pg_store
from kairos.memory.async_worker import AsyncMemoryWorker
from kairos.memory.embedding import build_embedding_client
from kairos.memory.pg_store import PgStore
from kairos.memory.provider import PgMemoryProvider
from kairos.models import (
    AsyncToolName,
    ChatMessage,
    ContextOperationResult,
    EmojiLikeNoticeEvent,
    LLMResult,
    NormalizedMessage,
    RawGroupEvent,
    WarmMemory,
)
from kairos.protocols import (
    ActivityPlugin,
    EmbeddingClient,
    InspirationStore,
    LLMClient,
    MemoryProvider,
    MemoryStore,
    MessageStore,
    OneBotSender,
    SummaryStore,
    ToolRegistryProtocol,
    ToolSandboxProtocol,
)
from kairos.runtime.bot_instance import BotRuntime
from kairos.runtime.local_service import ManagedLocalService
from kairos.sandbox.workspace import BotWorkspaceSandbox
from kairos.subagent.draw_agent import (
    GPU_DRAW_SLOT,
    MAX_DRAW_IMAGE_BYTES,
    DrawSubAgent,
    SdCppServerBackend,
)
from kairos.subagent.manager import AsyncToolManager
from kairos.subagent.types import SubAgentRunner
from kairos.subagent.web_agent import TavilySearchProvider, WebSubAgent
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

_log = structlog.get_logger(__name__)


def _managed_local_service(
    services: dict[str, ManagedLocalService], name: str, config: ManagedLocalServiceConfig
) -> ManagedLocalService:
    # Bots sharing an endpoint must share the active-use count as well.
    if (service := services.get(config.health_url)) is None:
        service = services[config.health_url] = ManagedLocalService(name, config)
    return service


async def _finish_context_change(
    operation: Coroutine[Any, Any, ContextOperationResult],
) -> ContextOperationResult:
    # A disconnected Admin client must not leave a committed watermark unapplied in memory.
    task = asyncio.create_task(operation)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class _WorkerLLM(LLMClient):
    def __init__(self, clients: Mapping[str, LLMClient]) -> None:
        self._clients = clients

    async def chat_completion(
        self,
        model_key: str,
        messages: list[ChatMessage],
        *,
        session_id: str | None = None,
        **overrides: Any,
    ) -> LLMResult:
        # Summary and memory jobs identify their bot in the leading bot_id:... session prefix.
        bot_id = (session_id or "").split(":", 1)[0]
        return await self._clients[bot_id].chat_completion(
            model_key, messages, session_id=session_id, **overrides
        )


class _BotMemoryProviders(MemoryProvider):
    def __init__(self, providers: Mapping[str, MemoryProvider]) -> None:
        self._providers = providers

    async def recall(
        self,
        bot_id: str,
        group_id: int,
        active_user_qqs: Sequence[int],
        recent_messages: Sequence[NormalizedMessage],
    ) -> WarmMemory:
        provider = self._providers.get(bot_id)
        if provider is None:
            return WarmMemory()
        return await provider.recall(bot_id, group_id, active_user_qqs, recent_messages)


class MultiBotManager:
    def __init__(
        self,
        profiles: Sequence[BotProfile],
        store: MessageStore,
        llm_client: LLMClient,
        sender: OneBotSender,
        audit_logger: AuditLogger,
        *,
        bot_llm_clients: Mapping[str, LLMClient] | None = None,
        summary_store: SummaryStore | None = None,
        memory_store: MemoryStore | None = None,
        adaptive_store: PgStore | None = None,
        tool_registry: ToolRegistryProtocol | None = None,
        trace_store: PipelineTraceStore | None = None,
        tool_sandbox: ToolSandboxProtocol | None = None,
        tool_secrets: Callable[[], Iterable[str]] | None = None,
        inspiration_store: InspirationStore | None = None,
        activity_http_client: httpx.AsyncClient | None = None,
        slow_llm_clients: Mapping[str, LLMClient] | None = None,
        media_http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._store = store
        self._llm_client = llm_client
        self._sender = sender
        self._audit_logger = audit_logger
        self._summary_store = summary_store
        self._memory_store = memory_store
        self._adaptive_store = (
            adaptive_store
            if adaptive_store is not None
            else (memory_store if isinstance(memory_store, pg_store.PgStore) else None)
        )
        self._inspiration_store = inspiration_store
        self._activity_http_client = activity_http_client
        self._draw_http_client: httpx.AsyncClient | None = None
        self._media_http_client = media_http_client or activity_http_client
        if tool_registry is None:
            registry = ToolRegistry()
            self.tool_registry: ToolRegistryProtocol = registry
            self._tool_sandbox = tool_sandbox or make_default_tool_sandbox(
                registry, secrets=tool_secrets
            )
        else:
            self.tool_registry = tool_registry
            self._tool_sandbox = tool_sandbox or EphemeralToolSandbox(
                tool_registry, secrets=tool_secrets
            )
        self.trace_store = trace_store
        self._reload_lock = asyncio.Lock()
        self._available = asyncio.Event()
        self._available.set()
        self._context_idle = asyncio.Event()
        self._context_idle.set()
        self._context_operations = 0
        self._closing = False
        self._embedding_clients: dict[str, EmbeddingClient] = {}
        self._local_services: dict[str, ManagedLocalService] = {}
        self.runtimes, self.memory_worker = self._build_runtimes(
            profiles,
            bot_llm_clients or {},
            slow_llm_clients or {},
            self._embedding_clients,
            self._local_services,
        )

    def _build_runtimes(
        self,
        profiles: Sequence[BotProfile],
        bot_llm_clients: Mapping[str, LLMClient],
        slow_llm_clients: Mapping[str, LLMClient],
        embedding_clients: dict[str, EmbeddingClient],
        local_services: dict[str, ManagedLocalService],
    ) -> tuple[dict[int, BotRuntime], AsyncMemoryWorker | None]:
        if not 1 <= len(profiles) <= 3:
            raise ValueError("Kairos requires between 1 and 3 active bot profiles.")
        hosted_bot_ids = {profile.self_id for profile in profiles}
        if len(hosted_bot_ids) != len(profiles) or len({p.bot_id for p in profiles}) != len(
            profiles
        ):
            raise ValueError("Active bot profiles must have distinct self_id and bot_id values.")
        clients = {
            profile.bot_id: bot_llm_clients.get(profile.bot_id, self._llm_client)
            for profile in profiles
        }
        workers = {
            bot_id: slow_llm_clients.get(bot_id, client) for bot_id, client in clients.items()
        }
        for profile in profiles:
            if profile.memory.enabled and profile.memory.embedding.enabled:
                config = profile.memory.embedding
                if config.managed_service.enabled:
                    service = _managed_local_service(
                        local_services, f"{profile.bot_id}:embedding", config.managed_service
                    )
                    client = build_embedding_client(config, service=service)
                else:
                    client = build_embedding_client(config)
                if client is not None:
                    embedding_clients[profile.bot_id] = client
        providers = {
            profile.bot_id: PgMemoryProvider(
                self._memory_store,
                self._summary_store if profile.compaction.enabled else None,
                max_impressions_recalled=profile.memory.max_impressions_recalled,
                max_notes_recalled=profile.memory.max_notes_recalled,
                max_persisted_summaries=profile.compaction.max_persisted_summaries,
                adaptive_store=self._adaptive_store,
                memory_config=profile.memory,
                embedding_client=embedding_clients.get(profile.bot_id),
            )
            for profile in profiles
            if profile.memory.enabled
        }
        runtimes: dict[int, BotRuntime] = {}
        worker = None
        if providers or any(
            p.compaction.enabled or p.workspace.enabled or p.activity.enabled for p in profiles
        ):
            worker = AsyncMemoryWorker(
                provider=_BotMemoryProviders(providers),
                memory_store=self._memory_store,
                summary_store=self._summary_store,
                llm=_WorkerLLM(workers) if self._adaptive_store is not None else None,
                inspiration_store=self._inspiration_store,
                adaptive_store=self._adaptive_store,
                adaptive_providers=providers,
                embedding_clients=embedding_clients,
                trace_store=self.trace_store,
            )
        for profile in profiles:
            workspace = (
                BotWorkspaceSandbox(profile.bot_id, profile.workspace)
                if profile.workspace.enabled
                else None
            )
            media_service = (
                MediaIntakeService(
                    workspace,
                    self._adaptive_store
                    or (self._store if isinstance(self._store, pg_store.PgStore) else None),
                    embedding_client=embedding_clients.get(profile.bot_id),
                    llm=workers[profile.bot_id],
                    http_client=self._media_http_client,
                    max_file_bytes=profile.workspace.max_file_bytes,
                )
                if workspace is not None
                else None
            )
            tool_manager = None
            if profile.subagents.enabled:
                runners: dict[AsyncToolName, SubAgentRunner] = {}
                model = profile.subagents.model or profile.chat_model_key
                web = profile.subagents.web
                if web.enabled and self._activity_http_client is not None:
                    runners["web"] = WebSubAgent(
                        workers[profile.bot_id],
                        web.model or model,
                        web,
                        TavilySearchProvider(web, self._activity_http_client),
                    )
                if profile.subagents.draw.enabled:
                    runner = self._build_draw_runner(
                        profile,
                        workers[profile.bot_id],
                        profile.subagents.draw.model or model,
                        workspace,
                        local_services,
                        media_service,
                    )
                    if runner is not None:
                        runners["draw"] = runner
                tool_manager = AsyncToolManager(
                    profile.bot_id,
                    profile.subagents,
                    runners,
                    root=Path(profile.workspace.root_dir),
                    draw_max_file_bytes=min(MAX_DRAW_IMAGE_BYTES, profile.workspace.max_file_bytes),
                    store=self._store,
                    trace_store=self.trace_store,
                )
            activities: list[ActivityPlugin] = []
            if workspace is not None:
                if profile.activity.enabled and self._activity_http_client is not None:
                    activities.append(
                        TwitterRssActivity(
                            self._activity_http_client,
                            workers[profile.bot_id],
                            media_service=media_service,
                        )
                    )
                if profile.image_gen.enabled and self._activity_http_client is not None:
                    activities.append(
                        AsyncImageGenActivity(
                            OpenAICompatibleImageGen(self._activity_http_client),
                            media_service=media_service,
                        )
                    )
                activities.append(StickerCurator(media_service))
            runtimes[profile.self_id] = BotRuntime(
                profile,
                hosted_bot_ids,
                self._store,
                clients[profile.bot_id],
                self._sender,
                self._audit_logger,
                gate_hook=ModelGate(clients[profile.bot_id]) if profile.gate.enabled else None,
                memory_worker=worker,
                emoji_catalog=EmojiCatalogManager(
                    profile.bot_id,
                    profile.emoji_catalog,
                    self._adaptive_store,
                ),
                summary_store=self._summary_store,
                compactor=DefaultContextCompactor(
                    workers[profile.bot_id],
                    max_persisted_summaries=profile.compaction.max_persisted_summaries,
                )
                if self._summary_store is not None or profile.compaction.enabled
                else None,
                owns_memory_worker=False,
                tool_registry=self.tool_registry,
                trace_store=self.trace_store,
                tool_sandbox=self._tool_sandbox,
                workspace=workspace,
                media_service=media_service,
                inspiration_store=self._inspiration_store,
                slow_llm=workers[profile.bot_id],
                activities=activities,
                async_tool_manager=tool_manager,
            )
        return runtimes, worker

    async def start_tool_jobs(self) -> None:
        await asyncio.gather(
            *(
                runtime.async_tool_manager.start()
                for runtime in self.runtimes.values()
                if runtime.async_tool_manager is not None
            )
        )

    def get_runtime(self, bot_id: str) -> BotRuntime:
        for runtime in self.runtimes.values():
            if runtime.profile.bot_id == bot_id:
                return runtime
        raise KeyError(bot_id)

    @asynccontextmanager
    async def _context_runtime(self, bot_id: str) -> AsyncIterator[BotRuntime]:
        await self._available.wait()
        if self._closing:
            raise RuntimeError("Kairos is shutting down")
        runtime = self.get_runtime(bot_id)
        self._context_operations += 1
        self._context_idle.clear()
        try:
            yield runtime
        finally:
            self._context_operations -= 1
            if not self._context_operations:
                self._context_idle.set()

    async def manual_reset_group_context(
        self, bot_id: str, group_id: int, *, clear_hot_memory: bool = False
    ) -> ContextOperationResult:
        async with self._context_runtime(bot_id) as runtime:
            return await _finish_context_change(
                runtime.manual_reset_group_context(group_id, clear_hot_memory=clear_hot_memory)
            )

    async def manual_compact_group_context(
        self, bot_id: str, group_id: int
    ) -> ContextOperationResult:
        async with self._context_runtime(bot_id) as runtime:
            return await _finish_context_change(runtime.manual_compact_group_context(group_id))

    async def reload_profiles(
        self,
        new_profiles: Sequence[BotProfile],
        bot_llm_clients: Mapping[str, LLMClient],
        *,
        slow_llm_clients: Mapping[str, LLMClient] | None = None,
    ) -> None:
        async with self._reload_lock:
            if self._closing:
                raise RuntimeError("Kairos is shutting down")
            checked = []
            for profile in new_profiles:
                settings = profile.model_dump(exclude_unset=True)
                if profile.image_gen.api_key:
                    settings.setdefault("image_gen", {})["api_key"] = profile.image_gen.api_key
                if profile.subagents.web.api_key:
                    settings.setdefault("subagents", {}).setdefault("web", {})["api_key"] = (
                        profile.subagents.web.api_key
                    )
                checked.append(BotProfile.model_validate(settings))
            for profile in checked:
                for stage, key in profile.model_slots().items():
                    if (
                        key is not None
                        and key not in profile.llm
                        and (profile.llm or stage in {"subagents_web", "subagents_draw"})
                    ):
                        raise ValueError(f"Unknown model slot {key!r} for {stage}")
            embedding_clients: dict[str, EmbeddingClient] = {}
            local_services: dict[str, ManagedLocalService] = {}
            try:
                replacement = self._build_runtimes(
                    checked,
                    bot_llm_clients,
                    slow_llm_clients or {},
                    embedding_clients,
                    local_services,
                )
            except BaseException:
                await self._stop_runtimes({}, None, embedding_clients, local_services)
                raise
            previous = (
                self.runtimes,
                self.memory_worker,
                self._embedding_clients,
                self._local_services,
            )
            self._available.clear()

            async def replace() -> None:
                await self._context_idle.wait()
                self.runtimes, self.memory_worker = replacement
                self._embedding_clients = embedding_clients
                self._local_services = local_services
                await self._stop_runtimes(*previous)
                await self.start_tool_jobs()
                activated = {
                    self_id
                    for self_id, runtime in previous[0].items()
                    if runtime.background_started
                }
                if isinstance(self._sender, OneBotWSGateway):
                    activated.update(self._sender.connected_self_ids)
                for self_id in activated & self.runtimes.keys():
                    self.runtimes[self_id].start_background()

            cleanup = asyncio.create_task(replace())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise
            finally:
                self._available.set()

    async def handle_group_event(self, event: RawGroupEvent) -> None:
        await self._available.wait()
        if (runtime := self.runtimes.get(event.self_id)) is not None:
            await runtime.handle_group_event(event)

    async def handle_emoji_like_notice(self, event: EmojiLikeNoticeEvent) -> None:
        await self._available.wait()
        if event.self_id is not None and (runtime := self.runtimes.get(event.self_id)) is not None:
            await runtime.handle_emoji_like_notice(event)

    async def handle_bot_online(self, self_id: int) -> None:
        await self._available.wait()
        if (runtime := self.runtimes.get(self_id)) is not None:
            await runtime.handle_online()

    async def handle_group_poke(self, self_id: int, group_id: int) -> None:
        await self._available.wait()
        if (runtime := self.runtimes.get(self_id)) is not None:
            await runtime.handle_group_poke(group_id)

    def _build_draw_runner(
        self,
        profile: BotProfile,
        llm: LLMClient,
        model: str,
        workspace: BotWorkspaceSandbox | None,
        local_services: dict[str, ManagedLocalService],
        media_service: MediaIntakeService | None = None,
    ) -> DrawSubAgent | None:
        config = profile.subagents.draw
        if workspace is None:
            _log.warning("draw_workspace_required", bot_id=profile.bot_id)
            return None
        if config.backend != "sd_cpp_server":
            _log.warning("draw_backend_unavailable", bot_id=profile.bot_id, backend=config.backend)
            return None
        if (model_config := profile.llm.get(model)) is not None and not supports_vision(
            model_config
        ):
            _log.warning("draw_vision_model_required", bot_id=profile.bot_id, model_slot=model)
            return None
        if self._draw_http_client is None:
            self._draw_http_client = httpx.AsyncClient(
                trust_env=False, timeout=httpx.Timeout(None, connect=5.0)
            )
        service = (
            _managed_local_service(local_services, f"{profile.bot_id}:draw", config.managed_service)
            if config.managed_service.enabled
            else None
        )
        backend = SdCppServerBackend(
            config,
            self._draw_http_client,
            gpu_slot=GPU_DRAW_SLOT,
            max_file_bytes=profile.workspace.max_file_bytes,
            service=service,
        )
        return DrawSubAgent(
            llm,
            model,
            config,
            backend,
            workspace,
            persona_prompt=profile.persona_prompt,
            media_service=media_service,
        )

    async def shutdown(self) -> None:
        async with self._reload_lock:
            self._closing = True
            await self._context_idle.wait()
            embedding_clients, self._embedding_clients = self._embedding_clients, {}
            local_services, self._local_services = self._local_services, {}
            try:
                await self._stop_runtimes(
                    self.runtimes, self.memory_worker, embedding_clients, local_services
                )
            finally:
                if self._draw_http_client is not None:
                    await self._draw_http_client.aclose()

    @staticmethod
    async def _stop_runtimes(
        runtimes: Mapping[int, BotRuntime],
        worker: AsyncMemoryWorker | None,
        embedding_clients: Mapping[str, EmbeddingClient],
        local_services: Mapping[str, ManagedLocalService],
    ) -> None:
        async with AsyncExitStack() as resources:
            for service in local_services.values():
                resources.push_async_callback(service.aclose)
            for client in embedding_clients.values():
                resources.push_async_callback(client.aclose)
            if worker is not None:
                resources.push_async_callback(worker.shutdown)
            results = await asyncio.gather(
                *(runtime.shutdown() for runtime in runtimes.values()), return_exceptions=True
            )
            for result in results:
                if isinstance(result, BaseException):
                    raise result


def _exec_current_process() -> None:
    os.execv(sys.executable, [sys.executable, *sys.orig_argv[1:]])


class RestartController:
    def __init__(self, restart: Callable[[], None] = _exec_current_process) -> None:
        self.stop = asyncio.Event()
        self._restart = restart
        self._requested = False

    def request_restart(self) -> None:
        self._requested = True
        self.stop.set()

    def restart_after_shutdown(self) -> None:
        if self._requested:
            self._restart()


async def run(
    config: GlobalConfig,
    profiles: Sequence[BotProfile],
    *,
    restart_controller: RestartController | None = None,
    trace_store: PipelineTraceStore | None = None,
    log_buffer: LogRingBuffer | None = None,
    config_path: str | Path = "config/global.yaml",
    show_admin_login: bool = False,
) -> None:
    """Serve the configured bots until a shutdown signal."""
    logging.getLogger("httpx").addFilter(_hide_httpx_request_log)
    loop = asyncio.get_running_loop()
    controller = RestartController() if restart_controller is None else restart_controller
    stop = controller.stop
    secrets = _admin_secrets(config, profiles)
    if config.admin_ui.enabled:
        config_path = Path(config_path).resolve()
        if log_buffer is None:
            log_buffer = LogRingBuffer(config.admin_ui.log_buffer_size, secrets=secrets)
            _configure_logging(config.logging, log_buffer)
        if trace_store is None:
            trace_store = PipelineTraceStore(config.admin_ui.trace_buffer_size, secrets=secrets)
    if log_buffer is not None:
        log_buffer.set_secrets(secrets)
    if trace_store is not None:
        trace_store.set_secrets(secrets)
    async with AsyncExitStack() as resources:
        if os.name == "posix":
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(signum, stop.set)
                resources.callback(loop.remove_signal_handler, signum)

        store = PgStore(config.postgres)
        resources.push_async_callback(store.close)
        await store.connect()

        llm_client = LLMRouter(config.llm_models)
        resources.push_async_callback(llm_client.aclose)
        bot_llm_clients = {
            profile.bot_id: llm_client.for_models(profile.llm)
            for profile in profiles
            if profile.llm
        }
        activity_http_client = await resources.enter_async_context(
            httpx.AsyncClient(
                http2=True, limits=httpx.Limits(max_connections=4, max_keepalive_connections=4)
            )
        )

        media_http_client = await resources.enter_async_context(
            httpx.AsyncClient(
                trust_env=False,
                limits=httpx.Limits(max_connections=4, max_keepalive_connections=0),
            )
        )

        def build_slow_clients(selection: Sequence[BotProfile]) -> dict[str, LLMRouter]:
            return {
                profile.bot_id: LLMRouter(
                    profile.llm or config.llm_models, client=activity_http_client
                )
                for profile in selection
            }

        active_profiles = profiles
        audit_logger = AuditLogger(store)
        resources.push_async_callback(audit_logger.drain)

        gateway = OneBotWSGateway(
            config.onebot_ws, expected_self_id=config.bot.self_id if config.bot else None
        )
        manager = MultiBotManager(
            profiles,
            store,
            llm_client,
            gateway,
            audit_logger,
            bot_llm_clients=bot_llm_clients,
            summary_store=store,
            memory_store=store,
            trace_store=trace_store,
            inspiration_store=store,
            activity_http_client=activity_http_client,
            media_http_client=media_http_client,
            slow_llm_clients=build_slow_clients(profiles),
            tool_secrets=lambda: _admin_secrets(config, active_profiles),
        )
        resources.push_async_callback(manager.shutdown)
        if any(profile.subagents.enabled for profile in profiles):
            await manager.start_tool_jobs()
        gateway.on_group_event = manager.handle_group_event
        gateway.on_bot_online = manager.handle_bot_online
        gateway.on_group_poke = manager.handle_group_poke
        gateway.on_emoji_like_notice = manager.handle_emoji_like_notice
        resources.push_async_callback(gateway.stop)
        await gateway.start()
        for runtime in manager.runtimes.values():
            runtime.start_background()

        if config.admin_ui.enabled and log_buffer is not None and trace_store is not None:
            logs, traces = log_buffer, trace_store
            reload_lock = asyncio.Lock()

            def active_secrets() -> set[str]:
                return _admin_secrets(config, active_profiles)

            async def reload_from_disk() -> None:
                nonlocal active_profiles
                async with reload_lock:
                    updated = await asyncio.to_thread(load_global_config, config_path)
                    profile = load_bot_profile(updated)
                    latest = [profile]
                    secrets_in_use = active_secrets() | _admin_secrets(updated, latest)
                    logs.set_secrets(secrets_in_use)
                    traces.set_secrets(secrets_in_use)
                    try:
                        await manager.reload_profiles(
                            latest,
                            {profile.bot_id: llm_client.for_models(profile.llm)},
                            slow_llm_clients=build_slow_clients(latest),
                        )
                    finally:
                        active_profiles = [runtime.profile for runtime in manager.runtimes.values()]
                        logs.set_secrets(active_secrets())
                        traces.set_secrets(active_secrets())

            admin = AdminServer(
                config.admin_ui,
                manager,
                gateway,
                logs,
                traces,
                reload_profiles=reload_from_disk,
                request_restart=controller.request_restart,
                secrets=active_secrets,
                config_path=config_path,
            )
            resources.push_async_callback(admin.stop)
            await admin.start()
            _log.info(
                "kairos_admin_ready",
                port=admin.port,
                url=f"http://{config.admin_ui.host}:{admin.port}/",
            )
            if show_admin_login and (login_url := admin.issue_local_login_url()) is not None:
                print(f"Kairos 管理台一次性登录（2 分钟内有效） {login_url}", flush=True)

        endpoint = (
            {"remote_url": config.onebot_ws.remote_url}
            if config.onebot_ws.remote_url is not None
            else {"host": config.onebot_ws.host, "port": gateway.port}
        )
        _log.info("kairos_ready", bot_count=len(manager.runtimes), **endpoint)
        await stop.wait()
    controller.restart_after_shutdown()


def _hide_httpx_request_log(record: logging.LogRecord) -> bool:
    # HTTPX logs full request URLs, which can include private feed subscriptions.
    return not (
        record.levelno == logging.INFO
        and isinstance(record.msg, str)
        and record.msg.startswith("HTTP Request: ")
    )


def _admin_secrets(config: GlobalConfig, profiles: Sequence[BotProfile]) -> set[str]:
    values = {config.postgres.dsn, config.onebot_ws.access_token, config.admin_ui.access_token}
    values.update(model.api_key for model in config.llm_models.values())
    values.update(model.api_key for profile in profiles for model in profile.llm.values())
    values.update(profile.image_gen.api_key for profile in profiles)
    values.update(profile.subagents.web.api_key for profile in profiles)
    if config.bot is not None:
        values.update(
            preset.subagents.web.api_key
            for preset in (config.bot.anya, config.bot.strict)
            if preset is not None
        )
    values.update(
        value
        for name, value in os.environ.items()
        if any(part in name.upper() for part in ("API_KEY", "TOKEN", "PASSWORD", "SECRET", "DSN"))
    )
    return {value for value in values if value}


def _configure_logging(config: LoggingConfig, log_buffer: LogRingBuffer | None = None) -> None:
    level = logging.getLevelNamesMapping().get(config.level.upper())
    if level is None:
        raise ValueError(f"Unknown logging level: {config.level}")
    logging.basicConfig(level=level, format="%(message)s")
    processors: list[structlog.types.Processor] = [
        structlog.stdlib.filter_by_level,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    if log_buffer is not None:
        processors.append(
            lambda logger, method, event: log_buffer.processor(logger, method, dict(event))
        )
    processors.append(
        structlog.processors.JSONRenderer()
        if config.json_format
        else structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())
    )
    structlog.configure(
        processors=processors,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Kairos OneBot gateway.")
    parser.add_argument("--config", default="config/global.yaml", help="Path to global YAML config")
    args = parser.parse_args(argv)
    try:
        config = load_global_config(args.config)
        profiles = [load_bot_profile(config)]
        log_buffer = (
            LogRingBuffer(config.admin_ui.log_buffer_size, secrets=_admin_secrets(config, profiles))
            if config.admin_ui.enabled
            else None
        )
        _configure_logging(config.logging, log_buffer)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    service = run(
        config,
        profiles,
        log_buffer=log_buffer,
        config_path=args.config,
        show_admin_login=sys.stdout.isatty(),
    )
    if sys.platform.startswith("linux"):
        import uvloop

        uvloop.run(service)
    else:
        asyncio.run(service)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
