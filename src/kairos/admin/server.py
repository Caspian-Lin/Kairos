"""Loopback-only Admin REST and event streams."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime
from hashlib import sha256
from mimetypes import guess_type
from pathlib import Path
from secrets import compare_digest, token_urlsafe
from time import monotonic
from typing import TYPE_CHECKING, Any, cast

from aiohttp import web

from kairos.admin.config_editor import MAX_YAML_BYTES, ConfigConflict, YamlConfigFile
from kairos.config import AdminUIConfig, ConfigError, ConfigSyntaxError
from kairos.gateway.onebot_ws import OneBotWSGateway, _valid_image_header
from kairos.memory.provider import memory_path_costs
from kairos.models import MemoryNodeStatus, MemoryScope, PipelineTrace
from kairos.protocols import AdaptiveMemoryStore, GroupHistoryStore, WorkspaceSandboxProtocol
from kairos.sandbox.workspace import is_workspace_image
from kairos.telemetry.log_buffer import LogRingBuffer, redact_payload
from kairos.telemetry.trace_store import PipelineTraceStore

if TYPE_CHECKING:
    from kairos.main import MultiBotManager

_STATIC_DIR = Path(__file__).with_name("static").resolve()
_STATIC = _STATIC_DIR / "index.html"
_ASSETS_DIR = (_STATIC_DIR / "assets").resolve()
_LOCAL_LOGIN_PATH = "/api/auth/local"
_LOCAL_LOGIN_TTL_SECONDS = 120
# JSON may escape a byte as six characters. Leave room for the revision and envelope.
_YAML_SAVE_MAX_REQUEST_BYTES = 6 * MAX_YAML_BYTES + 1024
_LOCAL_SESSION_TTL_SECONDS = 8 * 60 * 60


def _token_digest(token: str) -> bytes:
    return sha256(token.encode(errors="surrogatepass")).digest()


class AdminServer:
    def __init__(
        self,
        config: AdminUIConfig,
        manager: "MultiBotManager",
        gateway: OneBotWSGateway,
        logs: LogRingBuffer,
        traces: PipelineTraceStore,
        *,
        reload_profiles: Callable[[], Awaitable[None]],
        request_restart: Callable[[], None],
        secrets: Callable[[], Iterable[str]] = tuple,
        config_path: str | Path = "config/global.yaml",
    ) -> None:
        self.config = config
        self.manager = manager
        self.gateway = gateway
        self.logs = logs
        self.traces = traces
        self._reload_profiles = reload_profiles
        self._request_restart = request_restart
        self._secrets = secrets
        self._yaml = YamlConfigFile(config_path)
        self._runner: web.AppRunner | None = None
        self._local_ticket: tuple[bytes, float] | None = None
        self._local_session: tuple[bytes, float] | None = None

    @property
    def port(self) -> int:
        return (
            int(self._runner.addresses[0][1])
            if self._runner and self._runner.addresses
            else self.config.port
        )

    def issue_local_login_url(self) -> str | None:
        """Issue a terminal-only URL for a single browser exchange."""
        if self._runner is None or self.config.access_token is None:
            return None
        ticket = token_urlsafe(32)
        self._local_ticket = (_token_digest(ticket), monotonic() + _LOCAL_LOGIN_TTL_SECONDS)
        return f"http://127.0.0.1:{self.port}/#login={ticket}"

    async def start(self) -> None:
        if not self.config.enabled or self._runner is not None:
            return
        if self.config.host != "127.0.0.1":
            raise ValueError("Admin UI requires host 127.0.0.1")
        runner = web.AppRunner(self.create_app(), access_log=None, shutdown_timeout=1)
        try:
            await runner.setup()
            await web.TCPSite(runner, self.config.host, self.config.port).start()
        except BaseException:
            await runner.cleanup()
            raise
        self._runner = runner

    async def stop(self) -> None:
        self._local_ticket = self._local_session = None
        runner, self._runner = self._runner, None
        if runner is not None:
            await runner.cleanup()

    def create_app(self) -> web.Application:
        app = web.Application(middlewares=[self._guard], client_max_size=256 * 1024)
        app.on_response_prepare.append(self._response_headers)
        app.add_routes(
            [
                web.get("/", self._index),
                web.get("/assets/{filename:.+}", self._asset),
                web.post(_LOCAL_LOGIN_PATH, self._exchange_local_login),
                web.get("/api/status", self._status),
                web.get("/api/logs", self._logs),
                web.get("/api/logs/stream", self._log_stream),
                web.get("/api/config/yaml", self._read_yaml),
                web.put("/api/config/yaml", self._write_yaml),
                web.get("/api/bots/{bot_id}/config", self._read_config),
                web.post("/api/bots/{bot_id}/context-preview", self._preview),
                web.get("/api/bots/{bot_id}/groups/{group_id}/context", self._group_preview),
                web.get("/api/bots/{bot_id}/history/groups", self._history_groups),
                web.get("/api/bots/{bot_id}/groups/{group_id}/history", self._group_history),
                web.get("/api/bots/{bot_id}/memory/tree", self._memory_tree),
                web.get("/api/bots/{bot_id}/memory/search", self._memory_search),
                web.get("/api/bots/{bot_id}/memory/scratchpad", self._memory_scratchpad),
                web.get("/api/bots/{bot_id}/memory/users", self._memory_users),
                web.get("/api/bots/{bot_id}/memory/dreaming/logs", self._memory_dreaming),
                web.post(
                    "/api/bots/{bot_id}/groups/{group_id}/context/{operation:reset|compact}",
                    self._context_operation,
                ),
                web.get("/api/bots/{bot_id}/workspace", self._workspace_files),
                web.get("/api/bots/{bot_id}/workspace/file/{relpath:.+}", self._workspace_image),
                web.get("/api/traces", self._traces),
                web.get("/api/traces/stream", self._trace_stream),
                web.get("/api/traces/{trace_id}", self._trace),
                web.post("/api/control/reload", self._reload),
                web.post("/api/control/restart", self._restart),
            ]
        )
        return app

    @web.middleware
    async def _guard(
        self, request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
    ) -> web.StreamResponse:
        # Check the requested host as well as the socket bind to prevent DNS rebinding.
        host = request.host.partition(":")[0].lower()
        if host not in {"127.0.0.1", "localhost"}:
            raise web.HTTPForbidden()
        if request.path.startswith("/api/"):
            token = self.config.access_token
            exchange = request.method == "POST" and request.path == _LOCAL_LOGIN_PATH
            if token is None and request.path == "/api/config/yaml":
                raise web.HTTPForbidden(text="编辑 YAML 需设置 admin_ui.access_token 并重启 Kairos")
            if token is not None and not exchange:
                scheme, _, credential = request.headers.get("Authorization", "").partition(" ")
                if scheme.lower() != "bearer" or not self._valid_bearer(credential, token):
                    raise web.HTTPUnauthorized(headers={"WWW-Authenticate": "Bearer"})
            if request.method in {"POST", "PUT"}:
                origin = request.headers.get("Origin")
                if (exchange or origin is not None) and origin != f"http://{request.host}":
                    raise web.HTTPForbidden()
                if request.content_type != "application/json":
                    raise web.HTTPUnsupportedMediaType()
        return await handler(request)

    def _valid_bearer(self, credential: str, master: str) -> bool:
        if compare_digest(
            credential.encode(errors="surrogatepass"), master.encode(errors="surrogatepass")
        ):
            return True
        session = self._local_session
        return (
            session is not None
            and monotonic() < session[1]
            and compare_digest(_token_digest(credential), session[0])
        )

    async def _exchange_local_login(self, request: web.Request) -> web.Response:
        body = await _object_body(request)
        ticket = body.get("ticket")
        if not isinstance(ticket, str) or not ticket or body.keys() != {"ticket"}:
            raise web.HTTPBadRequest(text="需要本地登录票据")
        pending = self._local_ticket
        now = monotonic()
        if (
            self.config.access_token is None
            or pending is None
            or now >= pending[1]
            or not compare_digest(_token_digest(ticket), pending[0])
        ):
            raise web.HTTPUnauthorized(text="本地登录链接无效或已过期")
        self._local_ticket = None
        credential = token_urlsafe(32)
        self._local_session = (_token_digest(credential), now + _LOCAL_SESSION_TTL_SECONDS)
        return web.json_response({"access_token": credential})

    @staticmethod
    async def _response_headers(request: web.Request, response: web.StreamResponse) -> None:
        if request.path.startswith("/assets/"):
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        else:
            response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; script-src 'self'; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' blob:; font-src 'self'; "
            "connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
        )

    async def _index(self, _request: web.Request) -> web.FileResponse:
        return web.FileResponse(_STATIC)

    async def _asset(self, request: web.Request) -> web.FileResponse:
        raw = request.match_info["filename"]
        candidate = (_ASSETS_DIR / raw).resolve()
        if not candidate.is_relative_to(_ASSETS_DIR) or not candidate.is_file():
            raise web.HTTPNotFound()
        return web.FileResponse(candidate)

    async def _status(self, request: web.Request) -> web.Response:
        online = self.gateway.connected_self_ids
        include_workspace = request.query.get("workspace") != "0"
        bots = []
        for runtime in self.manager.runtimes.values():
            profile = runtime.profile
            workspace_usage = None
            if include_workspace and runtime.workspace is not None:
                try:
                    workspace_usage = await asyncio.to_thread(runtime.workspace.usage)
                except (OSError, ValueError):
                    pass
            bots.append(
                {
                    "bot_id": profile.bot_id,
                    "self_id": profile.self_id,
                    "nickname": redact_payload(profile.nickname, secrets=self._secrets()),
                    "online": profile.self_id in online,
                    "active_sessions": len(runtime.sessions),
                    "fsm_state": runtime.fsm.current_state(),
                    "gate_stats": {
                        "pass_count": 0,
                        "silent_count": 0,
                        "react_count": 0,
                        "fallback_count": 0,
                        **runtime.gate_stats(),
                    },
                    "groups": [
                        {
                            **{key: value for key, value in group.items() if key != "energy"},
                            "group_id_text": str(group["group_id"]),
                        }
                        for group in runtime.group_status()
                    ],
                    "configured_group_ids": [str(group_id) for group_id in profile.allowed_groups],
                    "workspace_usage": workspace_usage,
                    "features": {
                        "gate": profile.gate.enabled,
                        "compaction": profile.compaction.enabled,
                        "memory": profile.memory.enabled,
                        "workspace": runtime.workspace is not None,
                        "prompt_style": profile.prompt_style,
                        "tools": len(profile.enabled_tools),
                        "trace": self.manager.trace_store is not None,
                    },
                }
            )
        return web.json_response(
            {
                "bots": bots,
                "connected_self_ids": sorted(online),
                "trace_group_ids": self.traces.group_ids_by_bot(),
            }
        )

    async def _context_operation(self, request: web.Request) -> web.Response:
        body = await _object_body(request)
        group_id = _parse_group_id(request.match_info["group_id"])
        bot_id = request.match_info["bot_id"]
        clear_hot = body.get("clear_hot_memory", False)
        reset = request.match_info["operation"] == "reset"
        allowed_fields = {"clear_hot_memory"} if reset else set()
        if not body.keys() <= allowed_fields or type(clear_hot) is not bool:
            raise web.HTTPBadRequest(text="上下文操作参数无效")
        try:
            if reset:
                result = await self.manager.manual_reset_group_context(
                    bot_id, group_id, clear_hot_memory=clear_hot
                )
            else:
                result = await self.manager.manual_compact_group_context(bot_id, group_id)
        except KeyError:
            raise web.HTTPNotFound(text="Bot 或群不存在，或该群未获授权") from None
        except (RuntimeError, OSError):
            raise web.HTTPServiceUnavailable(text="当前无法执行上下文操作") from None
        payload = result.model_dump(mode="json")
        payload["group_id_text"] = str(result.group_id)
        payload["summary_preview"] = redact_payload(result.summary_preview, secrets=self._secrets())
        return web.json_response(payload)

    def _workspace(self, bot_id: str) -> WorkspaceSandboxProtocol:
        try:
            workspace = self.manager.get_runtime(bot_id).workspace
        except KeyError:
            raise web.HTTPNotFound() from None
        if workspace is None:
            raise web.HTTPNotFound(text="该 Bot 未启用工作区")
        return workspace

    async def _workspace_files(self, request: web.Request) -> web.Response:
        bot_id = request.match_info["bot_id"]
        workspace = self._workspace(bot_id)
        try:
            entries = await asyncio.to_thread(workspace.list_files)
            usage = await asyncio.to_thread(workspace.usage)
        except (OSError, ValueError):
            raise web.HTTPServiceUnavailable(text="当前无法读取工作区") from None
        secrets = tuple(self._secrets())
        files = [
            redact_payload(entry.model_dump(mode="json"), secrets=secrets) for entry in entries
        ]
        return web.json_response({"bot_id": bot_id, "files": files, "usage": usage})

    async def _workspace_image(self, request: web.Request) -> web.Response:
        rel_path = request.match_info["relpath"]
        if rel_path.partition("/")[0] not in {"artworks", "stickers"} or not is_workspace_image(
            rel_path
        ):
            raise web.HTTPNotFound()
        workspace = self._workspace(request.match_info["bot_id"])
        try:
            data = await asyncio.to_thread(workspace.read_file, rel_path)
        except (OSError, ValueError):
            raise web.HTTPNotFound() from None
        if not _valid_image_header(Path(rel_path).suffix.lower(), data):
            raise web.HTTPNotFound()
        content_type = guess_type(rel_path)[0]
        return web.Response(body=data, content_type=content_type)

    async def _logs(self, request: web.Request) -> web.Response:
        options = _log_filters(request)
        return web.json_response(self.logs.recent(limit=_limit(request, 200, 500), **options))

    async def _log_stream(self, request: web.Request) -> web.StreamResponse:
        options = _log_filters(request)

        def matches(entry: Any) -> bool:
            query = options["query"]
            level = options["level"]
            bot_id = options["bot_id"]
            return (
                (not level or entry["level"].lower() == level.lower())
                and (not bot_id or str(entry["fields"].get("bot_id", "")) == bot_id)
                and (
                    not query
                    or query.casefold() in json.dumps(entry, ensure_ascii=False).casefold()
                )
            )

        async with self.logs.subscribe() as queue:
            return await _stream(request, queue, matches, lambda item: item)

    def _yaml_diagnostic(self, error: ValueError) -> dict[str, Any]:
        message = error.chinese_message if isinstance(error, ConfigError) else str(error)
        return {
            "message": redact_payload(message, secrets=self._secrets(), max_chars=4096),
            "line": error.line if isinstance(error, ConfigSyntaxError) else None,
            "column": error.column if isinstance(error, ConfigSyntaxError) else None,
        }

    async def _read_yaml(self, _request: web.Request) -> web.Response:
        try:
            source, revision = await asyncio.to_thread(self._yaml.read)
        except (OSError, ValueError):
            raise web.HTTPBadRequest(text="无法读取 UTF-8 YAML 配置文件") from None
        diagnostic = None
        try:
            await asyncio.to_thread(self._yaml.validate, source)
        except ValueError as exc:
            diagnostic = self._yaml_diagnostic(exc)
        return web.json_response({"source": source, "revision": revision, "diagnostic": diagnostic})

    async def _write_yaml(self, request: web.Request) -> web.Response:
        body = await _object_body(request.clone(client_max_size=_YAML_SAVE_MAX_REQUEST_BYTES))
        source, revision = body.get("source"), body.get("revision")
        if not isinstance(source, str) or not isinstance(revision, str):
            raise web.HTTPBadRequest(text="需要 YAML 内容和磁盘版本")
        try:
            revision = await asyncio.to_thread(self._yaml.save, source, revision)
        except ConfigConflict as exc:
            return web.json_response(self._yaml_diagnostic(exc), status=409)
        except ValueError as exc:
            return web.json_response(self._yaml_diagnostic(exc), status=422)
        except OSError:
            raise web.HTTPBadRequest(text="无法写入 YAML 配置文件") from None
        return web.json_response({"revision": revision})

    async def _read_config(self, request: web.Request) -> web.Response:
        try:
            profile = self.manager.get_runtime(request.match_info["bot_id"]).profile
        except KeyError:
            raise web.HTTPNotFound() from None
        value = {
            "source": str(self._yaml.path),
            "bot_id": profile.bot_id,
            "preset": profile.preset,
            "nickname": profile.nickname,
            "prompt_style": profile.prompt_style,
            "system_rules": profile.system_rules.model_dump(),
            "persona_prompt": profile.persona_prompt,
            "system_reminders": profile.system_reminders.model_dump(include={"l1c", "l2"}),
            "trigger_names": profile.trigger_names,
            "trigger_mode": profile.trigger_mode,
            "allowed_group_ids": [str(group_id) for group_id in profile.allowed_groups],
            "gate": {
                "enabled": profile.gate.enabled,
                "decision_prompt": profile.gate.decision_prompt,
                "timeout_seconds": profile.gate.timeout_seconds,
                "response_headers_retries": profile.gate.response_headers_retries,
                "first_text_timeout_seconds": profile.gate.first_text_timeout_seconds,
                "fail_open": profile.gate.fail_open,
                "pass_reason_to_main": profile.gate.pass_reason_to_main,
            },
            "reaction": {
                "recent_messages_limit": profile.gate.recent_messages_limit,
                "timeout_seconds": profile.reaction_timeout_seconds,
            },
            "model_roles": {
                "chat": profile.chat_model_key,
                "gate": profile.gate_model_key,
                "reaction": profile.reaction_model_key,
                "l4a": profile.worker_model_key,
                "l4b": profile.attribution_model_key,
                "l4c": profile.association_model_key,
                "l4d": profile.dreaming_model_key,
                "activity": profile.activity_model_key,
            },
            "model_slots": [
                {
                    "slot": slot,
                    "provider": model.provider,
                    "format": model.request_format,
                    "model": model.model,
                }
                for slot, model in profile.llm.items()
            ],
        }
        return web.json_response(redact_payload(value, secrets=self._secrets()))

    async def _preview(self, request: web.Request) -> web.Response:
        body = await _object_body(request)
        group_id = body.get("group_id")
        if not body.keys() <= {"group_id", "group_id_text"} or (
            group_id is not None and (type(group_id) is not int or not 0 < group_id < 2**63)
        ):
            raise web.HTTPBadRequest(text="预览参数无效")
        if "group_id_text" in body:
            exact_group_id = _parse_group_id(body["group_id_text"])
            if group_id is not None and group_id != exact_group_id:
                raise web.HTTPBadRequest(text="群号不一致")
            group_id = exact_group_id
        return self._build_preview(request.match_info["bot_id"], group_id)

    async def _group_preview(self, request: web.Request) -> web.Response:
        return self._build_preview(
            request.match_info["bot_id"], _parse_group_id(request.match_info["group_id"])
        )

    def _build_preview(self, bot_id: str, group_id: int | None) -> web.Response:
        try:
            runtime = self.manager.get_runtime(bot_id)
        except KeyError:
            raise web.HTTPNotFound() from None
        if group_id is not None and not runtime._allows_group(group_id):
            raise web.HTTPNotFound(text="该群未获授权")
        inspected = runtime.preview_context(group_id)
        session = (
            runtime.sessions.get(group_id)
            if group_id is not None
            else next(iter(runtime.sessions.values()), None)
        )
        if session is not None and not inspected.get("gate_reason"):
            traces = self.traces.list_recent(
                limit=1,
                bot_id=bot_id,
                group_id=session.group_id,
                event_type="message",
                include_context=False,
            )
            for trace in traces:
                if session.context_reset_at and trace.started_at < session.context_reset_at:
                    continue
                for step in trace.steps:
                    if step.stage == "L1b_model_gate" and isinstance(
                        reason := step.detail.get("reason"), str
                    ):
                        inspected["gate_reason"] = reason
        inspected["has_session"] = session is not None
        safe = redact_payload(inspected, secrets=self._secrets())
        for field in ("total_tokens", "tool_tokens", "budget_tokens"):
            safe[field] = inspected[field]
        for section in ("zones", "system_sections", "turns"):
            for visible, original in zip(safe.get(section, []), inspected.get(section, [])):
                if isinstance(visible, dict) and isinstance(original.get("tokens"), int):
                    visible["tokens"] = original["tokens"]
        return web.json_response(safe)

    def _history_store(self) -> GroupHistoryStore:
        store = self.manager._store
        if not isinstance(store, GroupHistoryStore):
            raise web.HTTPServiceUnavailable(text="当前无法读取 PostgreSQL 群历史")
        return store

    async def _history_groups(self, request: web.Request) -> web.Response:
        bot_id = request.match_info["bot_id"]
        try:
            runtime = self.manager.get_runtime(bot_id)
        except KeyError:
            raise web.HTTPNotFound() from None
        groups = await self._history_store().list_history_groups(
            bot_id, runtime.profile.allowed_groups
        )
        return web.json_response({"group_ids": [str(group) for group in groups]})

    async def _group_history(self, request: web.Request) -> web.Response:
        bot_id = request.match_info["bot_id"]
        group_id = _parse_group_id(request.match_info["group_id"])
        try:
            runtime = self.manager.get_runtime(bot_id)
        except KeyError:
            raise web.HTTPNotFound() from None
        if not runtime._allows_group(group_id):
            raise web.HTTPNotFound(text="该群未获授权")
        before = (
            _parse_group_id(request.query["before"], label="分页游标")
            if "before" in request.query
            else None
        )
        limit = _limit(request, 50, 100)
        rows = await self._history_store().load_group_history(
            bot_id, group_id, before=before, limit=limit + 1
        )
        secrets = tuple(self._secrets())
        messages = [
            {
                "id": str(row_id),
                "msg_id": message.msg_id,
                "reply_to_msg_id": message.reply_to_msg_id,
                "sender_qq": str(message.sender_qq),
                "sender_alias": redact_payload(message.sender_alias, secrets=secrets),
                "content": redact_payload(message.content, secrets=secrets),
                "created_at": message.created_at.isoformat(),
                "is_bot": message.is_bot,
                "event_kind": message.event_kind,
            }
            for row_id, message in rows[:limit]
        ]
        return web.json_response(
            {
                "messages": messages,
                "next_before": str(rows[limit - 1][0]) if len(rows) > limit else None,
            }
        )

    def _memory_access(self, request: web.Request) -> tuple[AdaptiveMemoryStore, str, set[int]]:
        bot_id = request.match_info["bot_id"]
        try:
            runtime = self.manager.get_runtime(bot_id)
        except KeyError:
            raise web.HTTPNotFound() from None
        store = self.manager._memory_store
        if store is None or not hasattr(store, "load_memory_tree"):
            raise web.HTTPServiceUnavailable(text="当前无法读取记忆存储")
        return cast(AdaptiveMemoryStore, store), bot_id, set(runtime.profile.allowed_groups)

    def _memory_response(self, payload: dict[str, Any]) -> web.Response:
        secrets = tuple(self._secrets())
        return web.json_response(
            {
                field: [
                    redact_payload(_exact_memory_ids(item, field), secrets=secrets)
                    for item in value
                ]
                if isinstance(value, list)
                else redact_payload(_exact_memory_ids(value, field), secrets=secrets)
                for field, value in payload.items()
            }
        )

    async def _memory_tree(self, request: web.Request) -> web.Response:
        store, bot_id, allowed = self._memory_access(request)
        scope_type = request.query.get("scope_type", "group")
        if scope_type not in {"group", "user"}:
            raise web.HTTPBadRequest(text="记忆树范围无效")
        scope_id = _parse_group_id(request.query.get("scope_id"))
        if scope_type == "group":
            _check_memory_group(scope_id, allowed)
        budget = request.query.get("budget", "10")
        if budget not in {"10", "30"}:
            raise web.HTTPBadRequest(text="预算须为 10 或 30")
        nodes, edges = await store.load_memory_tree(bot_id, cast(MemoryScope, scope_type), scope_id)
        costs = memory_path_costs(nodes, edges, float(budget), deep_recall=budget == "30")
        statuses = {node.id: node.status for node in nodes}
        payload: dict[str, Any] = {
            "scope_type": scope_type,
            "scope_id": scope_id,
            "budget": int(budget),
            "nodes": [
                dict(
                    node.model_dump(mode="json", exclude={"embedding_json"}),
                    path_cost=costs.get(node.id) if node.id is not None else None,
                    visible_under_budget=node.id in costs,
                )
                for node in nodes
            ],
            "edges": [
                dict(
                    edge.model_dump(mode="json"),
                    path_cost=costs[edge.parent_id] + edge.edge_cost
                    if edge.parent_id in costs
                    else None,
                    status=statuses.get(edge.child_id),
                    visible_under_budget=(
                        edge.parent_id in costs
                        and edge.child_id in costs
                        and costs[edge.parent_id] + edge.edge_cost <= float(budget)
                    ),
                )
                for edge in edges
            ],
        }
        if "node_id" in request.query:
            node_id = _parse_group_id(request.query["node_id"])
            if node_id not in statuses:
                raise web.HTTPNotFound(text="记忆节点不属于当前范围")
            attributions, logs = await asyncio.gather(
                store.load_memory_attributions(
                    bot_id,
                    group_id=scope_id if scope_type == "group" else None,
                    source_node_id=node_id,
                ),
                store.load_dreaming_logs(bot_id),
            )
            payload["attributions"] = [
                record.model_dump(mode="json")
                for record in attributions
                if not allowed or record.group_id in allowed
            ]
            payload["dreaming"] = [
                _dreaming_log(log.model_dump(mode="json"), allowed, node_id)
                for log in logs
                if any(change.get("node_id") == node_id for change in log.changes)
            ]
        return self._memory_response(payload)

    async def _memory_search(self, request: web.Request) -> web.Response:
        store, bot_id, allowed = self._memory_access(request)
        group_id = _optional_id(request, "group_id")
        if group_id is not None:
            _check_memory_group(group_id, allowed)
        status = request.query.get("status")
        if status not in {None, "active", "hot_shortcut", "folded_archive", "superseded"}:
            raise web.HTTPBadRequest(text="记忆状态无效")
        payload = await store.search_memory(
            bot_id,
            _memory_query(request),
            group_id=group_id,
            user_qq=_optional_id(request, "user_qq"),
            status=cast(MemoryNodeStatus | None, status),
            limit=_limit(request, 50, 50),
        )
        payload["scratchpad"] = [
            item
            for item in payload["scratchpad"]
            if not allowed or item["scope_group_id"] in allowed
        ]
        payload["nodes"] = [
            {key: value for key, value in item.items() if key != "embedding_json"}
            for item in payload["nodes"]
            if not allowed or item["scope_type"] == "user" or item["scope_group_id"] in allowed
        ]
        payload["users"] = [_public_user(item, allowed) for item in payload["users"]]
        return self._memory_response(payload)

    async def _memory_scratchpad(self, request: web.Request) -> web.Response:
        store, bot_id, allowed = self._memory_access(request)
        group_id = _parse_group_id(request.query.get("group_id"))
        _check_memory_group(group_id, allowed)
        now = datetime.now(UTC)
        items = await store.load_scratchpad(bot_id, group_id)
        return self._memory_response(
            {
                "items": [
                    dict(
                        item.model_dump(mode="json"),
                        ttl_seconds=max(0, int((item.expires_at - now).total_seconds()))
                        if item.expires_at
                        else None,
                    )
                    for item in items
                    if item.expires_at is None or item.expires_at > now
                ],
            }
        )

    async def _memory_users(self, request: web.Request) -> web.Response:
        store, bot_id, allowed = self._memory_access(request)
        query = _memory_query(request)
        user_qq = _optional_id(request, "user_qq")
        if user_qq is not None:
            profiles = await store.load_global_profiles(bot_id, [user_qq])
        else:
            profiles = await store.search_global_profiles(bot_id, query, _limit(request, 25, 50))
        users = []
        for profile in profiles:
            impressions = await store.load_group_impressions(bot_id, profile.user_qq)
            users.append(
                dict(
                    _public_user(profile.model_dump(mode="json"), allowed),
                    impressions=[
                        item.model_dump(mode="json")
                        for item in impressions
                        if not allowed or item.group_id in allowed
                    ],
                )
            )
        return self._memory_response({"users": users})

    async def _memory_dreaming(self, request: web.Request) -> web.Response:
        store, bot_id, allowed = self._memory_access(request)
        logs = await store.load_dreaming_logs(bot_id, limit=_limit(request, 50, 50))
        return self._memory_response(
            {
                "logs": [_dreaming_log(log.model_dump(mode="json"), allowed) for log in logs],
            }
        )

    async def _traces(self, request: web.Request) -> web.Response:
        bot_id, group_id, outcome, event_type = _trace_filters(request)
        records = self.traces.list_recent(
            limit=_limit(request, 50, 100),
            bot_id=bot_id,
            group_id=group_id,
            outcome=outcome,
            event_type=event_type,
            include_context=False,
        )
        # The list and stream carry previews. Clients fetch one full request at a time.
        return web.json_response([_trace_payload(trace) for trace in records])

    async def _trace(self, request: web.Request) -> web.Response:
        trace = self.traces.get(request.match_info["trace_id"])
        if trace is None:
            raise web.HTTPNotFound()
        return web.json_response(_trace_payload(trace, include_context=True))

    async def _trace_stream(self, request: web.Request) -> web.StreamResponse:
        bot_id, group_id, outcome, event_type = _trace_filters(request)

        def matches(trace: Any) -> bool:
            return (
                (bot_id is None or bot_id == trace.bot_id)
                and (group_id is None or group_id == trace.group_id)
                and (outcome is None or outcome == trace.outcome)
                and (event_type is None or event_type == trace.event_type)
            )

        async with self.traces.subscribe() as queue:
            return await _stream(
                request,
                queue,
                matches,
                _trace_payload,
            )

    async def _reload(self, request: web.Request) -> web.Response:
        await _object_body(request)
        try:
            await self._reload_profiles()
        except ValueError as exc:
            detail = self._yaml_diagnostic(exc)["message"]
            raise web.HTTPBadRequest(text=detail) from None
        except (OSError, RuntimeError):
            raise web.HTTPBadRequest(text="Bot 配置重载失败") from None
        return web.json_response({"ok": True})

    async def _restart(self, request: web.Request) -> web.Response:
        await _object_body(request)
        asyncio.get_running_loop().call_soon(self._request_restart)
        return web.json_response({"ok": True}, status=202)


_MEMORY_ID_FIELDS = {
    "id",
    "group_id",
    "scope_id",
    "scope_group_id",
    "origin_group_id",
    "owner_user_qq",
    "user_qq",
    "source_node_id",
    "scratchpad_id",
    "node_id",
    "superseded_node_id",
    "superseded_by",
    "parent_id",
    "child_id",
    "entity_qqs",
}


def _exact_memory_ids(value: Any, key: str = "") -> Any:
    if isinstance(value, dict):
        return {name: _exact_memory_ids(item, name) for name, item in value.items()}
    if isinstance(value, list):
        return [_exact_memory_ids(item, key) for item in value]
    return str(value) if type(value) is int and key in _MEMORY_ID_FIELDS else value


def _memory_query(request: web.Request) -> str:
    query = request.query.get("q", "").strip()
    if len(query) > 256:
        raise web.HTTPBadRequest(text="检索词过长")
    return query


def _optional_id(request: web.Request, key: str) -> int | None:
    return _parse_group_id(request.query[key]) if key in request.query else None


def _check_memory_group(group_id: int, allowed: set[int]) -> None:
    if allowed and group_id not in allowed:
        raise web.HTTPNotFound(text="该群未获授权")


def _public_user(profile: dict[str, Any], allowed: set[int]) -> dict[str, Any]:
    if not allowed:
        return profile
    aliases = [alias for alias in profile["known_aliases"] if alias["group_id"] in allowed]
    latest = max(aliases, key=lambda alias: alias["last_seen_at"], default=None)
    return dict(profile, known_aliases=aliases, primary_alias=latest["alias"] if latest else "")


def _dreaming_log(
    record: dict[str, Any], allowed: set[int], node_id: int | None = None
) -> dict[str, Any]:
    changes = []
    for change in record["changes"]:
        group_id = change.get("group_id", change.get("origin_group_id"))
        if group_id is None and change.get("scope_type") == "group":
            group_id = change.get("scope_id")
        if node_id is not None and change.get("node_id") != node_id:
            continue
        if allowed and group_id is not None and group_id not in allowed:
            continue
        if allowed and group_id is None and node_id is None and change.get("scope_type") != "user":
            continue
        changes.append(change)
    return dict(record, changes=changes)


def _parse_group_id(value: object, *, label: str = "群号") -> int:
    if (
        not isinstance(value, str)
        or not value.isascii()
        or not value.isdecimal()
        or len(value) > 19
    ):
        raise web.HTTPBadRequest(text=f"{label}无效")
    group_id = int(value)
    if not 0 < group_id < 2**63:
        raise web.HTTPBadRequest(text=f"{label}无效")
    return group_id


def _limit(request: web.Request, default: int, maximum: int) -> int:
    try:
        return max(1, min(maximum, int(request.query.get("limit", default))))
    except ValueError:
        raise web.HTTPBadRequest(text="limit 无效") from None


def _log_filters(request: web.Request) -> dict[str, str | None]:
    return {key: request.query.get(key) or None for key in ("level", "bot_id", "query")}


def _trace_filters(request: web.Request) -> tuple[str | None, int | None, str | None, str | None]:
    text = request.query.get("group_id")
    try:
        group = int(text) if text else None
    except ValueError:
        raise web.HTTPBadRequest(text="群号无效") from None
    return (
        request.query.get("bot_id") or None,
        group,
        request.query.get("outcome") or None,
        request.query.get("event_type") or None,
    )


async def _object_body(request: web.Request) -> dict[str, Any]:
    try:
        data = await request.json()
    except (ValueError, RecursionError):
        raise web.HTTPBadRequest(text="请求必须是 JSON 对象") from None
    if not isinstance(data, dict):
        raise web.HTTPBadRequest(text="请求必须是 JSON 对象")
    return data


async def _stream[Event](
    request: web.Request,
    queue: asyncio.Queue[Event],
    matches: Callable[[Event], bool],
    serialize: Callable[[Event], Any],
) -> web.StreamResponse:
    response = web.StreamResponse(
        headers={"Content-Type": "text/event-stream", "X-Accel-Buffering": "no"}
    )
    await response.prepare(request)
    try:
        async with asyncio.timeout(5):
            await response.write(b": connected\n\n")
        while request.transport is not None and not request.transport.is_closing():
            try:
                event = await asyncio.wait_for(queue.get(), timeout=10)
            except TimeoutError:
                data = b": heartbeat\n\n"
            else:
                if not matches(event):
                    continue
                data = (
                    "data: " + json.dumps(serialize(event), ensure_ascii=False) + "\n\n"
                ).encode()
            async with asyncio.timeout(5):
                await response.write(data)
    except (ConnectionError, TimeoutError):
        pass
    return response


def _trace_payload(trace: PipelineTrace, *, include_context: bool = False) -> dict[str, Any]:
    fields = trace.model_dump(
        mode="json", exclude=None if include_context else {"request_context", "operations"}
    )
    return {**fields, "group_id_text": str(trace.group_id)}
