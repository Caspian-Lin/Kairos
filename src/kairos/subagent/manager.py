"""Schedule tool jobs and coordinate terminal state with chat delivery."""

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any
from uuid import uuid4

import structlog

from kairos.config import SubAgentsConfig
from kairos.models import (
    AsyncToolName,
    AsyncToolRequest,
    NormalizedMessage,
    PipelineStep,
    PipelineTrace,
)
from kairos.subagent.types import (
    SubAgentRunner,
    SubAgentRunRequest,
    SubAgentRunResult,
    ToolJobOutcome,
    ToolJobRecord,
    ToolJobStore,
)
from kairos.subagent.workspace import JobWorkspace
from kairos.telemetry.operations import capture_operations
from kairos.telemetry.trace_store import PipelineTraceStore

_log = structlog.get_logger(__name__)


class AsyncToolManager:
    """Own the jobs for one runtime, including callbacks still being delivered."""

    def __init__(
        self,
        bot_id: str,
        config: SubAgentsConfig,
        runners: Mapping[AsyncToolName, SubAgentRunner],
        *,
        root: Path = Path("data/bots"),
        draw_max_file_bytes: int | None = None,
        store: object = None,
        trace_store: PipelineTraceStore | None = None,
    ) -> None:
        self.bot_id = bot_id
        self._config = config
        self._runners = {
            name: runner
            for name, runner in runners.items()
            if config.enabled and getattr(config, name).enabled
        }
        self._root = root
        self._draw_max_file_bytes = draw_max_file_bytes
        self._store = store if isinstance(store, ToolJobStore) else None
        self._trace_store = trace_store
        self._active: Counter[tuple[str, int, AsyncToolName]] = Counter()
        self._next_autonomous_draw: dict[int, float] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._startup = asyncio.Lock()
        self._workspace_lock = asyncio.Lock()
        self._started = False
        self._closing = False

    @property
    def acknowledgements(self) -> dict[AsyncToolName, str]:
        defaults = {"web": "我去查一下，稍等。", "draw": "我去画一张，稍等一下。"}
        return {
            name: getattr(self._config, name).fallback_ack.strip() or defaults[name]
            for name in self._runners
        }

    async def start(self) -> None:
        async with self._startup:
            if not self._started:
                if self._store is not None:
                    await self._store.cancel_stale_tool_jobs(self.bot_id)
                self._started = True

    def has_capacity(self, group_id: int, name: AsyncToolName) -> bool:
        limit = (
            self._config.max_concurrent_web_per_group
            if name == "web"
            else self._config.max_concurrent_draw_per_group
        )
        return (
            not self._closing
            and name in self._runners
            and self._active[self.bot_id, group_id, name] < limit
        )

    def can_submit(self, group_id: int, tool: AsyncToolRequest) -> bool:
        return self.has_capacity(group_id, tool.name) and (
            tool.name != "draw"
            or tool.initiator != "bot_autonomous"
            or self.autonomous_draw_ready(group_id)
        )

    def autonomous_draw_ready(self, group_id: int) -> bool:
        return monotonic() >= self._next_autonomous_draw.get(group_id, 0.0)

    def submit(
        self,
        tool: AsyncToolRequest,
        origin: NormalizedMessage,
        context_generation: int,
        origin_seq: int,
        group_excerpt: str,
        on_completion: Callable[[ToolJobRecord], Awaitable[None]],
        *,
        origin_trace_id: str = "",
    ) -> ToolJobRecord | None:
        if origin.bot_id != self.bot_id or not self.can_submit(origin.group_id, tool):
            return None
        job_id = uuid4().hex
        if tool.name == "draw" and self._draw_max_file_bytes is not None:
            workspace = JobWorkspace(
                self._root,
                self.bot_id,
                job_id,
                max_file_bytes=self._draw_max_file_bytes,
                max_total_bytes=max(
                    12 * 1024**2,
                    self._draw_max_file_bytes * (self._config.draw.max_generations + 1),
                ),
            )
        else:
            workspace = JobWorkspace(self._root, self.bot_id, job_id)
        now = datetime.now(UTC)
        job = ToolJobRecord(
            id=job_id,
            bot_id=self.bot_id,
            group_id=origin.group_id,
            tool_name=tool.name,
            initiator=tool.initiator,
            request_text=tool.text,
            requester_qq=origin.sender_qq if tool.initiator == "user_request" else 0,
            requester_alias=origin.sender_alias if tool.initiator == "user_request" else "",
            origin_msg_id=origin.last_msg_id,
            origin_context_generation=context_generation,
            origin_seq=origin_seq,
            origin_excerpt=origin.content[:400],
            origin_trace_id=origin_trace_id,
            workspace_dir=str(workspace.root),
            created_at=now,
            expires_at=now + timedelta(minutes=self._config.job_ttl_minutes),
        )
        key = (self.bot_id, origin.group_id, tool.name)
        self._active[key] += 1
        task = asyncio.create_task(
            self._run(SubAgentRunRequest(job, workspace, group_excerpt), on_completion),
            name=f"tool-{tool.name}-{job_id}",
        )
        self._tasks[job_id] = task
        if job.tool_name == "draw" and job.initiator == "bot_autonomous":
            self._next_autonomous_draw[job.group_id] = (
                monotonic() + self._config.draw.autonomous_cooldown_seconds
            )

        def finished(done: asyncio.Task[None]) -> None:
            self._tasks.pop(job_id)
            self._active[key] -= 1
            if not self._active[key]:
                del self._active[key]
            if not done.cancelled() and (error := done.exception()) is not None:
                _log.warning("tool_job_task_failed", job_id=job_id, error_type=type(error).__name__)

        task.add_done_callback(finished)
        return job

    async def _run(
        self,
        request: SubAgentRunRequest,
        on_completion: Callable[[ToolJobRecord], Awaitable[None]],
    ) -> None:
        job, workspace = request.job, request.workspace
        stored = prepared = False
        result = SubAgentRunResult()
        operations: list[dict[str, Any]] = []
        try:
            try:
                await self.start()
                if self._store is not None:
                    await self._store.create_tool_job(job)
                    stored = True
                async with self._workspace_lock:
                    await asyncio.to_thread(workspace.prepare)
                    prepared = True
                job.started_at = datetime.now(UTC)
                if job.started_at >= job.expires_at:
                    await self._finish(job, "expired", "ttl", stored)
                    self._trace(job, result, operations)
                    return
                if self._store is not None and not await self._store.mark_tool_job_running(job):
                    raise RuntimeError("The queued job could not transition to running")
                job.status = "running"
                remaining = (job.expires_at - datetime.now(UTC)).total_seconds()
                with capture_operations(operations):
                    async with asyncio.timeout(remaining):
                        result = await self._runners[job.tool_name].run(request)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - Report job failures without interrupting chat.
                result = SubAgentRunResult(error_type=type(exc).__name__)

            job.result_summary, job.result_payload = result.summary, result.payload
            if datetime.now(UTC) >= job.expires_at:
                status: ToolJobOutcome = "expired"
            else:
                status = "failed" if result.error_type else "succeeded"
            await self._finish(job, status, result.error_type, stored)
            self._trace(job, result, operations)
            if status != "expired" and not self._closing:
                await on_completion(job)
        except asyncio.CancelledError:
            if job.delivered_msg_id is None and job.status not in {"expired", "cancelled"}:
                was_running = job.status in {"queued", "running"}
                await self._finish(job, "cancelled", "shutdown", stored)
                if was_running:
                    self._trace(job, result, operations)
            raise
        finally:
            if prepared:
                async with self._workspace_lock:
                    try:
                        await asyncio.to_thread(
                            workspace.cleanup,
                            self._config.workspace_keep_recent,
                            self._tasks.keys() - {job.id},
                        )
                    except OSError as exc:
                        _log.warning("tool_workspace_cleanup_failed", error_type=type(exc).__name__)

    async def _finish(
        self,
        job: ToolJobRecord,
        status: ToolJobOutcome,
        error: str | None,
        stored: bool = True,
    ) -> None:
        job.status = status
        job.finished_at = datetime.now(UTC)
        job.error_type = error
        if self._store is not None and stored:
            await self._store.finish_tool_job(job)

    async def suppress_delivery(self, job: ToolJobRecord, *, expired: bool = False) -> None:
        await self._finish(
            job, "expired" if expired else "cancelled", "ttl" if expired else "context_reset"
        )

    async def mark_delivered(self, job: ToolJobRecord, msg_id: str) -> None:
        if job.delivered_msg_id is None:
            job.delivered_msg_id = msg_id
        if self._store is not None and job.delivered_msg_id == msg_id:
            await self._store.mark_tool_job_delivered(job.id, msg_id)

    def _trace(
        self,
        job: ToolJobRecord,
        result: SubAgentRunResult,
        operations: list[dict[str, Any]] | None = None,
    ) -> None:
        if self._trace_store is None:
            return
        finished = job.finished_at or datetime.now(UTC)
        total_ms = round((finished - job.created_at).total_seconds() * 1000)
        self._trace_store.record(
            PipelineTrace(
                trace_id=f"{job.id}-job",
                bot_id=job.bot_id,
                group_id=job.group_id,
                msg_id=job.origin_msg_id,
                sender_alias=job.requester_alias,
                input_preview=job.request_text[:300],
                started_at=job.created_at,
                event_type="tool_job",
                outcome=job.status,
                total_latency_ms=total_ms,
                operations=list(operations or result.operations),
                steps=[
                    *result.steps,
                    PipelineStep(
                        stage="tool_job",
                        status="ok" if job.status == "succeeded" else "error",
                        offset_ms=total_ms,
                        detail={
                            "job_id": job.id,
                            "tool": job.tool_name,
                            "initiator": job.initiator,
                            "request_text": job.request_text[:400],
                            "origin_msg_id": job.origin_msg_id,
                            "origin_trace_id": job.origin_trace_id or None,
                            "callback_trace_id": f"{job.id}-callback",
                            "error_type": job.error_type,
                            "summary": result.summary,
                            "deliverable": result.payload,
                        },
                    ),
                ],
            )
        )

    async def shutdown(self) -> None:
        self._closing = True
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
