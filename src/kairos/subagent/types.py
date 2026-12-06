"""Contracts shared by tool runners, job persistence, and the group callback."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from kairos.models import AsyncToolName, MessageImage, PipelineStep, ToolInitiator

if TYPE_CHECKING:
    from kairos.subagent.workspace import JobWorkspace

type ToolJobStatus = Literal["queued", "running", "succeeded", "failed", "expired", "cancelled"]
type ToolJobOutcome = Literal["succeeded", "failed", "expired", "cancelled"]


class ToolJobRecord(BaseModel):
    id: str
    bot_id: str
    group_id: int
    tool_name: AsyncToolName
    initiator: ToolInitiator = "user_request"
    status: ToolJobStatus = "queued"
    request_text: str
    requester_qq: int
    requester_alias: str
    origin_msg_id: str
    origin_context_generation: int
    origin_seq: int
    origin_excerpt: str = Field(default="", exclude=True)
    origin_trace_id: str = Field(default="", exclude=True)
    workspace_dir: str = ""
    result_summary: str = ""
    result_payload: dict[str, Any] = Field(default_factory=dict)
    error_type: str | None = None
    delivered_msg_id: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    expires_at: datetime


@dataclass(frozen=True, slots=True)
class SubAgentToolOutput:
    text: str
    images: tuple[MessageImage, ...] = ()
    stop: bool = False
    deliverable: dict[str, Any] | None = None
    end_turn: bool = False


@dataclass(frozen=True, slots=True)
class SubAgentToolSpec:
    name: str
    description: str
    parameters: dict[str, Any]
    handler: Callable[..., Awaitable[SubAgentToolOutput]]
    timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class SubAgentRunRequest:
    job: ToolJobRecord
    workspace: JobWorkspace
    group_excerpt: str = ""


@dataclass(frozen=True, slots=True)
class SubAgentRunResult:
    summary: str = ""
    payload: dict[str, Any] = field(default_factory=dict)
    error_type: str | None = None
    steps: tuple[PipelineStep, ...] = ()
    operations: tuple[dict[str, Any], ...] = ()


class SubAgentRunner(Protocol):
    async def run(self, request: SubAgentRunRequest) -> SubAgentRunResult: ...


@runtime_checkable
class ToolJobStore(Protocol):
    async def create_tool_job(self, job: ToolJobRecord) -> None: ...

    async def mark_tool_job_running(self, job: ToolJobRecord) -> bool: ...

    async def finish_tool_job(self, job: ToolJobRecord) -> bool: ...

    async def mark_tool_job_delivered(self, job_id: str, msg_id: str) -> bool: ...

    async def cancel_stale_tool_jobs(self, bot_id: str) -> int: ...
