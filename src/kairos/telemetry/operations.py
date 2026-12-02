"""Collect timings and model exchanges for the current diagnostic trace."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from time import monotonic
from typing import Any

from kairos.harness.compactor import estimate_tokens
from kairos.models import ChatMessage, ToolDefinition

_operations: ContextVar[list[dict[str, Any]] | None] = ContextVar("trace_operations", default=None)
_stage: ContextVar[str] = ContextVar("trace_stage", default="")
_writes: ContextVar[list[asyncio.Task[None]] | None] = ContextVar("trace_writes", default=None)


@contextmanager
def capture_operations(
    entries: list[dict[str, Any]] | None, writes: list[asyncio.Task[None]] | None = None
) -> Iterator[None]:
    operations_token = _operations.set(entries)
    stage_token = _stage.set("")
    writes_token = _writes.set(writes)
    try:
        yield
    finally:
        _writes.reset(writes_token)
        _stage.reset(stage_token)
        _operations.reset(operations_token)


def set_operation_stage(stage: str) -> str:
    previous = _stage.get()
    _stage.set(stage)
    return previous


class Operation:
    def __init__(self, kind: str, name: str, *, stage: str | None = None) -> None:
        self.started = monotonic()
        self.data: dict[str, Any] = {
            "kind": kind,
            "name": name,
            "stage": _stage.get() if stage is None else stage,
            "started_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "marks": {},
            "status": "pending",
        }

    def mark(self, key: str) -> None:
        self.data["marks"][key] = round((monotonic() - self.started) * 1000, 2)

    def finish(self, status: str = "ok", **detail: object) -> None:
        self.mark("finished")
        self.data.update(status=status, **detail)


def start_operation(kind: str, name: str, *, stage: str | None = None) -> Operation | None:
    entries = _operations.get()
    if entries is None or len(entries) >= 48:
        return None
    operation = Operation(kind, name, stage=stage)
    entries.append(operation.data)
    return operation


def track_write(task: asyncio.Task[None]) -> None:
    if (writes := _writes.get()) is not None:
        writes.append(task)


def request_context(messages: list[ChatMessage], tools: list[ToolDefinition]) -> dict[str, Any]:
    turns = [
        {
            **message.model_dump(),
            "tokens": 4 + estimate_tokens(message.content),
            "image_count": len(message.images),
        }
        for message in messages
    ]
    definitions = [tool.model_dump(mode="json") for tool in tools]
    return {
        "turns": turns,
        "attached_tools": definitions,
        "total_tokens": sum(turn["tokens"] for turn in turns),
    }
