"""Bounded, searchable pipeline traces for the local admin interface."""

import asyncio
from collections.abc import AsyncIterator, Iterable, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from time import monotonic
from typing import Any
from uuid import uuid4

import structlog

from kairos.models import PipelineEventType, PipelineStep, PipelineTrace
from kairos.telemetry.log_buffer import (
    _EventRing,
    _secrets_tuple,
    _storage_size,
    redact_payload,
)
from kairos.telemetry.operations import capture_operations, set_operation_stage

_CONTEXT_BYTES = 256 * 1024
_WIRE_KEYS = {"request_json", "response_json", "response_events", "response_events_truncated"}
_log = structlog.get_logger(__name__)


def _preview(trace: PipelineTrace) -> PipelineTrace:
    return trace.model_copy(update={"request_context": None, "operations": []})


def _subscriber_view(trace: PipelineTrace) -> tuple[PipelineTrace, int]:
    preview = _preview(trace)
    return preview, _storage_size(preview.model_dump(mode="json"))


def _safe_operations(
    operations: list[dict[str, Any]], secrets: tuple[str, ...]
) -> list[dict[str, Any]]:
    # Give wire captures their own allowance so large responses do not displace later stages.
    metadata = [
        {
            **operation,
            "attempts": [
                {key: value for key, value in attempt.items() if key not in _WIRE_KEYS}
                for attempt in operation["attempts"]
            ],
        }
        if "attempts" in operation
        else operation
        for operation in operations
    ]
    safe = redact_payload(metadata, secrets=secrets, max_chars=512 * 1024)
    remaining = 192 * 1024
    for original, entry in zip(operations, safe, strict=False):
        if not isinstance(entry, dict) or not isinstance(entry.get("attempts"), list):
            continue
        for raw, attempt in zip(original["attempts"], entry["attempts"], strict=False):
            if not isinstance(attempt, dict) or remaining < 128:
                continue
            wire = {key: value for key, value in raw.items() if key in _WIRE_KEYS}
            if wire:
                captured = redact_payload(wire, secrets=secrets, max_chars=remaining)
                attempt.update(captured)
                remaining -= _storage_size(captured)
    return [entry for entry in safe if isinstance(entry, dict) and "kind" in entry]


class PipelineTraceStore:
    def __init__(self, maxlen: int = 100, *, secrets: Iterable[str] = ()) -> None:
        self._ring = _EventRing[PipelineTrace](
            maxlen, max_bytes=16 * 1024 * 1024, subscriber_view=_subscriber_view
        )
        self.set_secrets(secrets)

    def set_secrets(self, secrets: Iterable[str]) -> None:
        self._secrets = _secrets_tuple(secrets)

    def record(self, trace: PipelineTrace) -> None:
        context = trace.request_context
        safe_context = (
            redact_payload(context, secrets=self._secrets, max_chars=_CONTEXT_BYTES)
            if context is not None
            else None
        )
        if context is not None and safe_context is not None:
            # These numeric schema fields are counters, never credentials.
            for name in ("total_tokens", "budget_tokens"):
                if name in context and (
                    (type(context[name]) is int and context[name].bit_length() <= 128)
                    or (name == "budget_tokens" and context[name] is None)
                ):
                    safe_context[name] = context[name]
        max_steps = 128
        original_steps = trace.steps[:max_steps]
        step_data = redact_payload(
            [{"stage": step.stage, "detail": step.detail} for step in original_steps],
            secrets=self._secrets,
            max_chars=96 * 1024,
        )
        steps = []
        for original, safe in zip(original_steps, step_data, strict=False):
            if not isinstance(safe, dict):
                break
            detail = safe.get("detail")
            steps.append(
                PipelineStep(
                    stage=safe.get("stage", "[TRUNCATED]"),
                    status=original.status,
                    latency_ms=original.latency_ms,
                    offset_ms=original.offset_ms,
                    detail=detail if isinstance(detail, dict) else {"truncated": True},
                )
            )
        if len(steps) < len(trace.steps):
            steps.append(PipelineStep(stage="trace", status="skipped", detail={"truncated": True}))
        identifiers = {
            field: redact_payload(getattr(trace, field), secrets=self._secrets, max_chars=1024)
            for field in (
                "trace_id",
                "bot_id",
                "msg_id",
                "sender_alias",
                "input_preview",
                "outcome",
            )
        }
        safe_trace = trace.model_copy(
            update={
                **identifiers,
                "steps": steps,
                "request_context": safe_context,
                "operations": _safe_operations(trace.operations, self._secrets),
            }
        )
        self._ring.append(lambda _: safe_trace, _storage_size(safe_trace.model_dump(mode="json")))

    def list_recent(
        self,
        limit: int = 50,
        bot_id: str | None = None,
        group_id: int | None = None,
        outcome: str | None = None,
        event_type: str | None = None,
        *,
        include_context: bool = True,
    ) -> list[PipelineTrace]:
        if limit <= 0:
            return []
        matches = (
            trace
            for trace in self._ring.snapshots()
            if (bot_id is None or trace.bot_id == bot_id)
            and (group_id is None or trace.group_id == group_id)
            and (outcome is None or trace.outcome == outcome)
            and (event_type is None or trace.event_type == event_type)
        )
        results = []
        for trace in matches:
            results.append((trace if include_context else _preview(trace)).model_copy(deep=True))
            if len(results) == limit:
                break
        return results

    def get(self, trace_id: str) -> PipelineTrace | None:
        for trace in self._ring.snapshots():
            if trace.trace_id == trace_id:
                return trace.model_copy(deep=True)
        return None

    def group_ids_by_bot(self) -> dict[str, list[str]]:
        groups: dict[str, set[int]] = {}
        for trace in self._ring.snapshots():
            if trace.group_id > 0:
                groups.setdefault(trace.bot_id, set()).add(trace.group_id)
        return {
            bot_id: [str(group_id) for group_id in sorted(ids)] for bot_id, ids in groups.items()
        }

    @asynccontextmanager
    async def subscribe(self) -> AsyncIterator[asyncio.Queue[PipelineTrace]]:
        async with self._ring.subscribe() as queue:
            yield queue


class PipelineEvent:
    """Record one real background operation and its executed stages."""

    def __init__(
        self,
        store: PipelineTraceStore | None,
        bot_id: str,
        group_id: int,
        event_type: PipelineEventType,
        summary: str,
        *,
        source_msg_id: str = "",
    ) -> None:
        self._store = store
        self._bot_id = bot_id
        self._group_id = group_id
        self._event_type = event_type
        self._summary = summary
        self._source_msg_id = source_msg_id
        self._steps: list[PipelineStep] = []
        self._operations: list[dict[str, object]] = []
        self._started = 0.0
        self.outcome = "BACKGROUND_COMPLETED"

    @contextmanager
    def run(self) -> Iterator[None]:
        if self._store is None:
            yield
            return
        started_at, started = datetime.now(UTC), monotonic()
        self._started = started
        try:
            with capture_operations(self._operations):
                yield
        except asyncio.CancelledError:
            self.outcome = "CANCELLED"
            raise
        except Exception:
            self.outcome = "ERROR"
            raise
        finally:
            try:
                self._store.record(
                    PipelineTrace(
                        trace_id=uuid4().hex,
                        bot_id=self._bot_id,
                        group_id=self._group_id,
                        event_type=self._event_type,
                        msg_id=self._source_msg_id,
                        sender_alias="",
                        input_preview=self._summary,
                        started_at=started_at,
                        total_latency_ms=int((monotonic() - started) * 1000),
                        outcome=self.outcome,
                        steps=self._steps,
                        operations=self._operations,
                    )
                )
            except Exception as exc:  # noqa: BLE001 - Telemetry must not interrupt the job.
                _log.warning("pipeline_trace_write_failed", error_type=type(exc).__name__)

    @contextmanager
    def step(self, stage: str, **detail: object) -> Iterator[PipelineStep]:
        started = monotonic()
        step = PipelineStep(
            stage=stage,
            status="ok",
            detail=detail,
            offset_ms=max(0, int((started - self._started) * 1000)) if self._store else None,
        )
        self._steps.append(step)
        previous = set_operation_stage(stage)
        try:
            yield step
        except asyncio.CancelledError:
            step.status = "skipped"
            step.detail["reason"] = "cancelled"
            raise
        except Exception as exc:
            step.status = "error"
            step.detail["error_type"] = type(exc).__name__
            raise
        finally:
            set_operation_stage(previous)
            step.latency_ms = int((monotonic() - started) * 1000)
