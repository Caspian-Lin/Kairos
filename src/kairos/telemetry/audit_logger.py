"""Persist decision records independently of the chat pipeline."""

import asyncio

import structlog

from kairos.models import AuditRecord
from kairos.protocols import MessageStore
from kairos.telemetry.operations import Operation, start_operation, track_write

_log = structlog.get_logger(__name__)


class AuditLogger:
    def __init__(self, store: MessageStore) -> None:
        self._store = store
        self._tasks: set[asyncio.Task[None]] = set()

    def log_decision(self, record: AuditRecord) -> None:
        timing = start_operation("postgres", "decision_audit_logs")
        if timing:
            timing.data["write_record"] = {
                **record.model_dump(mode="json"),
                "group_id": str(record.group_id),
            }
        task = asyncio.create_task(self._persist(record, timing))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        track_write(task)

    async def drain(self) -> None:
        while self._tasks:
            await asyncio.gather(*self._tasks)

    async def _persist(self, record: AuditRecord, timing: Operation | None) -> None:
        try:
            if timing:
                timing.mark("write_started")
            row_id = await self._store.save_audit_log(record)
        except Exception as exc:  # noqa: BLE001 - Audit failures must remain non-blocking.
            if timing:
                timing.finish("error", error_type=type(exc).__name__)
            _log.warning(
                "decision_audit_write_failed",
                bot_id=record.bot_id,
                group_id=record.group_id,
                error_type=type(exc).__name__,
            )
        else:
            if timing:
                if row_id is not None:
                    timing.data["row_id"] = str(row_id)
                timing.finish()
