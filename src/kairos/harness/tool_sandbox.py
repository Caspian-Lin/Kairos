"""Execute registered read-only tools with a fresh, bounded fact context per turn."""

import asyncio
import math
from collections.abc import Awaitable, Callable, Iterable, Sequence
from copy import deepcopy
from datetime import UTC, datetime
from time import perf_counter
from typing import Any

from kairos.config import BotProfile
from kairos.harness.tool_registry import ToolRegistry
from kairos.models import ToolCall, ToolDefinition, ToolExecutionResult, ToolSpec
from kairos.protocols import ToolRegistryProtocol
from kairos.telemetry.log_buffer import redact_payload

ToolHandler = Callable[[dict[str, Any]], Awaitable[object]]

_MAX_CALLS_PER_ROUND = 4
_MAX_FACT_CHARS = 1024
_TRUNCATED = "[TRUNCATED]"


class EphemeralToolSandbox:
    """Handlers receive only their arguments and return neutral facts for the main model."""

    def __init__(
        self,
        registry: ToolRegistryProtocol,
        *,
        timeout_seconds: float = 3.0,
        max_rounds: int = 3,
        secrets: Callable[[], Iterable[str]] | None = None,
    ) -> None:
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("Tool timeout must be finite and positive")
        if not 1 <= max_rounds <= 3:
            raise ValueError("Tool sandbox permits one to three rounds")
        self._registry = registry
        self._timeout_seconds = timeout_seconds
        self._max_rounds = max_rounds
        self._secrets = secrets
        self._handlers: dict[str, ToolHandler] = {}

    @property
    def max_rounds(self) -> int:
        return self._max_rounds

    def register(self, name: str, handler: ToolHandler) -> None:
        if name in self._handlers:
            raise ValueError(f"Tool handler {name!r} is already registered")
        self._handlers[name] = handler

    async def execute(
        self,
        profile: BotProfile,
        calls: Sequence[ToolCall],
        *,
        round_index: int = 0,
    ) -> list[ToolExecutionResult]:
        selected = calls[:_MAX_CALLS_PER_ROUND]
        if not 0 <= round_index < self.max_rounds:
            return [_failure("unavailable", "round_limit") for _ in selected]
        allowed = {
            tool.name
            for tool in self._registry.resolve_definitions(
                profile, [call.name for call in selected]
            )
        }
        secrets = tuple(self._secrets()) if self._secrets is not None else ()
        return await asyncio.gather(
            *(self._execute_call(call, allowed, secrets) for call in selected)
        )

    async def _execute_call(
        self, call: ToolCall, allowed: set[str], secrets: tuple[str, ...]
    ) -> ToolExecutionResult:
        handler = self._handlers.get(call.name)
        if call.name not in allowed or handler is None:
            return _failure("unavailable", "unavailable")
        start = perf_counter()
        try:
            async with asyncio.timeout(self._timeout_seconds):
                raw = await handler(deepcopy(call.arguments))
            safe = redact_payload(raw, secrets=secrets, max_chars=_MAX_FACT_CHARS * 2)
            summary = _render_facts(safe)
        except TimeoutError:
            return _failure(call.name, "timeout", _elapsed_ms(start))
        except Exception:  # noqa: BLE001 - Keep handler failures and their details off the pipeline.
            return _failure(call.name, "tool_error", _elapsed_ms(start))
        oversized = len(summary) > _MAX_FACT_CHARS
        if oversized:
            summary = summary[: _MAX_FACT_CHARS - len(_TRUNCATED)] + _TRUNCATED
        return ToolExecutionResult(
            tool_name=call.name,
            ok=True,
            fact_summary=summary,
            truncated=_TRUNCATED in summary,
            latency_ms=_elapsed_ms(start),
        )


def _render_facts(value: object) -> str:
    if isinstance(value, dict):
        fields = [
            f"{_render_facts(str(key))}：{_render_facts(item)}"
            for key, item in value.items()
            if key != "_truncated"
        ]
        if value.get("_truncated") is True:
            fields.append(_TRUNCATED)
        return "\n".join(fields)
    if isinstance(value, list):
        return "，".join(_render_facts(item) for item in value)
    if value is None:
        return "无"
    return " ".join(str(value).split()).replace("<", "‹").replace(">", "›")


def _elapsed_ms(start: float) -> int:
    return round((perf_counter() - start) * 1000)


def _failure(name: str, reason: str, latency_ms: int = 0) -> ToolExecutionResult:
    return ToolExecutionResult(
        tool_name=name, ok=False, fact_summary="", latency_ms=latency_ms, error_type=reason
    )


async def _current_time(arguments: dict[str, Any]) -> str:
    if arguments:
        raise ValueError("current_time takes no arguments")
    return f"当前 UTC 时间：{datetime.now(UTC).isoformat(timespec='seconds')}"


def make_default_tool_sandbox(
    registry: ToolRegistry,
    *,
    secrets: Callable[[], Iterable[str]] | None = None,
) -> EphemeralToolSandbox:
    """Register the built-in facts that profiles can opt into."""
    sandbox = EphemeralToolSandbox(registry, secrets=secrets)
    registry.register(
        ToolSpec(
            definition=ToolDefinition(
                name="current_time",
                description="Return the current UTC time.",
                parameters={"type": "object", "properties": {}, "additionalProperties": False},
            ),
            catalog_hint="查询当前 UTC 时间",
        )
    )
    sandbox.register("current_time", _current_time)
    return sandbox
