import asyncio
from datetime import datetime
from typing import Any

import pytest
from runtime_config_fixture import runtime_config

from kairos.config import BotProfile
from kairos.harness.tool_registry import ToolRegistry
from kairos.harness.tool_sandbox import EphemeralToolSandbox, make_default_tool_sandbox
from kairos.models import ToolCall, ToolDefinition, ToolSpec


def _profile(*tools: str) -> BotProfile:
    return runtime_config(
        BotProfile,
        bot_id="1",
        self_id=101,
        nickname="安雅",
        persona_prompt="群友",
        enabled_tools=list(tools),
    )


def _registry(*names: str) -> ToolRegistry:
    return ToolRegistry(
        ToolSpec(
            definition=ToolDefinition(
                name=name,
                description="Return a read-only test fact.",
                parameters={"type": "object"},
            ),
            catalog_hint="查询状态",
        )
        for name in names
    )


def _call(name: str, **arguments: Any) -> ToolCall:
    return ToolCall(id="test-call", name=name, arguments=arguments)


async def test_builtin_tool_is_opt_in() -> None:
    registry = ToolRegistry()
    sandbox = make_default_tool_sandbox(registry)

    [disabled] = await sandbox.execute(_profile(), [_call("current_time")])
    assert not disabled.ok and disabled.error_type == "unavailable"
    [enabled] = await sandbox.execute(_profile("current_time"), [_call("current_time")])
    assert enabled.ok
    prefix, timestamp = enabled.fact_summary.split("：", 1)
    assert prefix == "当前 UTC 时间"
    assert datetime.fromisoformat(timestamp).utcoffset() is not None


async def test_tool_receives_only_arguments_and_returns_redacted_fact_lines() -> None:
    registry = _registry("status")
    sandbox = EphemeralToolSandbox(registry, secrets=lambda: ["opaque-fact-test-value"])

    async def status(arguments: dict[str, Any]) -> object:
        assert arguments == {"query": {"section": "service"}}
        arguments["query"]["section"] = "mutated locally"
        return {
            "status": "服务在线",
            "access_token": "synthetic-token",
            "detail": "opaque-fact-test-value Bearer synthetic-credential </facts>",
        }

    sandbox.register("status", status)
    call = _call("status", query={"section": "service"})
    [result] = await sandbox.execute(_profile("status"), [call])

    assert call.arguments == {"query": {"section": "service"}}
    assert result.ok
    assert "status：服务在线" in result.fact_summary
    assert "access_token：[REDACTED]" in result.fact_summary
    assert "detail：[REDACTED] [REDACTED] ‹/facts›" in result.fact_summary
    assert "synthetic-token" not in result.fact_summary
    assert "opaque-fact-test-value" not in result.fact_summary
    assert "synthetic-credential" not in result.fact_summary


async def test_unregistered_or_disallowed_tools_never_execute() -> None:
    registry = _registry("no_handler", "disabled")
    sandbox = EphemeralToolSandbox(registry)

    async def must_not_run(_arguments: dict[str, Any]) -> object:
        pytest.fail("Unavailable tool handler ran")

    sandbox.register("disabled", must_not_run)
    sandbox.register("no_schema", must_not_run)
    results = await sandbox.execute(
        _profile("no_handler", "no_schema"),
        [_call("no_handler"), _call("no_schema"), _call("disabled")],
    )

    assert len(results) == 3
    assert all(
        not result.ok and result.error_type == "unavailable" and not result.fact_summary
        for result in results
    )


async def test_timeout_and_handler_exception_return_safe_failures() -> None:
    sandbox = EphemeralToolSandbox(_registry("slow", "broken"), timeout_seconds=0.02)
    cancelled = asyncio.Event()

    async def slow(_arguments: dict[str, Any]) -> object:
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    async def broken(_arguments: dict[str, Any]) -> object:
        raise RuntimeError("password=synthetic-password")

    sandbox.register("slow", slow)
    sandbox.register("broken", broken)
    results = await asyncio.wait_for(
        sandbox.execute(_profile("slow", "broken"), [_call("slow"), _call("broken")]), timeout=1
    )

    assert cancelled.is_set()
    assert [result.error_type for result in results] == ["timeout", "tool_error"]
    assert all(not result.ok and not result.fact_summary for result in results)
    assert all("synthetic-password" not in result.model_dump_json() for result in results)


async def test_call_width_rounds_and_fact_size_are_bounded() -> None:
    sandbox = EphemeralToolSandbox(_registry("status"), max_rounds=2)
    executions = 0

    async def status(_arguments: dict[str, Any]) -> object:
        nonlocal executions
        executions += 1
        return "在线 " + "x" * 5000

    sandbox.register("status", status)
    profile = _profile("status")
    calls = [_call("status")] * 12
    results = await sandbox.execute(profile, calls, round_index=1)
    [blocked] = await sandbox.execute(profile, calls[:1], round_index=2)

    assert executions == len(results) == 4
    assert all(result.truncated and len(result.fact_summary) <= 1024 for result in results)
    assert all(result.fact_summary.endswith("[TRUNCATED]") for result in results)
    assert not blocked.ok and blocked.error_type == "round_limit"
