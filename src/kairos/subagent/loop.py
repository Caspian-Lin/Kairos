"""Run a bounded, provider-independent agent conversation."""

import asyncio
import json
from collections.abc import Sequence
from html import escape
from time import monotonic
from typing import Any
from uuid import uuid4

from kairos.models import ChatMessage, MessageImage, PipelineStep, ToolCall, ToolDefinition
from kairos.protocols import LLMClient
from kairos.subagent.types import SubAgentRunResult, SubAgentToolOutput, SubAgentToolSpec
from kairos.telemetry.operations import set_operation_stage

_MAX_CALLS_PER_TURN = 8
_MAX_OUTPUT_CHARS = 12_000
_MAX_EMPTY_DELIVERABLE_TURNS = 2


def _preview_value(value: Any, *, max_str: int = 400) -> Any:
    if isinstance(value, str):
        return value if len(value) <= max_str else value[:max_str] + "…"
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    if isinstance(value, list):
        return [_preview_value(item, max_str=160) for item in value[:8]]
    if isinstance(value, dict):
        return {
            str(k): _preview_value(v, max_str=max_str)
            for k, v in list(value.items())[:12]
        }
    return str(value)[:max_str]


def _preview_arguments(arguments: dict[str, Any]) -> dict[str, Any]:
    return {
        str(k): _preview_value(v, max_str=600 if k in {"prompt", "content", "summary"} else 300)
        for k, v in list(arguments.items())[:12]
    }


class PiStyleAgentLoop:
    def __init__(
        self,
        llm: LLMClient,
        model: str,
        *,
        max_turns: int,
        timeout_seconds: float,
        per_tool_timeout_seconds: float = 15.0,
        require_deliverable: bool = False,
        deliverable_prompt: str = "请使用交付工具提交最终结果。",
    ) -> None:
        self._llm = llm
        self._model = model
        self._max_turns = max_turns
        self._timeout = timeout_seconds
        self._tool_timeout = per_tool_timeout_seconds
        self._require_deliverable = require_deliverable
        self._deliverable_prompt = deliverable_prompt

    async def run(
        self,
        system: str,
        request: str,
        tool_specs: Sequence[SubAgentToolSpec],
    ) -> SubAgentRunResult:
        messages = [
            ChatMessage(role="system", content=system),
            ChatMessage(role="user", content=request),
        ]
        tools = {spec.name: spec for spec in tool_specs}
        definitions = [
            ToolDefinition(
                name=spec.name,
                description=spec.description,
                parameters=spec.parameters,
                strict=False,
            )
            for spec in tools.values()
        ]
        steps: list[PipelineStep] = []
        session_id = f"ses_{uuid4().hex}"
        loop_started = monotonic()
        empty_deliverable_turns = 0
        last_tool_error: str | None = None
        try:
            async with asyncio.timeout(self._timeout):
                for turn in range(1, self._max_turns + 1):
                    llm_stage = f"subagent_llm_{turn}"
                    started = monotonic()
                    offset_ms = max(0, round((started - loop_started) * 1000))
                    prev_stage = set_operation_stage(llm_stage)
                    try:
                        response = await self._llm.chat_completion(
                            self._model,
                            list(messages),
                            session_id=session_id,
                            tools=definitions,
                        )
                    finally:
                        set_operation_stage(prev_stage)
                    calls = response.tool_calls[:_MAX_CALLS_PER_TURN]
                    steps.append(
                        PipelineStep(
                            stage=llm_stage,
                            status="ok",
                            latency_ms=round((monotonic() - started) * 1000),
                            offset_ms=offset_ms,
                            detail={
                                "kind": "subagent_llm",
                                "turn": turn,
                                "model": response.model or self._model,
                                "content_preview": response.content.strip()[:1500],
                                "tool_calls": [call.name for call in calls],
                                "tool_call_details": [
                                    {
                                        "name": call.name,
                                        "arguments": _preview_arguments(call.arguments),
                                    }
                                    for call in calls
                                ],
                                "prompt_tokens": response.prompt_tokens,
                                "completion_tokens": response.completion_tokens,
                            },
                        )
                    )
                    if not calls:
                        if response.content.strip() and not self._require_deliverable:
                            return SubAgentRunResult(
                                summary=response.content.strip()[:4000], steps=tuple(steps)
                            )
                        empty_deliverable_turns += 1
                        if empty_deliverable_turns >= _MAX_EMPTY_DELIVERABLE_TURNS:
                            return SubAgentRunResult(
                                summary=response.content.strip()[:4000],
                                error_type=last_tool_error or "no_deliverable",
                                steps=tuple(steps),
                            )
                        messages.extend(
                            (
                                ChatMessage(
                                    role="assistant",
                                    content=response.content[:4000] or "（无正文）",
                                ),
                                ChatMessage(role="user", content=self._deliverable_prompt),
                            )
                        )
                        continue
                    empty_deliverable_turns = 0
                    messages.append(
                        ChatMessage(
                            role="assistant",
                            content=response.content[:4000]
                            or "调用工具：" + ", ".join(call.name for call in calls),
                        )
                    )
                    blocks: list[str] = []
                    images: list[MessageImage] = []
                    for call_idx, call in enumerate(calls, start=1):
                        output, tool_error = await self._execute(
                            call,
                            tools.get(call.name),
                            turn,
                            call_idx,
                            loop_started,
                            steps,
                        )
                        if tool_error:
                            last_tool_error = tool_error
                        if output.stop:
                            return SubAgentRunResult(
                                summary=output.text[:4000],
                                payload=output.deliverable or {},
                                steps=tuple(steps),
                            )
                        arguments = json.dumps(call.arguments, ensure_ascii=False)[:2000]
                        body = output.text[:_MAX_OUTPUT_CHARS].replace(
                            "</tool_result>", "&lt;/tool_result&gt;"
                        )
                        blocks.append(
                            f'<tool_result name="{escape(call.name, quote=True)}">\n'
                            f"Arguments: {escape(arguments, quote=False)}\n{body}\n</tool_result>"
                        )
                        images.extend(output.images)
                        if output.end_turn:
                            break
                    messages.append(
                        ChatMessage(role="user", content="\n\n".join(blocks), images=tuple(images))
                    )
        except Exception as exc:  # noqa: BLE001 - Isolate runner and tool failures from chat.
            return SubAgentRunResult(error_type=type(exc).__name__, steps=tuple(steps))
        return SubAgentRunResult(error_type="max_turns", steps=tuple(steps))

    async def _execute(
        self,
        call: ToolCall,
        spec: SubAgentToolSpec | None,
        turn: int,
        call_idx: int,
        loop_started: float,
        steps: list[PipelineStep],
    ) -> tuple[SubAgentToolOutput, str | None]:
        tool_stage = f"subagent_tool_{turn}_{call_idx}"
        started = monotonic()
        offset_ms = max(0, round((started - loop_started) * 1000))
        error_type = None
        prev_stage = set_operation_stage(tool_stage)
        try:
            if spec is None:
                raise ValueError("Unknown tool")
            tool_timeout = (
                spec.timeout_seconds if spec.timeout_seconds is not None else self._tool_timeout
            )
            async with asyncio.timeout(tool_timeout):
                output = await spec.handler(**call.arguments)
        except Exception as exc:  # noqa: BLE001 - Isolate runner and tool failures from chat.
            error_type = type(exc).__name__
            # Only expose the error category. Exceptions may contain credentials or host details.
            output = SubAgentToolOutput(
                f"Tool failed ({error_type}). Check the arguments or try another source."
            )
        finally:
            set_operation_stage(prev_stage)
        detail: dict[str, Any] = {
            "kind": "subagent_tool",
            "turn": turn,
            "call_index": call_idx,
            "name": call.name,
            "arguments": _preview_arguments(call.arguments),
            "output_preview": output.text[:1500],
            "image_count": len(output.images),
            "error_type": error_type,
            "deliverable": output.stop,
        }
        if output.deliverable:
            detail["deliverable_payload"] = _preview_value(output.deliverable, max_str=600)
        steps.append(
            PipelineStep(
                stage=tool_stage,
                status="error" if error_type else "ok",
                latency_ms=round((monotonic() - started) * 1000),
                offset_ms=offset_ms,
                detail=detail,
            )
        )
        return output, error_type
