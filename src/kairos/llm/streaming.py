"""Reassemble provider SSE deltas into the existing completion response shape."""

import json
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx

from kairos.config import LLMAPIFormat
from kairos.llm.formats import _objects
from kairos.telemetry.log_buffer import redact_payload
from kairos.telemetry.operations import Operation


async def _events(
    response: httpx.Response, operation: Operation | None, secret: str
) -> AsyncIterator[dict[str, Any]]:
    lines: list[str] = []
    remaining = 48 * 1024
    captured: list[object] = []
    async for line in response.aiter_lines():
        if line.startswith("data:"):
            lines.append(line[5:].lstrip(" "))
        elif not line and lines:
            data = "\n".join(lines)
            lines.clear()
            if data == "[DONE]":
                return
            event = json.loads(data)
            if isinstance(event, dict):
                if operation and remaining >= 64:
                    snapshot = redact_payload(
                        event, secrets=(secret,), max_chars=remaining, omit_images=True
                    )
                    remaining -= max(64, len(json.dumps(snapshot, ensure_ascii=False).encode()))
                    captured.append(snapshot)
                    operation.data["response_events"] = captured
                elif operation:
                    operation.data["response_events_truncated"] = True
                if event.get("error") or event.get("type") in {"response.failed", "error"}:
                    raise ValueError("Provider returned an error in the completion stream")
                yield event
    if lines:
        raise ValueError("Provider closed the stream before finishing an event")


async def read_completion_stream(
    response: httpx.Response,
    api_format: LLMAPIFormat,
    operation: Operation | None,
    *,
    secret: str,
    on_first_token: Callable[[], None] | None = None,
) -> dict[str, Any]:
    content: list[str] = []
    blocks: dict[int, dict[str, Any]] = {}
    tool_arguments: dict[int, list[str]] = {}
    parts: list[dict[str, Any]] = []
    body: dict[str, Any] = {}
    text_events = 0
    complete = False
    async for event in _events(response, operation, secret):
        chunk: Any = None
        match api_format:
            case "gemini_generate_content":
                body.update(
                    {key: event[key] for key in ("modelVersion", "usageMetadata") if key in event}
                )
                if candidates := _objects(event.get("candidates")):
                    candidate = candidates[0]
                    candidate_content = candidate.get("content") or {}
                    delta_parts = _objects(candidate_content.get("parts"))
                    parts.extend(part for part in delta_parts if part.get("functionCall"))
                    chunk = "".join(
                        part["text"]
                        for part in delta_parts
                        if isinstance(part.get("text"), str) and not part.get("thought")
                    )
                    complete |= bool(candidate.get("finishReason"))
            case "openai_chat_completions":
                body.update(
                    {key: event[key] for key in ("model", "usage") if event.get(key) is not None}
                )
                if choices := _objects(event.get("choices")):
                    complete |= bool(choices[0].get("finish_reason"))
                    delta = choices[0].get("delta") or {}
                    chunk = delta.get("content")
                    for tool in _objects(delta.get("tool_calls")):
                        index = int(tool.get("index", 0))
                        block = blocks.setdefault(
                            index, {"id": "", "type": "function", "function": {}}
                        )
                        if tool.get("id"):
                            block["id"] = tool["id"]
                        function = tool.get("function") or {}
                        if function.get("name"):
                            block["function"]["name"] = function["name"]
                        if isinstance(arguments := function.get("arguments"), str):
                            tool_arguments.setdefault(index, []).append(arguments)
            case "openai_responses":
                if event.get("type") == "response.output_text.delta":
                    chunk = event.get("delta")
                if event.get("type") in {"response.completed", "response.incomplete"}:
                    body = event.get("response") or {}
                    complete = True
            case "anthropic_messages":
                match event.get("type"):
                    case "message_start":
                        body = event.get("message") or {}
                    case "content_block_start":
                        block = dict(event.get("content_block") or {})
                        blocks[int(event["index"])] = block
                        if block.get("type") == "text":
                            chunk = block.get("text")
                    case "content_block_delta":
                        index = int(event["index"])
                        delta = event.get("delta") or {}
                        if delta.get("type") == "text_delta" and isinstance(
                            text := delta.get("text"), str
                        ):
                            chunk = text
                            blocks[index]["text"] += text
                        elif delta.get("type") == "input_json_delta":
                            tool_arguments.setdefault(index, []).append(
                                delta.get("partial_json", "")
                            )
                    case "message_delta":
                        body.setdefault("usage", {}).update(event.get("usage") or {})
                    case "message_stop":
                        complete = True
        if isinstance(chunk, str) and chunk:
            if not text_events and on_first_token:
                on_first_token()
            content.append(chunk)
            if operation:
                if not text_events:
                    operation.mark("first_text")
                operation.mark("last_text")
                operation.data["text_chunks"] = text_events + 1
            text_events += 1
    if not complete:
        raise ValueError("Provider closed the stream before the completion ended")
    if operation:
        operation.data["text_chunks"] = text_events
    if api_format == "openai_chat_completions":
        for index, arguments in tool_arguments.items():
            blocks[index]["function"]["arguments"] = "".join(arguments)
        body["choices"] = [
            {
                "message": {
                    "content": "".join(content) if content or not blocks else None,
                    "tool_calls": [blocks[index] for index in sorted(blocks)],
                }
            }
        ]
    elif api_format == "anthropic_messages":
        for index, arguments in tool_arguments.items():
            blocks[index]["input"] = json.loads("".join(arguments))
        body["content"] = [blocks[index] for index in sorted(blocks)]
    elif api_format == "gemini_generate_content":
        if content or not parts:
            parts.insert(0, {"text": "".join(content)})
        body["candidates"] = [{"content": {"parts": parts}}]
    return body
