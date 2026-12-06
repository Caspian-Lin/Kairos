"""Interpret the model's speaking protocol and filter repeated replies."""

import json
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field

from kairos.models import ASYNC_TOOL_NAMES, ActionType, AsyncToolName, AsyncToolRequest, BotAction

SILENT_ACTION = "<|act:silent|>"
REACT_ACTION = re.compile(r"<\|act:react:(#[1-9][0-9]*|m?-?[0-9]+):([0-9]+)\|>")
_INVALID_REACT_ACTION = re.compile(r"<\|act:react:[^\r\n|]*\|>")
_TOOL_OR_MEMORY_ACTION = re.compile(
    rf"<?<\|(?:act:(think|note|recall)|tool:(recall|{'|'.join(ASYNC_TOOL_NAMES)}))"
    r"(?=[:|>\s]|\Z)(.*?)(\|>|(?=<\|(?:act|tool):)|\Z)",
    re.DOTALL,
)
_CHAT_PREFIX = re.compile(
    r"(?<!\S)<?#[1-9]\d*[ \t]+\[(?:\d{2}-\d{2}[ \t]+)?(?:[01]\d|2[0-3]):[0-5]\d\]"
    r"[ \t]*(?:\[U\d+:[^\]\r\n]*\][ \t]*[:：]?[ \t]*)?"
    r"(?:[（(]回复[ \t]+#[1-9]\d*[)）])?>?[ \t]*"
)
_BARE_CHAT_REF = re.compile(r"(?<!\S)<#[1-9]\d*>[ \t]*")
_REACTION_ECHO = re.compile(
    r"(?<!\S)<\[(?:\d{2}-\d{2}[ \t]+)?(?:[01]\d|2[0-3]):[0-5]\d\][ \t]*\[贴表情：[^<>]*\]>[ \t]*"
)
_CHAT_QUOTE = re.compile(r"<回复[ \t]+#[1-9]\d*[：:][^<>]*>|<引用较早消息>")
_REPLY_TARGET = re.compile(r"^<+回复[ \t]+(#[1-9]\d*)>\s*")
_DANGLING_TAG_NOISE = re.compile(r"^[<>|\s]+$")
_PARAGRAPH_SPLIT = re.compile(r"\n\s*\n+")
_EXPLICIT_SPLIT = re.compile(r"(?m)^\|\|[ \t]*\r?$")


@dataclass(slots=True)
class PostProcessResult:
    content: str
    vetoed: bool = False
    repeated_dropped: bool = False
    max_similarity: float = 0.0
    stripped_metadata: bool = False
    action: BotAction = field(default_factory=lambda: BotAction(action=ActionType.SILENT))

    @property
    def think_hint(self) -> str | None:
        return self.action.think_hint

    @property
    def note_text(self) -> str | None:
        return self.action.note_text

    @property
    def recall_query(self) -> str | None:
        return self.action.recall_query

    @property
    def async_tools(self) -> tuple[AsyncToolRequest, ...]:
        return self.action.async_tools


def _character_grams(text: str) -> set[str]:
    if len(text) < 2:
        return set(text)
    return {text[index : index + 2] for index in range(len(text) - 1)}


def _strip_tool_and_memory_actions(text: str, limits: dict[str, int]) -> tuple[str, dict[str, str]]:
    actions: dict[str, str] = {}

    def capture(match: re.Match[str]) -> str:
        act_kind, tool_kind, payload, closing = match.groups()
        kind = act_kind or tool_kind
        if not kind or closing != "|>" or not payload.startswith(":"):
            return ""
        if body := " ".join(payload[1:].split())[: limits[kind]].rstrip():
            actions.setdefault(kind, body)
        return ""

    content = _TOOL_OR_MEMORY_ACTION.sub(capture, text).strip()
    return content, actions


def _is_structured_reply(text: str) -> bool:
    if "```" in text or "~~~" in text:
        return True
    if text.lstrip().startswith(("{", "[", '"')):
        with suppress(ValueError, RecursionError):
            json.loads(text)
            return True
    return False


def strip_chat_prefixes(text: str) -> str:
    if not (
        _CHAT_PREFIX.search(text)
        or _BARE_CHAT_REF.search(text)
        or _REACTION_ECHO.search(text)
        or _CHAT_QUOTE.search(text)
    ) or _is_structured_reply(text):
        return text
    cleaned = _CHAT_QUOTE.sub("", text)
    cleaned = _REACTION_ECHO.sub("", cleaned)
    cleaned = _CHAT_PREFIX.sub("", cleaned)
    cleaned = _BARE_CHAT_REF.sub("", cleaned)
    return cleaned.strip()


def split_reply_target(text: str) -> tuple[str | None, str]:
    if match := _REPLY_TARGET.match(text):
        return match[1], text[match.end() :]
    return None, text


def process_llm_output(
    raw_text: str,
    recent_bot_replies: Sequence[str],
    *,
    similarity_threshold: float,
    max_bubbles: int,
    note_max_chars: int,
    think_max_chars: int,
    recall_max_chars: int = 256,
    async_tool_acks: Mapping[AsyncToolName, str] | None = None,
    enable_react: bool = True,
    strict: bool = False,
    split_lines: bool = False,
) -> PostProcessResult:
    """Recognize standalone actions and preserve ordinary reply text."""
    text, actions = _strip_tool_and_memory_actions(
        raw_text,
        {"note": note_max_chars, "think": think_max_chars, "recall": recall_max_chars}
        | dict.fromkeys(ASYNC_TOOL_NAMES, 1000),
    )
    think_hint = actions.get("think")
    note_text = actions.get("note")
    recall_query = actions.get("recall")
    stripped_metadata = False
    cleaned_text = strip_chat_prefixes(text)
    if cleaned_text != text:
        stripped_metadata = True
        text = cleaned_text
    reply_target, text = split_reply_target(text)
    if text == SILENT_ACTION:
        return PostProcessResult(content="", vetoed=True)
    acks = async_tool_acks or {}
    async_tools = tuple(
        AsyncToolRequest(name=name, text=actions[name])
        for name in ASYNC_TOOL_NAMES
        if name in actions
    )
    if async_tools and _DANGLING_TAG_NOISE.fullmatch(text):
        text = ""
    enabled = tuple(tool for tool in async_tools if tool.name in acks)
    if not text and async_tools and not recall_query:
        opening = " ".join(acks[tool.name] for tool in enabled)
        return PostProcessResult(
            content=opening,
            action=BotAction(
                action=ActionType.REPLY,
                content=opening,
                target_msg_id=reply_target,
                async_tools=async_tools,
                think_hint=think_hint,
                note_text=note_text,
            ),
        )
    if not text:
        if recall_query or think_hint or note_text:
            if recall_query:
                action = ActionType.RECALL
            elif think_hint:
                action = ActionType.THINK
            else:
                action = ActionType.NOTE
            return PostProcessResult(
                content="",
                action=BotAction(
                    action=action,
                    think_hint=think_hint,
                    note_text=note_text,
                    recall_query=recall_query,
                ),
            )
        return PostProcessResult(content="")
    if enable_react:
        if reaction := REACT_ACTION.fullmatch(text):
            return PostProcessResult(
                content="",
                action=BotAction(
                    action=ActionType.REACT,
                    target_msg_id=reaction[1].removeprefix("m"),
                    emoji_id=reaction[2],
                    recall_query=recall_query,
                ),
            )
        if _INVALID_REACT_ACTION.fullmatch(text):
            return PostProcessResult(
                content="", action=BotAction(action=ActionType.SILENT, recall_query=recall_query)
            )

    bubbles = split_reply_bubbles(
        text, max_bubbles=max_bubbles, strict=strict, split_lines=split_lines
    )
    if (
        similarity_threshold < 1.0
        and not enabled
        and len(bubbles) > 1
        and bubbles == list(recent_bot_replies[-len(bubbles) :])
    ):
        return PostProcessResult(
            content="",
            repeated_dropped=True,
            max_similarity=1.0,
            action=BotAction(action=ActionType.SILENT, recall_query=recall_query),
        )

    generated_grams = _character_grams(text)
    max_similarity = 0.0
    for recent_reply in recent_bot_replies[-2:]:
        recent_grams = _character_grams(recent_reply.strip())
        union = generated_grams | recent_grams
        similarity = len(generated_grams & recent_grams) / len(union) if union else 0.0
        max_similarity = max(max_similarity, similarity)
        if not enabled and similarity > similarity_threshold:
            return PostProcessResult(
                content="",
                repeated_dropped=True,
                max_similarity=round(max_similarity, 3),
                action=BotAction(action=ActionType.SILENT, recall_query=recall_query),
            )
    return PostProcessResult(
        content=text,
        max_similarity=round(max_similarity, 3),
        stripped_metadata=stripped_metadata,
        action=BotAction(
            action=ActionType.REPLY,
            content=text,
            target_msg_id=reply_target,
            think_hint=think_hint,
            note_text=note_text,
            recall_query=recall_query,
            async_tools=async_tools,
        ),
    )


def split_reply_bubbles(
    text: str, *, max_bubbles: int, strict: bool = False, split_lines: bool = False
) -> list[str]:
    """Split a reply into bounded short bubbles without discarding text."""
    stripped = text.strip()
    if not stripped:
        return []
    if _is_structured_reply(stripped):
        return [stripped]
    if strict:
        raw_parts = _EXPLICIT_SPLIT.split(stripped)
    else:
        raw_parts = stripped.split("||") if "||" in stripped else _PARAGRAPH_SPLIT.split(stripped)
    if split_lines:
        raw_parts = [line for part in raw_parts for line in part.splitlines()]
    chunks = [part.strip() for part in raw_parts if part.strip()]
    if not chunks:
        return [stripped]
    if len(chunks) > max_bubbles:
        return [*chunks[: max_bubbles - 1], "\n".join(chunks[max_bubbles - 1 :])]
    return chunks
