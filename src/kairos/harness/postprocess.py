"""Interpret the model's speaking protocol and filter repeated replies."""

import json
import re
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field

from kairos.models import ActionType, BotAction

SILENT_ACTION = "<|act:silent|>"
REACT_ACTION = re.compile(r"<\|act:react:(#[1-9][0-9]*|m?-?[0-9]+):([0-9]+)\|>")
_INVALID_REACT_ACTION = re.compile(r"<\|act:react:[^\r\n|]*\|>")
_MEMORY_ACTION = re.compile(r"<\|act:(think|note)(?=[:|]|\Z)(.*?)(\|>|(?=<\|act:)|\Z)", re.DOTALL)
_CHAT_PREFIX = re.compile(
    r"(?<!\S)<?#[1-9]\d*[ \t]+\[(?:\d{2}-\d{2}[ \t]+)?(?:[01]\d|2[0-3]):[0-5]\d\]"
    r"[ \t]*(?:\[U\d+:[^\]\r\n]*\][ \t]*[:：]?[ \t]*)?"
    r"(?:[（(]回复[ \t]+#[1-9]\d*[)）])?>?[ \t]*"
)
_CHAT_QUOTE = re.compile(r"<回复[ \t]+#[1-9]\d*[：:][^<>]*>|<引用较早消息>")
_REPLY_TARGET = re.compile(r"^<回复[ \t]+(#[1-9]\d*)>\s*")
_PARAGRAPH_SPLIT = re.compile(r"\n\s*\n+")
_EXPLICIT_SPLIT = re.compile(r"(?m)^\|\|[ \t]*\r?$")


@dataclass(slots=True)
class PostProcessResult:
    content: str
    vetoed: bool = False
    repeated_dropped: bool = False
    max_similarity: float = 0.0
    action: BotAction = field(default_factory=lambda: BotAction(action=ActionType.SILENT))

    @property
    def think_hint(self) -> str | None:
        return self.action.think_hint

    @property
    def note_text(self) -> str | None:
        return self.action.note_text


def _character_grams(text: str) -> set[str]:
    if len(text) < 2:
        return set(text)
    return {text[index : index + 2] for index in range(len(text) - 1)}


def _strip_memory_actions(
    text: str, note_max_chars: int, think_max_chars: int
) -> tuple[str, str | None, str | None]:
    actions: dict[str, str] = {}

    def capture(match: re.Match[str]) -> str:
        kind, payload, closing = match.groups()
        if closing == "|>" and payload.startswith(":"):
            limit = note_max_chars if kind == "note" else think_max_chars
            if body := " ".join(payload[1:].split())[:limit].rstrip():
                actions.setdefault(kind, body)
        return ""

    content = _MEMORY_ACTION.sub(capture, text).strip()
    return content, actions.get("think"), actions.get("note")


def _is_structured_reply(text: str) -> bool:
    if "```" in text or "~~~" in text:
        return True
    if text.lstrip().startswith(("{", "[", '"')):
        with suppress(ValueError, RecursionError):
            json.loads(text)
            return True
    return False


def strip_chat_prefixes(text: str) -> str:
    if not (_CHAT_PREFIX.search(text) or _CHAT_QUOTE.search(text)) or _is_structured_reply(text):
        return text
    return _CHAT_PREFIX.sub("", _CHAT_QUOTE.sub("", text)).strip()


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
    enable_react: bool = True,
    strict: bool = False,
    split_lines: bool = False,
) -> PostProcessResult:
    """Recognize standalone actions and preserve ordinary reply text."""
    text, think_hint, note_text = _strip_memory_actions(raw_text, note_max_chars, think_max_chars)
    if not strict:
        text = strip_chat_prefixes(text)
    reply_target, text = split_reply_target(text)
    if text == SILENT_ACTION:
        return PostProcessResult(content="", vetoed=True)
    if not text:
        if think_hint or note_text:
            return PostProcessResult(
                content="",
                action=BotAction(
                    action=ActionType.THINK if think_hint else ActionType.NOTE,
                    think_hint=think_hint,
                    note_text=note_text,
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
                ),
            )
        if _INVALID_REACT_ACTION.fullmatch(text):
            return PostProcessResult(content="")

    bubbles = split_reply_bubbles(
        text, max_bubbles=max_bubbles, strict=strict, split_lines=split_lines
    )
    if (
        similarity_threshold < 1.0
        and len(bubbles) > 1
        and bubbles == list(recent_bot_replies[-len(bubbles) :])
    ):
        return PostProcessResult(content="", repeated_dropped=True, max_similarity=1.0)

    generated_grams = _character_grams(text)
    max_similarity = 0.0
    for recent_reply in recent_bot_replies[-2:]:
        recent_grams = _character_grams(recent_reply.strip())
        union = generated_grams | recent_grams
        similarity = len(generated_grams & recent_grams) / len(union) if union else 0.0
        max_similarity = max(max_similarity, similarity)
        if similarity > similarity_threshold:
            return PostProcessResult(
                content="",
                repeated_dropped=True,
                max_similarity=round(max_similarity, 3),
            )
    return PostProcessResult(
        content=text,
        max_similarity=round(max_similarity, 3),
        action=BotAction(
            action=ActionType.REPLY,
            content=text,
            target_msg_id=reply_target,
            think_hint=think_hint,
            note_text=note_text,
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
