"""Interpret the model's speaking protocol and filter repeated replies."""

import json
import re
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Literal

from kairos.models import (
    ASYNC_TOOL_NAMES,
    ActionType,
    AsyncToolName,
    AsyncToolRequest,
    BotAction,
    BotReactionRequest,
    ToolCall,
)

SILENT_ACTION = "<|act:silent|>"
REACT_ACTION = re.compile(r"<?<\|act:react:(#[1-9][0-9]*|m?-?[0-9]+):([^<>:\r\n|]{1,80})\|>")
_INVALID_REACT_ACTION = re.compile(
    r"<?<\|act:react(?=[:|\r\n<>]|\Z)[^<\r\n|]*(?:\|>|(?=<|\r?\n|\Z))"
)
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
_NATIVE_TARGET = re.compile(r"#[1-9][0-9]*|m?-?[0-9]+")
_TEXT_ACTION_TAG = re.compile(r"<\|(?:act|tool):[^|\r\n]*\|>")


@dataclass(slots=True)
class NativeL2Actions:
    reactions: list[BotReactionRequest] = field(default_factory=list)
    note_text: str | None = None
    think_hint: str | None = None
    recall_query: str | None = None
    media_asset_id: int | Literal["callback_artwork"] | None = None
    async_tools: dict[AsyncToolName, AsyncToolRequest] = field(default_factory=dict)
    silent: bool = False
    reaction_with_reply: bool = False

    def reply_facts(self) -> list[str]:
        if not (
            self.reaction_with_reply
            or self.note_text
            or self.think_hint
            or self.media_asset_id is not None
            or self.async_tools
        ):
            return []
        return [
            label
            for present, label in (
                (self.reactions, "贴表情"),
                (self.note_text, "记便签"),
                (self.think_hint, "深挖记忆"),
                (self.media_asset_id, "发送图片"),
                ("web" in self.async_tools, "开始检索"),
                ("draw" in self.async_tools, "开始画图"),
            )
            if present
        ]

    def collect(
        self,
        calls: Sequence[ToolCall],
        *,
        note_max_chars: int,
        think_max_chars: int,
        legacy_callback_artwork: bool = False,
    ) -> None:
        for call in calls:
            args = call.arguments
            match call.name:
                case "stay_silent":
                    self.silent = True
                case "react_emoji":
                    ref, emoji, only = (
                        args.get("target_ref"),
                        args.get("emoji_name"),
                        args.get("react_only"),
                    )
                    if (
                        isinstance(ref, str)
                        and _NATIVE_TARGET.fullmatch(ref)
                        and isinstance(emoji, str)
                        and emoji.strip()
                        and len(emoji) <= 80
                        and type(only) is bool
                    ):
                        reaction = BotReactionRequest(
                            target_msg_id=ref.removeprefix("m"), emoji_token=emoji.strip()
                        )
                        if reaction not in self.reactions:
                            self.reactions.append(reaction)
                        self.reaction_with_reply |= not only
                case "save_note":
                    self.note_text = self.note_text or _action_text(
                        args.get("content"), note_max_chars
                    )
                case "think_memory":
                    self.think_hint = self.think_hint or _action_text(
                        args.get("hint"), think_max_chars
                    )
                case "recall_memory":
                    self.recall_query = self.recall_query or _action_text(args.get("query"), 256)
                case "send_media":
                    asset_id = args.get("asset_id")
                    if self.media_asset_id is None:
                        if type(asset_id) is int and 0 < asset_id < 2**63:
                            self.media_asset_id = asset_id
                        elif legacy_callback_artwork and asset_id == "callback_artwork":
                            self.media_asset_id = "callback_artwork"
                case "web_search":
                    if query := _action_text(args.get("query"), 1000):
                        self.async_tools.setdefault("web", AsyncToolRequest(name="web", text=query))
                case "draw_artwork":
                    initiator = args.get("initiator")
                    if (prompt := _action_text(args.get("prompt"), 1000)) and initiator in (
                        "user_request",
                        "bot_autonomous",
                    ):
                        self.async_tools.setdefault(
                            "draw", AsyncToolRequest(name="draw", text=prompt, initiator=initiator)
                        )


def _action_text(value: object, limit: int) -> str | None:
    return (" ".join(value.split())[:limit].rstrip() or None) if isinstance(value, str) else None


@dataclass(slots=True)
class PostProcessResult:
    content: str
    vetoed: bool = False
    repeated_dropped: bool = False
    max_similarity: float = 0.0
    stripped_metadata: bool = False
    reply_reference: str | None = None
    suppressed_reaction: bool = False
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


def _async_tool_request(name: AsyncToolName, text: str) -> AsyncToolRequest | None:
    prefix, separator, payload = text.partition(":")
    if name == "draw" and separator and prefix in {"self", "req"}:
        if not (text := payload.strip()):
            return None
        if prefix == "self":
            return AsyncToolRequest(name=name, text=text, initiator="bot_autonomous")
    return AsyncToolRequest(name=name, text=text)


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
    native_actions: NativeL2Actions | None = None,
) -> PostProcessResult:
    """Extract text actions and preserve ordinary reply text."""
    text, actions = _strip_tool_and_memory_actions(
        raw_text,
        {"note": note_max_chars, "think": think_max_chars, "recall": recall_max_chars}
        | dict.fromkeys(ASYNC_TOOL_NAMES, 1000),
    )
    think_hint = actions.get("think")
    note_text = actions.get("note")
    recall_query = actions.get("recall")
    reactions = tuple(
        BotReactionRequest(target_msg_id=match[1].removeprefix("m"), emoji_token=match[2].strip())
        for match in REACT_ACTION.finditer(text)
        if enable_react and match[2].strip()
    )
    text, reaction_tags = REACT_ACTION.subn("", text)
    text, invalid_tags = _INVALID_REACT_ACTION.subn("", text)
    if native_actions is not None:
        text = _TEXT_ACTION_TAG.sub("", text)
        think_hint = native_actions.think_hint
        note_text = native_actions.note_text
        recall_query = native_actions.recall_query
        reactions = tuple(native_actions.reactions)
        reaction_tags = invalid_tags = 0
    text = text.strip()
    reaction_target = reactions[0].target_msg_id if len(reactions) == 1 else None
    emoji_token = reactions[0].emoji_token if len(reactions) == 1 else None
    stripped_metadata = False
    cleaned_text = strip_chat_prefixes(text)
    if cleaned_text != text:
        stripped_metadata = True
        text = cleaned_text
    reply_target, text = split_reply_target(text)
    if text == SILENT_ACTION:
        return PostProcessResult(content="", vetoed=True)
    acks = async_tool_acks or {}
    async_tools = (
        tuple(native_actions.async_tools.values())
        if native_actions is not None
        else tuple(
            tool
            for name in ASYNC_TOOL_NAMES
            if name in actions and (tool := _async_tool_request(name, actions[name])) is not None
        )
    )
    if async_tools and _DANGLING_TAG_NOISE.fullmatch(text):
        text = ""
    enabled = tuple(tool for tool in async_tools if tool.name in acks)
    has_media = native_actions is not None and native_actions.media_asset_id is not None
    if (
        not text
        and native_actions is not None
        and native_actions.silent
        and not (reactions or recall_query or native_actions.reply_facts())
    ):
        return PostProcessResult(content="", vetoed=True)
    if not text and reactions and (native_actions is None or not native_actions.reply_facts()):
        return PostProcessResult(
            content="",
            action=BotAction(
                action=ActionType.REACT,
                target_msg_id=reaction_target,
                emoji_id=emoji_token,
                reactions=reactions,
                think_hint=think_hint,
                note_text=note_text,
                recall_query=recall_query,
            ),
        )
    if not text and (has_media or async_tools) and not recall_query:
        opening = " ".join(acks[tool.name] for tool in enabled)
        return PostProcessResult(
            content=opening,
            reply_reference=reply_target,
            action=BotAction(
                action=ActionType.REPLY,
                content=opening,
                target_msg_id=reaction_target or reply_target,
                emoji_id=emoji_token,
                reactions=reactions,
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
                    reactions=reactions,
                    think_hint=think_hint,
                    note_text=note_text,
                    recall_query=recall_query,
                ),
            )
        return PostProcessResult(
            content="", suppressed_reaction=bool(reaction_tags or invalid_tags)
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
        reply_reference=reply_target,
        action=BotAction(
            action=ActionType.REPLY,
            content=text,
            target_msg_id=reaction_target or reply_target,
            emoji_id=emoji_token,
            reactions=reactions,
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
