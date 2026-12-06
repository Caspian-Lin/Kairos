"""Estimate prompt size and summarize eligible history outside the chat path."""

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import structlog

from kairos.config import BotProfile
from kairos.harness.prompt_sections import format_system_rules
from kairos.models import ChatMessage, CompactionOutcome, ContextSummary, NormalizedMessage
from kairos.protocols import ContextCompactor, LLMClient

_log = structlog.get_logger()


def estimate_tokens(text: str) -> int:
    """Approximate Latin words at four characters per token and other glyphs at one."""
    latin = sum(char.isspace() or (char.isascii() and char.isalnum()) for char in text)
    return (latin + 3) // 4 + len(text) - latin


def compaction_trace_detail(outcome: CompactionOutcome, model_slot: str | None) -> dict[str, Any]:
    summary = outcome.summary
    return {
        "attempts": outcome.attempts,
        "result": outcome.status,
        "reason": outcome.reason,
        "model_slot": model_slot,
        "summary_preview": summary.summary_text[:4000] if summary else "",
        "summary_tokens": summary.token_estimate if summary else None,
        "evicted_count": len(outcome.evicted_messages),
        "evicted_preview": [
            {"msg_id": msg.last_msg_id, "sender": msg.sender_alias, "text": msg.content[:300]}
            for msg in outcome.evicted_messages[:20]
        ],
    }


def clip_to_tokens(text: str, budget: int) -> str:
    if budget <= 0:
        return ""
    if estimate_tokens(text) <= budget:
        return text
    low, high = 0, len(text)
    while low < high:
        middle = (low + high + 1) // 2
        if estimate_tokens(text[:middle]) <= budget:
            low = middle
        else:
            high = middle - 1
    return text[:low].rstrip()


def _utc(timestamp: datetime) -> datetime:
    return timestamp.replace(tzinfo=UTC) if timestamp.tzinfo is None else timestamp


def _unique_summaries(summaries: Sequence[ContextSummary]) -> list[ContextSummary]:
    unique_summaries: dict[tuple[datetime, str], ContextSummary] = {}
    for summary in sorted(summaries, key=lambda item: _utc(item.created_at)):
        unique_summaries[(_utc(summary.covered_until_at), summary.covered_until_msg_id)] = summary
    return list(unique_summaries.values())


def _unique_messages(messages: Sequence[NormalizedMessage]) -> list[NormalizedMessage]:
    by_id: dict[str, NormalizedMessage] = {}
    for message in messages:
        previous = by_id.get(message.msg_id)
        if previous is None or _utc(message.latest_at) > _utc(previous.latest_at):
            by_id[message.msg_id] = message
    burst_tails = {
        message.last_msg_id for message in by_id.values() if message.last_msg_id != message.msg_id
    }
    return [message for message in by_id.values() if message.msg_id not in burst_tails]


def _merge_context(
    summaries: Sequence[ContextSummary], messages: Sequence[NormalizedMessage], limit: int
) -> tuple[list[ContextSummary], list[NormalizedMessage]]:
    ordered_summaries = sorted(
        _unique_summaries(summaries), key=lambda item: _utc(item.covered_until_at)
    )[-limit:]
    ordered_messages = sorted(_unique_messages(messages), key=lambda item: _utc(item.created_at))
    return _after_watermark(ordered_summaries, ordered_messages)


def _merge_epoch_context(
    summaries: Sequence[ContextSummary], messages: Sequence[NormalizedMessage], limit: int
) -> tuple[list[ContextSummary], list[NormalizedMessage]]:
    # A late group event can have a source timestamp older than the preceding
    # epoch. Receipt order, rather than timestamps, defines the in-memory cut.
    ordered = sorted(
        _unique_summaries(summaries),
        key=lambda item: (_utc(item.created_at), _utc(item.covered_until_at)),
    )[-limit:]
    return _after_watermark(ordered, _unique_messages(messages))


def _after_watermark(
    summaries: list[ContextSummary], messages: list[NormalizedMessage]
) -> tuple[list[ContextSummary], list[NormalizedMessage]]:
    if not summaries:
        return [], messages
    latest = summaries[-1]
    watermark = _utc(latest.covered_until_at)
    anchor = next(
        (
            index
            for index, message in enumerate(messages)
            if latest.covered_until_msg_id in (message.msg_id, message.last_msg_id)
        ),
        None,
    )
    if latest.uses_receipt_order and anchor is not None:
        return summaries, messages[anchor + 1 :]
    # Fallback for old timestamp watermarks and windows without the anchor.
    return summaries, [
        message
        for index, message in enumerate(messages)
        if _utc(message.latest_at) > watermark
        or (anchor is not None and index > anchor and _utc(message.latest_at) == watermark)
    ]


def _message_cost(message: NormalizedMessage) -> int:
    return 10 + estimate_tokens(f"{message.sender_alias} {message.content}")


def _epoch_chunk(
    profile: BotProfile,
    summaries: Sequence[ContextSummary],
    messages: list[NormalizedMessage],
    *,
    force: bool,
) -> list[NormalizedMessage]:
    settings = profile.compaction
    if len(messages) < 2 or not (settings.enabled or force):
        return []
    costs = [_message_cost(message) for message in messages]
    total = sum(costs)
    trigger = settings.trigger_tokens
    head = estimate_tokens(profile.persona_prompt)
    summary_cost = estimate_tokens(summaries[-1].summary_text) if summaries else 0
    if (
        not force
        and len(messages) < settings.epoch_trigger_messages
        and head + summary_cost + total < trigger
    ):
        return []

    cut = max(0, len(messages) - settings.epoch_soft_messages)
    if force and cut == 0:
        cut = len(messages) // 2
    summary_reserve = min(settings.target_summary_tokens, trigger // 3)
    remaining = total - sum(costs[:cut])
    while cut < len(messages) - 1 and head + summary_reserve + remaining >= trigger:
        remaining -= costs[cut]
        cut += 1
    if not cut:
        return []
    # Avoid starting the next epoch with a partial assistant turn. If the
    # remaining window is all assistant replies, retain its preceding user.
    boundary = next(
        (index for index in range(cut, len(messages)) if not messages[index].is_bot), None
    )
    if boundary is None:
        boundary = next((index for index in range(cut - 1, 0, -1) if not messages[index].is_bot), 0)
    return messages[:boundary]


class DefaultContextCompactor(ContextCompactor):
    def __init__(self, llm: LLMClient, *, max_persisted_summaries: int = 3) -> None:
        if max_persisted_summaries < 1:
            raise ValueError("max_persisted_summaries must be positive")
        self._llm = llm
        self._max_persisted_summaries = max_persisted_summaries

    def estimate_tokens(self, text: str) -> int:
        return estimate_tokens(text)

    def should_compact(
        self,
        profile: BotProfile,
        messages: Sequence[NormalizedMessage],
        summaries: Sequence[ContextSummary] = (),
    ) -> bool:
        settings = profile.compaction
        if not settings.enabled or len(messages) <= settings.keep_recent_messages:
            return False
        ordered, uncovered = _merge_context(summaries, messages, settings.max_persisted_summaries)
        if len(uncovered) <= settings.keep_recent_messages:
            return False
        estimated = estimate_tokens(profile.persona_prompt) + sum(
            estimate_tokens(summary.summary_text) for summary in ordered
        )
        estimated += sum(map(_message_cost, uncovered))
        if len(uncovered) >= profile.ring_buffer_size:
            return True
        return estimated >= settings.trigger_tokens

    async def compact(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
    ) -> ContextSummary | None:
        outcome = await self.compact_with_outcome(profile, group_id, messages, existing_summaries)
        return outcome.summary

    async def compact_with_outcome(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
    ) -> CompactionOutcome:
        settings = profile.compaction
        if not settings.enabled:
            return CompactionOutcome(status="skipped", reason="disabled")
        summaries, uncovered = _merge_context(
            existing_summaries, messages, settings.max_persisted_summaries
        )
        to_summarize = uncovered[: -settings.keep_recent_messages]
        return await self._summarize(profile, group_id, summaries, to_summarize, epoch=False)

    def should_compact_epoch(
        self,
        profile: BotProfile,
        messages: Sequence[NormalizedMessage],
        summaries: Sequence[ContextSummary] = (),
    ) -> bool:
        ordered, uncovered = _merge_epoch_context(
            summaries, messages, profile.compaction.max_persisted_summaries
        )
        return bool(_epoch_chunk(profile, ordered, uncovered, force=False))

    async def compact_epoch(
        self,
        profile: BotProfile,
        group_id: int,
        messages: Sequence[NormalizedMessage],
        existing_summaries: Sequence[ContextSummary] = (),
        *,
        force: bool = False,
    ) -> CompactionOutcome:
        """Summarize one M0 prefix and expose the exact evicted block on success."""
        summaries, uncovered = _merge_epoch_context(
            [
                summary
                for summary in existing_summaries
                if summary.bot_id == profile.bot_id and summary.group_id == group_id
            ],
            [
                message
                for message in messages
                if message.bot_id == profile.bot_id
                and message.group_id == group_id
                and not message.is_kairos_notice
            ],
            profile.compaction.max_persisted_summaries,
        )
        chunk = _epoch_chunk(profile, summaries, uncovered, force=force)
        return await self._summarize(profile, group_id, summaries[-1:], chunk, epoch=True)

    async def _summarize(
        self,
        profile: BotProfile,
        group_id: int,
        summaries: Sequence[ContextSummary],
        to_summarize: list[NormalizedMessage],
        *,
        epoch: bool,
    ) -> CompactionOutcome:
        if not to_summarize:
            return CompactionOutcome(status="skipped", reason="no_old_context")
        model_key = profile.worker_model_key
        if model_key is None:
            _log.warning("context_summary_model_missing", bot_id=profile.bot_id, group_id=group_id)
            return CompactionOutcome(status="skipped", reason="worker_model_missing")

        settings = profile.compaction
        max_attempts = settings.max_retries
        target = settings.target_summary_tokens
        history = "\n".join(
            f"截至 m{summary.covered_until_msg_id}：{summary.summary_text}" for summary in summaries
        )
        dialogue = "\n".join(
            f"[m{message.msg_id}] {message.sender_alias}：{message.content}"
            for message in to_summarize
        )
        instruction = "\n\n".join(
            filter(
                None,
                (
                    format_system_rules(profile.system_rules.l4a),
                    f"总结新增群聊。已有摘要仅作背景。只输出摘要正文，最多 {target} tokens。",
                ),
            )
        )
        source = ChatMessage(
            role="user", content=f"已有摘要：\n{history}\n\n新增群聊：\n{dialogue}"
        )
        reason = ""
        for attempt in range(1, max_attempts + 1):
            constraint = ""
            if attempt > 1:
                constraint = f"\n第 {attempt} 次尝试。严格精简至 {target} tokens 以内。"
            try:
                reply = await self._llm.chat_completion(
                    model_key,
                    [ChatMessage(role="system", content=instruction + constraint), source],
                    session_id=f"{profile.bot_id}:{group_id}:summary",
                    max_tokens=target,
                )
            except Exception as exc:  # noqa: BLE001 - Worker adapter failures follow the retry policy.
                _log.warning(
                    "context_summary_failed",
                    bot_id=profile.bot_id,
                    group_id=group_id,
                    attempt=attempt,
                    error_type=type(exc).__name__,
                )
                reason = "request_failed"
                continue

            text = reply.content.strip()
            tokens = estimate_tokens(text)
            if not tokens or tokens > target:
                reason = "empty_summary" if not tokens else "summary_over_target"
                continue

            tail = to_summarize[-1]
            summary = ContextSummary(
                bot_id=profile.bot_id,
                group_id=group_id,
                summary_text=text,
                covered_until_msg_id=tail.last_msg_id,
                covered_until_at=(
                    max(_utc(message.latest_at) for message in to_summarize)
                    if epoch
                    else tail.latest_at
                ),
                token_estimate=tokens,
                created_at=datetime.now(UTC),
                uses_receipt_order=epoch,
            )
            return CompactionOutcome(
                status="succeeded",
                summary=summary,
                evicted_messages=to_summarize if epoch else [],
                attempts=attempt,
            )

        return CompactionOutcome(
            status="reset_required",
            attempts=max_attempts,
            reason=reason,
        )

    def merge_restored_context(
        self, summaries: Sequence[ContextSummary], messages: Sequence[NormalizedMessage]
    ) -> tuple[list[ContextSummary], list[NormalizedMessage]]:
        if any(summary.uses_receipt_order for summary in summaries):
            return _merge_epoch_context(summaries, messages, self._max_persisted_summaries)
        return _merge_context(summaries, messages, self._max_persisted_summaries)
