"""Build and maintain a per-bot set of QQ reaction candidates."""

import asyncio
import json
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import structlog

from kairos.config import EmojiCatalogConfig
from kairos.models import EmojiCatalogEntry, EmojiLikeNoticeEvent
from kairos.protocols import EmojiCatalogStore

_log = structlog.get_logger(__name__)
_UNSEEN = datetime.min.replace(tzinfo=UTC)
_MOODS = {
    "开心": "笑 喜 乐 逗 萌 调皮 doge",
    "鼓励": "赞 鼓掌 拍手 加油 胜利 庆祝 奋斗 厉害",
    "关心": "爱 心 抱 玫瑰 亲 可怜",
    "疑问": "问 惊 奇 哦哟",
    "难过": "泪 哭 失落 委屈",
    "尴尬": "汗 尬 无奈",
    "日常": "咖啡 挥手 握手 睡 嘘",
}
# A small cold-start set from the site's existing reactions and QQ's documented repertoire.
_SYSTEM_SEED = (
    ("13", "😁 呲牙", "开心"),
    ("14", "微笑", "开心"),
    ("9", "大哭", "难过"),
    ("10", "尴尬", "尴尬"),
    ("32", "疑问", "疑问"),
    ("39", "再见", "日常"),
    ("49", "拥抱", "关心"),
    ("60", "咖啡", "日常"),
    ("63", "🌹 玫瑰", "关心"),
    ("66", "❤️ 爱心", "关心"),
    ("76", "👍 赞", "鼓励"),
    ("79", "✌️ 胜利", "鼓励"),
    ("99", "鼓掌", "鼓励"),
    ("182", "笑哭", "开心"),
    ("268", "问号脸", "疑问"),
    ("315", "加油", "鼓励"),
    ("320", "庆祝", "鼓励"),
)
_UNICODE_SEED = (
    ("😂", "笑哭", "开心"),
    ("😊", "微笑", "开心"),
    ("👍", "赞", "鼓励"),
    ("🎉", "庆祝", "鼓励"),
    ("👏", "鼓掌", "鼓励"),
    ("💓", "爱心", "关心"),
    ("😭", "大哭", "难过"),
    ("😓", "流汗", "尴尬"),
    ("❔", "问号", "疑问"),
    ("☕", "咖啡", "日常"),
)
_BUILT_IN_QQ_IDS = {code for code, _, _ in _SYSTEM_SEED}

type EmojiKey = tuple[str, str]
type IndexSource = Literal["qface", "napcat"]


@dataclass(slots=True)
class EmojiIndex:
    entries: list[EmojiCatalogEntry]
    removed: set[EmojiKey]


def _code(value: object) -> str | None:
    if type(value) is int or isinstance(value, str):
        code = str(value).strip()
        if code.isascii() and code.isdigit() and len(code) <= 12:
            return code
    return None


def _qq_type(emoji_id: str, explicit: object = None) -> str:
    value = _code(explicit)
    # NapCat uses short decimal IDs for QQ faces and decimal code points for Unicode.
    if value is not None and value in {"1", "2"}:
        return value
    return "2" if len(emoji_id) > 3 else "1"


def _mood(name: str) -> str:
    return next(
        (mood for mood, words in _MOODS.items() if any(word in name for word in words.split())),
        "其他",
    )


def _key(entry: EmojiCatalogEntry) -> EmojiKey:
    return entry.emoji_id, entry.emoji_type


def parse_emoji_index(payload: object, *, source: IndexSource = "qface") -> EmojiIndex:
    """Parse QFace map/array indexes and local QQNT face definitions."""
    rows = payload
    removed: set[EmojiKey] = set()
    if isinstance(payload, dict):
        for label in ("emojis", "sysface", "faces"):
            if label in payload:
                rows = payload[label]
                break
        if source == "qface" and isinstance(blocked := payload.get("removed_emoji_keys"), list):
            for row in blocked:
                if isinstance(row, dict) and (code := _code(row.get("emoji_id"))) is not None:
                    removed.add((code, _qq_type(code, row.get("emoji_type"))))
    if not isinstance(rows, (dict, list)):
        return EmojiIndex([], removed)
    items = rows.items() if isinstance(rows, dict) else ((None, row) for row in rows)
    entries = {}
    for key, row in items:
        if not isinstance(row, dict):
            continue
        emoji_id = next(
            (
                code
                for value in (
                    row.get("emoji_id"),
                    row.get("emojiId"),
                    row.get("QSid"),
                    row.get("id"),
                    key,
                )
                if (code := _code(value)) is not None
            ),
            None,
        )
        declared_type = row.get("emoji_type")
        if emoji_id is None:
            # QFace and QQNT store Unicode IDs as glyphs, with a decimal QQ code beside them.
            emoji_id = _code(row.get("qcid")) or _code(row.get("QCid"))
            declared_type = "2"
        if emoji_id is None:
            continue
        emoji_type = _qq_type(emoji_id, declared_type)
        if row.get("removed") is True:
            if source == "qface":
                removed.add((emoji_id, emoji_type))
            continue
        name = row.get("name") or row.get("describe") or row.get("QDes")
        if not isinstance(name, str) or not (name := " ".join(name.strip(" /").split())[:80]):
            continue
        mood = row.get("mood")
        defined_source: IndexSource = source
        if row.get("source") == "napcat":
            defined_source = "napcat"
        entry = EmojiCatalogEntry(
            emoji_id=emoji_id,
            emoji_type=emoji_type,
            name=name,
            mood=mood.strip()[:40] if isinstance(mood, str) and mood.strip() else _mood(name),
            source=defined_source,
        )
        entries[_key(entry)] = entry
    return EmojiIndex([entry for key, entry in entries.items() if key not in removed], removed)


def load_emoji_index(path: Path, *, source: IndexSource = "qface") -> EmojiIndex:
    return parse_emoji_index(json.loads(path.read_text(encoding="utf-8-sig")), source=source)


def _seed_catalog(config: EmojiCatalogConfig) -> EmojiIndex:
    try:
        indexed = load_emoji_index(Path(config.qface_index_path))
    except FileNotFoundError:
        indexed = EmojiIndex([], set())
    except (OSError, ValueError, RecursionError) as error:
        _log.warning("emoji_index_unavailable", error_type=type(error).__name__)
        indexed = EmojiIndex([], set())
    entries = {_key(entry): entry for entry in indexed.entries}
    for emoji_id, name, mood in _SYSTEM_SEED:
        seed = EmojiCatalogEntry(emoji_id=emoji_id, name=name, mood=mood, verified=True)
        entries[_key(seed)] = seed
    for emoji, name, mood in _UNICODE_SEED:
        seed = EmojiCatalogEntry(
            emoji_id=str(ord(emoji)),
            emoji_type="2",
            name=f"{emoji} {name}",
            mood=mood,
            source="unicode",
            verified=True,
        )
        entries[_key(seed)] = seed
    return EmojiIndex(
        [entry for key, entry in entries.items() if key not in indexed.removed], indexed.removed
    )


class EmojiCatalogManager:
    """Prefer verified reactions and learn from actual OneBot notices and receipts."""

    def __init__(
        self, bot_id: str, config: EmojiCatalogConfig, store: EmojiCatalogStore | None = None
    ) -> None:
        self.bot_id = bot_id
        self._config = config
        self._store = store
        self._lock = asyncio.Lock()
        seed = _seed_catalog(config)
        self._entries = {_key(entry): entry for entry in seed.entries}
        self._removed = seed.removed
        self._loaded = False
        self._refresh_at = _UNSEEN
        self._candidate_keys: tuple[EmojiKey, ...] = ()

    async def initialize(self) -> None:
        """Restore learned and cooling entries after restart."""
        async with self._lock:
            if not self._loaded and self._store is not None:
                try:
                    entries = await self._store.load_emoji_catalog(self.bot_id)
                except Exception as error:  # noqa: BLE001 - Keep the local seed usable.
                    _log.warning("emoji_catalog_load_failed", error_type=type(error).__name__)
                    return
                self._entries.update(
                    (_key(entry), entry) for entry in entries if _key(entry) not in self._removed
                )
                self._refresh_at = _UNSEEN
            self._loaded = True

    def candidates(self, *, now: datetime | None = None) -> tuple[EmojiCatalogEntry, ...]:
        instant = now or datetime.now(UTC)
        if instant < self._refresh_at:
            return tuple(self._entries[key] for key in self._candidate_keys)

        buckets: dict[str, deque[EmojiCatalogEntry]] = defaultdict(deque)
        refresh_at = instant + timedelta(hours=self._config.refresh_interval_hours)
        ordered = sorted(
            self._entries.values(), key=lambda entry: entry.last_seen_at or _UNSEEN, reverse=True
        )
        for entry in ordered:
            if not entry.verified:
                continue
            if entry.cooldown_until is not None and entry.cooldown_until > instant:
                refresh_at = min(refresh_at, entry.cooldown_until)
            else:
                buckets[entry.mood or "其他"].append(entry)

        result: list[EmojiCatalogEntry] = []
        while buckets and len(result) < self._config.inject_limit:
            for mood in tuple(buckets):
                result.append(buckets[mood].popleft())
                if not buckets[mood]:
                    del buckets[mood]
                if len(result) == self._config.inject_limit:
                    break
        self._candidate_keys = tuple(_key(entry) for entry in result)
        self._refresh_at = refresh_at
        return tuple(result)

    def candidate_source(self, entry: EmojiCatalogEntry) -> str:
        if (
            entry.source == "qface"
            and entry.emoji_type == "1"
            and entry.emoji_id in _BUILT_IN_QQ_IDS
        ):
            return "built_in_qq"
        return entry.source

    async def observe(self, notice: EmojiLikeNoticeEvent, *, now: datetime | None = None) -> None:
        emoji_id = _code(notice.emoji_id)
        if not notice.is_add or notice.user_qq == notice.self_id or emoji_id is None:
            return
        key = (emoji_id, _qq_type(emoji_id, notice.emoji_type))
        if key in self._removed:
            return
        async with self._lock:
            entry = self._entries.get(key) or EmojiCatalogEntry(
                emoji_id=key[0],
                emoji_type=key[1],
                name=f"QQ 表情 {key[0]}",
                source="observed",
            )
            await self._save(
                entry.model_copy(
                    update={"verified": True, "last_seen_at": now or datetime.now(UTC)}
                )
            )

    async def record_result(
        self,
        emoji_id: str,
        emoji_type: str | None = None,
        *,
        success: bool,
        now: datetime | None = None,
    ) -> None:
        """Cool an entry down after two consecutive rejected sends."""
        async with self._lock:
            entry = self._entries.get((emoji_id, _qq_type(emoji_id, emoji_type)))
            if entry is None:
                return
            instant = now or datetime.now(UTC)
            failures = 0 if success else entry.consecutive_failures + 1
            cooldown = (
                instant + timedelta(days=self._config.fail_cooldown_days) if failures >= 2 else None
            )
            await self._save(
                entry.model_copy(
                    update={
                        "verified": entry.verified or success,
                        "last_seen_at": instant if success else entry.last_seen_at,
                        "consecutive_failures": failures,
                        "cooldown_until": cooldown,
                    }
                )
            )

    async def _save(self, entry: EmojiCatalogEntry) -> None:
        key = _key(entry)
        previous = self._entries.get(key)
        self._entries[key] = entry
        if previous is None or (
            previous.verified != entry.verified or previous.cooldown_until != entry.cooldown_until
        ):
            self._refresh_at = _UNSEEN
        if self._store is not None:
            try:
                await self._store.save_emoji_catalog_entry(self.bot_id, entry)
            except Exception as error:  # noqa: BLE001 - Keep the in-process cooldown enforced.
                _log.warning("emoji_catalog_save_failed", error_type=type(error).__name__)
