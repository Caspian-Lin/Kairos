"""Build and maintain a per-bot set of QQ reaction candidates."""

import asyncio
import json
import re
import unicodedata
from collections import defaultdict, deque
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import structlog

from kairos.config import EmojiCatalogConfig
from kairos.models import EmojiCatalogEntry, EmojiLikeNoticeEvent, GroupEmojiStats
from kairos.protocols import EmojiCatalogStore, GroupEmojiStatsStore

_log = structlog.get_logger(__name__)
_UNSEEN = datetime.min.replace(tzinfo=UTC)
_MOODS = {
    "开心": "笑 喜 乐 逗 萌 调皮 doge 滑稽 偷笑 哈哈 得意 喵",
    "吃瓜": "吃瓜 围观 托腮 暗中观察 摸鱼 看戏 斜眼",
    "鼓励": "赞 鼓掌 拍手 加油 胜利 庆祝 奋斗 厉害 打call 崇拜 拜谢 牛",
    "关心": "爱 心 抱 玫瑰 亲 可怜 比心 贴贴 暖",
    "疑问": "问 惊 奇 哦哟 懵 晕 惊讶",
    "难过": "泪 哭 失落 委屈 衰 骷髅 心碎",
    "尴尬": "汗 尬 无奈 微笑 敲打 辣眼睛 糗 哈欠",
    "日常": "咖啡 挥手 握手 睡 嘘 蛋糕 汪",
}
# Verified QQ system faces with visual/social usage captions (ordered highest-priority first per mood).
_SYSTEM_SEED: tuple[tuple[str, str, str, str], ...] = (
    # Top priority core set (always fits within inject_limit=20 across 8 moods)
    ("182", "笑哭", "开心", "笑出眼泪，觉得特别好笑或哭笑不得"),
    ("76", "👍 赞", "鼓励", "竖大拇指，干脆认可、点赞、夸做得好"),
    ("66", "❤️ 爱心", "关心", "红心，喜欢、认可、暖心支持"),
    ("271", "吃瓜", "吃瓜", "嘴叼西瓜围观看戏，吃瓜凑热闹、围观名场面"),
    ("268", "问号脸", "疑问", "满头问号，一脸懵逼、没看懂或反问"),
    ("10", "尴尬", "尴尬", "擦汗发窘，场面尴尬或一时语塞"),
    ("9", "大哭", "难过", "张嘴大哭，强烈破防、崩溃或夸张诉苦"),
    ("60", "咖啡", "日常", "一杯热咖啡，摸鱼、提神、日常闲聊"),
    # Second wave high-frequency QQ reactions
    ("179", "doge", "开心", "柴犬斜眼笑，玩梗、反讽、轻松开玩笑"),
    ("99", "鼓掌", "鼓励", "拍手叫好，捧场、祝贺、佩服"),
    ("49", "拥抱", "关心", "张臂拥抱，安慰、鼓励或表达温暖"),
    ("178", "斜眼笑", "吃瓜", "经典斜眼滑稽笑，懂的都懂、玩梗、吃瓜调侃"),
    ("32", "疑问", "疑问", "挠头疑惑，表示不解或追问原因"),
    ("14", "微笑", "尴尬", "经典死鱼眼微笑，常带礼貌假笑或微妙无语/吐槽，慎用于纯开心"),
    ("5", "流泪", "难过", "眼角挂泪，轻微委屈、心疼或感动"),
    ("39", "再见", "日常", "挥手道别，告别或带点调侃式“告辞”"),
    # Third wave expressive QQ reactions
    ("13", "😁 呲牙", "开心", "露齿大笑，纯开心、夸人或聊得来"),
    ("315", "加油", "鼓励", "握拳打气，鼓励坚持、祝顺利"),
    ("319", "比心", "关心", "手指比心，表达感谢、喜欢与友好"),
    ("285", "摸鱼", "吃瓜", "摸鱼咸鱼，上班上学偷懒、摆烂躺平"),
    ("34", "晕", "疑问", "眼冒金星，被绕晕、信息量过大或无力吐槽"),
    ("38", "敲打", "尴尬", "举锤敲头，善意吐槽、提醒醒醒或纠正"),
    ("36", "衰", "难过", "头顶乌云，倒霉、踩坑或无奈认栽"),
    ("277", "汪汪", "日常", "小狗头，卖萌附和、凑热闹"),
    # Extended repertoire (available when inject_limit > 24 or observed/verified)
    ("281", "无眼笑", "开心", "眯眼大笑，真心乐了、轻松好笑"),
    ("320", "庆祝", "鼓励", "拉礼花庆祝，恭喜成功、好消息"),
    ("63", "🌹 玫瑰", "关心", "红玫瑰，感谢、赞美或友好示好"),
    ("212", "托腮", "吃瓜", "托腮思考，若有所思、安静观察或等待下文"),
    ("100", "糗大了", "尴尬", "脸红出糗，翻车、社死或自嘲"),
    ("53", "蛋糕", "日常", "生日蛋糕，祝贺生日或喜事"),
    ("20", "偷笑", "开心", "捂嘴窃喜，憋笑、看穿小心思或调侃"),
    ("79", "✌️ 胜利", "鼓励", "比耶，成功、搞定、达成小目标"),
    ("265", "辣眼睛", "尴尬", "捂眼不忍直视，看到抽象内容或离谱操作"),
    ("104", "哈欠", "日常", "打哈欠，犯困、深夜熬夜或觉得无聊"),
    ("21", "可爱", "开心", "眨眼卖萌，撒娇、夸赞可爱或柔和语气"),
    ("297", "拜谢", "鼓励", "抱拳拜谢，诚恳道谢、佩服大佬"),
    ("175", "阴险", "开心", "坏笑眯眼，腹黑调侃、看热闹不嫌事大"),
    ("311", "打call", "鼓励", "挥荧光棒应援，热烈支持、起哄叫好"),
    ("272", "滑稽", "开心", "经典滑稽表情，抖机灵、调侃、不正经"),
    ("318", "崇拜", "鼓励", "星星眼崇拜，惊叹厉害、膜拜高手"),
    ("307", "喵喵", "开心", "小猫头，可爱附和、轻松玩梗"),
)
_UNICODE_SEED: tuple[tuple[str, str, str, str], ...] = (
    ("😂", "笑哭", "开心", "笑出眼泪，非常搞笑或哭笑不得"),
    ("😊", "微笑", "开心", "真诚温和微笑，友善认可"),
    ("👍", "赞", "鼓励", "竖大拇指点赞，简洁认可"),
    ("🎉", "庆祝", "鼓励", "礼花筒，祝贺好消息或达成目标"),
    ("👏", "鼓掌", "鼓励", "拍手捧场，赞赏与鼓励"),
    ("💓", "爱心", "关心", "跳动红心，喜欢、感谢或暖心"),
    ("😭", "大哭", "难过", "嚎啕大哭，破防、心疼或搞笑到哭"),
    ("😓", "流汗", "尴尬", "冷汗尴尬，无奈或轻微社死"),
    ("❔", "问号", "疑问", "问号，疑惑不解"),
    ("☕", "咖啡", "日常", "热咖啡，日常闲聊、提神或摸鱼"),
    ("🍉", "吃瓜", "吃瓜", "西瓜，吃瓜围观看戏"),
    ("👀", "暗中观察", "吃瓜", "双眼斜看，默默围观、等待后续"),
)
_BUILT_IN_QQ_IDS = {code for code, _, _, _ in _SYSTEM_SEED}
_QQ_FACE_NAMES = {code: name for code, name, _, _ in _SYSTEM_SEED}
_QQ_FACE_CAPTIONS = {code: caption for code, _, _, caption in _SYSTEM_SEED}
_UNICODE_CAPTIONS = {str(ord(glyph)): caption for glyph, _, _, caption in _UNICODE_SEED}
_CURATED_FACES = {
    "49": ("抱抱", "张臂安慰", "忌强求亲近"),
    "76": ("赞", "竖拇指认可", "忌坏消息"),
    "182": ("笑哭", "笑出眼泪", "忌笑求助"),
    "66": ("爱心", "红心支持", "忌冒昧示爱"),
    "99": ("鼓掌", "拍手叫好", "忌喝倒彩"),
    "315": ("加油", "握拳打气", "忌催促"),
    "320": ("庆祝", "礼花贺喜", "忌幸灾乐祸"),
    "319": ("比心", "手指比心道谢", "忌敷衍冲突"),
    "5": ("流泪", "挂泪心疼", "忌夸张取乐"),
    "60": ("咖啡", "热咖啡聊日常", "忌搪塞求助"),
    "271": ("吃瓜", "叼西瓜围观梗", "忌窥私"),
    "268": ("问号", "满头问号求解", "忌轻蔑"),
    "10": ("尴尬", "擦汗自嘲", "忌让人难堪"),
    "179": ("doge", "柴犬斜眼玩梗", "忌真诚安慰"),
}
_CURATED_KEYS = tuple((code, "1") for code in _CURATED_FACES)
_HIGH_RISK_KEYS = {("14", "1"), ("39", "1"), ("38", "1"), ("175", "1")}
_OPAQUE_LABEL = re.compile(r"(?:(?:QQ\s*)?表情\s*)?\d+", re.IGNORECASE)


def describe_qq_face(face_id: object) -> str | None:
    """Return a concise readable label for a QQ system face ID when known."""
    code = _code(face_id)
    if code is None:
        return None
    return _QQ_FACE_NAMES.get(code)


def _decode_unicode_emoji(emoji_id: str) -> tuple[str, str, str] | None:
    try:
        codepoint = int(emoji_id)
        if not (0x2000 <= codepoint <= 0x10FFFF):
            return None
        glyph = chr(codepoint)
        uname = unicodedata.name(glyph, "").lower()
    except (ValueError, OverflowError):
        return None
    if not uname:
        return glyph, "其他", f"Unicode 表情 {glyph}"
    label = f"{glyph} {uname}"[:80]
    caption = _UNICODE_CAPTIONS.get(emoji_id) or f"Unicode 表情 {glyph}（{uname}）"
    return label, _mood(label), caption


def enrich_emoji_entry(entry: EmojiCatalogEntry) -> EmojiCatalogEntry:
    """Fill missing caption or readable Unicode name on catalog entries."""
    updates: dict[str, str] = {}
    if entry.emoji_type == "2" and (
        entry.name.startswith("QQ 表情 ") or not entry.caption or not entry.mood
    ):
        decoded = _decode_unicode_emoji(entry.emoji_id)
        if decoded is not None:
            label, mood, caption = decoded
            if entry.name.startswith("QQ 表情 "):
                updates["name"] = label
            if not entry.mood:
                updates["mood"] = mood
            if not entry.caption:
                updates["caption"] = caption
    elif entry.emoji_type == "1":
        if entry.emoji_id in _CURATED_FACES:
            alias, caption, avoid = _CURATED_FACES[entry.emoji_id]
            updates.update(alias=alias, caption=caption, avoid=avoid)
        if entry.name.startswith("QQ 表情 ") and entry.emoji_id in _QQ_FACE_NAMES:
            updates["name"] = _QQ_FACE_NAMES[entry.emoji_id]
        if not entry.caption and entry.emoji_id in _QQ_FACE_CAPTIONS:
            updates["caption"] = _QQ_FACE_CAPTIONS[entry.emoji_id]
        if not entry.mood:
            updates["mood"] = _mood(updates.get("name", entry.name))
    if not entry.caption and "caption" not in updates:
        mood_hint = updates.get("mood", entry.mood) or "日常"
        updates["caption"] = f"{updates.get('name', entry.name)}（{mood_hint}）"
    return entry.model_copy(update=updates) if updates else entry


type EmojiKey = tuple[str, str]
type ReactionTarget = tuple[str, str, str]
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


def _entry_names(entry: EmojiCatalogEntry) -> set[str]:
    names = {entry.name.casefold()}
    if entry.alias:
        names.add(entry.alias.casefold())
    glyph, _, description = entry.name.partition(" ")
    if description and glyph and unicodedata.category(glyph[0]) == "So":
        names.update((glyph, description.casefold()))
    return names


def _feedback_score(stats: GroupEmojiStats) -> int:
    return (
        stats.human_use_count
        + 2 * stats.positive_feedback_count
        - 3 * stats.negative_feedback_count
    )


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
            caption=(row["caption"].strip()[:160] if isinstance(row.get("caption"), str) else ""),
            alias=(row["alias"].strip()[:40] if isinstance(row.get("alias"), str) else ""),
            avoid=(row["avoid"].strip()[:120] if isinstance(row.get("avoid"), str) else ""),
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
    for emoji_id, name, mood, caption in _SYSTEM_SEED:
        seed = EmojiCatalogEntry(
            emoji_id=emoji_id, name=name, mood=mood, caption=caption, verified=True
        )
        entries[_key(seed)] = seed
    for emoji, name, mood, caption in _UNICODE_SEED:
        seed = EmojiCatalogEntry(
            emoji_id=str(ord(emoji)),
            emoji_type="2",
            name=f"{emoji} {name}",
            mood=mood,
            caption=caption,
            source="unicode",
            verified=True,
        )
        entries[_key(seed)] = seed
    return EmojiIndex(
        [enrich_emoji_entry(entry) for key, entry in entries.items() if key not in indexed.removed],
        indexed.removed,
    )


class EmojiCatalogManager:
    """Prefer verified reactions and learn from actual OneBot notices and receipts."""

    def __init__(
        self, bot_id: str, config: EmojiCatalogConfig, store: EmojiCatalogStore | None = None
    ) -> None:
        self.bot_id = bot_id
        self._config = config
        self._store = store
        self._stats_store = store if isinstance(store, GroupEmojiStatsStore) else None
        self._lock = asyncio.Lock()
        seed = _seed_catalog(config)
        self._entries = {_key(entry): entry for entry in seed.entries}
        self._removed = seed.removed
        self._group_stats: dict[int, dict[EmojiKey, GroupEmojiStats]] = defaultdict(dict)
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
                    (_key(entry), self._restore_entry(entry))
                    for entry in entries
                    if _key(entry) not in self._removed
                )
                self._refresh_at = _UNSEEN
                if self._stats_store is not None:
                    try:
                        stats = await self._stats_store.load_group_emoji_stats(self.bot_id)
                    except Exception as error:  # noqa: BLE001 - Keep using local statistics.
                        _log.warning(
                            "group_emoji_stats_load_failed", error_type=type(error).__name__
                        )
                    else:
                        for row in stats:
                            self._group_stats[row.group_id][row.emoji_id, row.emoji_type] = row
            self._loaded = True

    def _restore_entry(self, entry: EmojiCatalogEntry) -> EmojiCatalogEntry:
        if seed := self._entries.get(_key(entry)):
            entry = entry.model_copy(
                update={"alias": seed.alias, "avoid": seed.avoid, "caption": seed.caption}
            )
        return enrich_emoji_entry(entry)

    def group_whitelist(
        self, group_id: int, *, limit: int = 16, excluded_keys: Collection[EmojiKey] = ()
    ) -> tuple[EmojiCatalogEntry, ...]:
        instant = datetime.now(UTC)
        limit = min(limit, 18)
        stats = self._group_stats.get(group_id, {})

        def eligible(key: EmojiKey) -> bool:
            entry = self._entries.get(key)
            feedback = stats.get(key)
            return bool(
                entry
                and self.reaction_label(key)
                and entry.caption
                and key not in _HIGH_RISK_KEYS
                and key not in excluded_keys
                and (entry.cooldown_until is None or entry.cooldown_until <= instant)
                and not (
                    feedback
                    and feedback.negative_feedback_count >= 2
                    and _feedback_score(feedback) <= 0
                )
            )

        core = [self._entries[key] for key in _CURATED_KEYS if eligible(key)]
        names = {(entry.alias or entry.name).casefold() for entry in core}
        learned: list[EmojiCatalogEntry] = []
        learned_limit = min(6, max(0, limit - min(len(core), 12, max(0, limit - 4))))
        for key, row in sorted(
            stats.items(), key=lambda item: (-_feedback_score(item[1]), item[0])
        ):
            if len(learned) >= learned_limit:
                break
            if key in _CURATED_KEYS or row.human_use_count < 2 or not eligible(key):
                continue
            entry = self._entries[key]
            label = (entry.alias or entry.name).casefold()
            if label not in names:
                learned.append(entry)
                names.add(label)
        return (*core[: max(0, limit - len(learned))], *learned)

    def resolve_reaction_token(
        self, group_id: int, token: str, *, whitelist: Collection[EmojiCatalogEntry] | None = None
    ) -> EmojiCatalogEntry | None:
        token = token.strip().casefold()
        sources: tuple[Collection[EmojiCatalogEntry], ...]
        if whitelist is None:
            preferred = self.group_whitelist(group_id, limit=self._config.whitelist_limit)
            sources = (preferred, self._entries.values())
        else:
            sources = (whitelist,)
        for entries in sources:
            for entry in entries:
                if token == entry.emoji_id or token == (entry.alias or entry.name).casefold():
                    return entry
            for entry in entries:
                if token in _entry_names(entry):
                    return entry
        return None

    def reaction_label(self, key: EmojiKey) -> str | None:
        entry = self._entries.get(key)
        if entry is not None:
            name = (entry.alias or entry.name).strip()
            if name and not _OPAQUE_LABEL.fullmatch(name):
                return name
        return None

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
            await self._observe_entry(key, now or datetime.now(UTC))

    async def _observe_entry(self, key: EmojiKey, instant: datetime) -> None:
        entry = self._entries.get(key)
        if entry is None:
            entry = enrich_emoji_entry(
                EmojiCatalogEntry(
                    emoji_id=key[0], emoji_type=key[1], name=f"QQ 表情 {key[0]}", source="observed"
                )
            )
        await self._save(entry.model_copy(update={"verified": True, "last_seen_at": instant}))

    async def observe_group_reaction(
        self,
        group_id: int,
        notice: EmojiLikeNoticeEvent,
        *,
        bot_reacted_targets: Collection[ReactionTarget] = (),
    ) -> None:
        key = notice.emoji_key
        if not notice.is_add or notice.user_qq == notice.self_id or _code(key[0]) is None:
            return
        instant = datetime.now(UTC)
        async with self._lock:
            if key not in self._removed:
                await self._observe_entry(key, instant)
            await self._increment_stats(
                GroupEmojiStats(
                    group_id=group_id,
                    emoji_id=key[0],
                    emoji_type=key[1],
                    human_use_count=1,
                    positive_feedback_count=int((notice.message_id, *key) in bot_reacted_targets),
                    last_used_at=instant,
                )
            )

    async def record_bot_reaction(self, group_id: int, emoji_id: str, emoji_type: str) -> None:
        async with self._lock:
            await self._increment_stats(
                GroupEmojiStats(
                    group_id=group_id,
                    emoji_id=emoji_id,
                    emoji_type=emoji_type,
                    bot_use_count=1,
                    last_used_at=datetime.now(UTC),
                )
            )

    async def record_reaction_feedback(
        self, group_id: int, emoji_id: str, emoji_type: str, *, positive: bool
    ) -> None:
        async with self._lock:
            await self._increment_stats(
                GroupEmojiStats(
                    group_id=group_id,
                    emoji_id=emoji_id,
                    emoji_type=emoji_type,
                    positive_feedback_count=int(positive),
                    negative_feedback_count=int(not positive),
                )
            )

    async def _increment_stats(self, delta: GroupEmojiStats) -> None:
        stats = self._group_stats[delta.group_id]
        key = delta.emoji_id, delta.emoji_type
        current = stats.get(key)
        if current is None:
            stats[key] = delta
        else:
            current.human_use_count += delta.human_use_count
            current.bot_use_count += delta.bot_use_count
            current.positive_feedback_count += delta.positive_feedback_count
            current.negative_feedback_count += delta.negative_feedback_count
            if delta.last_used_at is not None:
                current.last_used_at = max(current.last_used_at or _UNSEEN, delta.last_used_at)
        if self._stats_store is not None:
            try:
                await self._stats_store.increment_group_emoji_stats(self.bot_id, delta)
            except Exception as error:  # noqa: BLE001 - Keep learning in memory.
                _log.warning("group_emoji_stats_save_failed", error_type=type(error).__name__)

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
