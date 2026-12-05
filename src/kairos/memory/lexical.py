"""Tokenization, keyword extraction, and corpus-aware BM25F lexical scoring for memory recall."""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass

from kairos.models import NormalizedMessage

_COMPOUND_CODE = re.compile(r"[\u3400-\u9fff]{1,6}-[a-z0-9]{2,16}")
_TOKEN_PATTERN = re.compile(
    r"[a-z][a-z0-9_-]{1,31}|[0-9]+[a-z][a-z0-9_-]{0,31}|\d{3,8}|[\u3400-\u9fff]+"
)
_CJK_ONLY = re.compile(r"^[\u3400-\u9fff]+$")
_SPECIFIC_CODE = re.compile(r"^(?:(?=.*\d)(?=.*[a-z-])\S+|\d{3,8})$")

_BM25_K1 = 1.2
_BM25_B = 0.6
_META_WEIGHT = 1.5
_BODY_WEIGHT = 1.0
_TOPIC_WEIGHT = 0.40
_FUZZY_WEIGHT = 0.35
_BM25_NORM_SCALE = 1.30
_MIN_AVGDL = 6.0

_EN_STOP = frozenset(
    [
        "about",
        "all",
        "also",
        "and",
        "any",
        "are",
        "been",
        "but",
        "can",
        "could",
        "did",
        "doing",
        "done",
        "dont",
        "for",
        "from",
        "get",
        "got",
        "had",
        "has",
        "have",
        "hello",
        "here",
        "hey",
        "hi",
        "how",
        "into",
        "its",
        "just",
        "know",
        "let",
        "like",
        "maybe",
        "more",
        "need",
        "not",
        "now",
        "ok",
        "okay",
        "one",
        "our",
        "out",
        "really",
        "right",
        "said",
        "say",
        "see",
        "should",
        "some",
        "still",
        "sure",
        "than",
        "thank",
        "thanks",
        "that",
        "the",
        "their",
        "them",
        "then",
        "there",
        "these",
        "they",
        "think",
        "this",
        "too",
        "very",
        "want",
        "was",
        "well",
        "were",
        "what",
        "when",
        "which",
        "who",
        "will",
        "with",
        "would",
        "yeah",
        "yes",
        "you",
        "your",
    ]
)

_ZH_STOP_PHRASES = (
    # Greetings, acknowledgements, and chat opening fillers
    "不好意思",
    "可不可以",
    "不太清楚",
    "什么时候",
    "晚上好",
    "早上好",
    "中午好",
    "下午好",
    "大家好",
    "没问题",
    "可以的",
    "明白了",
    "辛苦了",
    "打扰了",
    "差不多",
    "是不是",
    "有没有",
    "能不能",
    "会不会",
    "为什么",
    "怎么样",
    "啥时候",
    "不知道",
    "不确定",
    "不好说",
    "想看看",
    "想去",
    "想问",
    "想看",
    "问一下",
    "说一下",
    "看一下",
    "查一下",
    "哈哈哈",
    "你好",
    "您好",
    "晚安",
    "早安",
    "拜拜",
    "再见",
    "收到",
    "明白",
    "好的",
    "好吧",
    "行吧",
    "嗯嗯",
    "哈哈",
    "嘿嘿",
    "呵呵",
    "谢谢",
    "感谢",
    "辛苦",
    "打扰",
    "准备",
    "开场",
    "提前",
    "到齐",
    "先等",
    # Discourse, modal, temporal, and question fillers
    "帮我",
    "帮忙",
    "请问",
    "顺便",
    "对了",
    "另外",
    "其实",
    "不过",
    "但是",
    "可是",
    "虽然",
    "如果",
    "要是",
    "只要",
    "因为",
    "所以",
    "然后",
    "接着",
    "而且",
    "并且",
    "或者",
    "还是",
    "不是",
    "就是",
    "只是",
    "好像",
    "似乎",
    "大概",
    "应该",
    "可能",
    "也许",
    "估计",
    "肯定",
    "一定",
    "必须",
    "需要",
    "想要",
    "打算",
    "开始",
    "继续",
    "已经",
    "曾经",
    "之前",
    "以前",
    "以后",
    "之后",
    "刚才",
    "刚刚",
    "现在",
    "目前",
    "今天",
    "昨天",
    "明天",
    "后天",
    "前天",
    "最近",
    "平时",
    "经常",
    "总是",
    "一直",
    "从来",
    "一下",
    "一点",
    "一些",
    "一样",
    "一起",
    "一般",
    "有点",
    "有些",
    "非常",
    "特别",
    "比较",
    "真的",
    "确实",
    "实在",
    "本来",
    "原本",
    "居然",
    "竟然",
    "怎么",
    "怎样",
    "为啥",
    "哪里",
    "哪儿",
    "哪个",
    "哪些",
    "多少",
    "几个",
    "什么",
    "是否",
    "记得",
    "忘了",
    "忘记",
    "知道",
    "觉得",
    "感觉",
    "认为",
    "以为",
    "听说",
    "看到",
    "看见",
    "听到",
    "说到",
    "提到",
    "告诉",
    "大家",
    "这个",
    "那个",
    "我们",
    "你们",
    "他们",
    "她们",
    "它们",
    "自己",
    "这里",
    "那里",
    "这边",
    "那边",
    "看看",
    "说说",
    "聊聊",
    "问问",
)

_ZH_STOP_PHRASE_SET = frozenset(_ZH_STOP_PHRASES)
_ZH_VERB_PREFIXES = frozenset("吃喝买看去想说聊玩找问查")
_ZH_STOP_CHARS = r"[我你他她它咱的得了着过是在和有也都就很呢吗吧啊呀哦嘛啦哇呗咯]"
_ZH_SPLIT = re.compile(
    "|".join(sorted(_ZH_STOP_PHRASES, key=len, reverse=True)) + "|" + _ZH_STOP_CHARS
)


def is_specific_code(term: str) -> bool:
    """Return True for numeric models, alphanumeric codes, or hyphenated code identifiers."""
    return bool(_SPECIFIC_CODE.match(term))


def _contains_term(text: str, term: str) -> bool:
    """Check whether text contains term, respecting ASCII word boundaries for pure words."""
    if not term or term not in text:
        return False
    if term.isascii() and term.isalpha():
        start = 0
        term_len = len(term)
        text_len = len(text)
        while True:
            pos = text.find(term, start)
            if pos == -1:
                return False
            before_ok = pos == 0 or not text[pos - 1].isascii() or not text[pos - 1].isalnum()
            after_pos = pos + term_len
            after_ok = (
                after_pos == text_len
                or not text[after_pos].isascii()
                or not text[after_pos].isalnum()
            )
            if before_ok and after_ok:
                return True
            start = pos + 1
    return True


def character_grams(text: str) -> set[str]:
    return {text[index : index + 2] for index in range(len(text) - 1)}


def _normalize_ascii_token(token: str) -> str:
    cleaned = token.strip("_-")
    if len(cleaned) < 2 or cleaned in _EN_STOP:
        return ""
    return cleaned


def _lexicon_split_cjk(
    span: str, lexicon: frozenset[str], max_lexicon_len: int
) -> tuple[list[str], list[str]]:
    """Greedily match known corpus terms inside a CJK span and return unmatched segments."""
    if not lexicon or len(span) < 2:
        return [], [span]
    matched: list[str] = []
    unmatched: list[str] = []
    index = 0
    buf_start = 0
    span_len = len(span)
    while index < span_len:
        found = ""
        upper = min(max_lexicon_len, span_len - index)
        for length in range(upper, 1, -1):
            candidate = span[index : index + length]
            if candidate in lexicon:
                found = candidate
                break
        if found:
            if index > buf_start:
                unmatched.append(span[buf_start:index])
            matched.append(found)
            index += len(found)
            buf_start = index
        else:
            index += 1
    if buf_start < span_len:
        unmatched.append(span[buf_start:])
    return matched, unmatched


def _emit_cjk_phrase_terms(phrase: str) -> Iterable[tuple[str, float]]:
    length = len(phrase)
    if length < 2:
        return
    if length == 3 and phrase[0] in _ZH_VERB_PREFIXES:
        yield phrase[1:3], 2.05
        yield phrase, 1.80
        yield phrase[0:2], 0.60
        return
    if length <= 8:
        yield phrase, 2.0
    if length == 3:
        yield phrase[0:2], 1.0
        yield phrase[1:3], 1.0
    elif length == 4:
        yield phrase[0:2], 1.0
        yield phrase[2:4], 1.0
        yield phrase[1:3], 0.55
    elif length > 4:
        boundary_starts = set(range(0, length - 1, 2))
        boundary_starts.add(length - 2)
        for start in range(length - 1):
            yield phrase[start : start + 2], 0.95 if start in boundary_starts else 0.50


def _weighted_terms(
    text: str,
    *,
    lexicon: frozenset[str] = frozenset(),
    max_lexicon_len: int = 0,
    max_chars: int = 512,
) -> Iterable[tuple[str, float]]:
    lowered = text[:max_chars].casefold()
    for match in _COMPOUND_CODE.findall(lowered):
        yield match, 2.4
    for token in _TOKEN_PATTERN.findall(lowered):
        if token.isascii():
            cleaned = _normalize_ascii_token(token)
            if cleaned:
                yield cleaned, 2.2 if is_specific_code(cleaned) else 2.0
            continue
        matched, remainders = _lexicon_split_cjk(token, lexicon, max_lexicon_len)
        for term in matched:
            yield term, 2.4
            if len(term) > 2:
                yield from _emit_cjk_phrase_terms(term)
        for remainder in remainders:
            for phrase in _ZH_SPLIT.split(remainder):
                yield from _emit_cjk_phrase_terms(phrase)


def _keyword_terms(text: str) -> Iterable[str]:
    for term, _ in _weighted_terms(text):
        yield term


def _keywords(
    texts: Iterable[str],
    limit: int,
    *,
    priority_text: str = "",
    lexicon: Collection[str] = (),
) -> list[str]:
    if limit <= 0:
        return []
    cjk_lexicon = frozenset(
        item.casefold() for item in lexicon if 2 <= len(item) <= 12 and _CJK_ONLY.match(item)
    )
    max_lex_len = max((len(item) for item in cjk_lexicon), default=0)

    priority_scores: dict[str, float] = {}
    if priority_text:
        for term, weight in _weighted_terms(
            priority_text, lexicon=cjk_lexicon, max_lexicon_len=max_lex_len
        ):
            priority_scores[term] = priority_scores.get(term, 0.0) + weight * 3.0

    scores = dict(priority_scores)
    for text in texts:
        for term, weight in _weighted_terms(text, lexicon=cjk_lexicon, max_lexicon_len=max_lex_len):
            scores[term] = scores.get(term, 0.0) + weight

    return sorted(
        scores,
        key=lambda term: (term in priority_scores, scores[term]),
        reverse=True,
    )[:limit]


def extract_keywords(
    messages: Sequence[NormalizedMessage],
    max_keywords: int = 12,
    *,
    trigger_message: NormalizedMessage | None = None,
) -> list[str]:
    if max_keywords <= 0:
        return []
    return _keywords(
        (
            message.content
            for message in reversed(messages[-16:])
            if trigger_message is None or message.last_msg_id != trigger_message.last_msg_id
        ),
        max_keywords,
        priority_text=trigger_message.content if trigger_message is not None else "",
    )


def _document_length(text: str) -> float:
    """Estimate semantic token count for BM25 length normalization without n-gram inflation."""
    length = 0.0
    for token in _TOKEN_PATTERN.findall(text.casefold()):
        if token.isascii():
            if _normalize_ascii_token(token):
                length += 1.0
        else:
            for phrase in _ZH_SPLIT.split(token):
                if len(phrase) >= 2:
                    length += len(phrase) / 2.0
    return max(1.0, length)


def _tokenize_field(text: str, lexicon: frozenset[str], max_lexicon_len: int) -> Counter[str]:
    counts: Counter[str] = Counter()
    lowered = text.casefold()
    for match in _COMPOUND_CODE.findall(lowered):
        counts[match] += 1
    for token in _TOKEN_PATTERN.findall(lowered):
        if token.isascii():
            cleaned = _normalize_ascii_token(token)
            if cleaned:
                counts[cleaned] += 1
            continue
        matched, remainders = _lexicon_split_cjk(token, lexicon, max_lexicon_len)
        for term in matched:
            counts[term] += 1
            if len(term) > 2:
                for start in range(len(term) - 1):
                    counts[term[start : start + 2]] += 1
        for remainder in remainders:
            for phrase in _ZH_SPLIT.split(remainder):
                if 2 <= len(phrase) <= 8:
                    counts[phrase] += 1
                if len(phrase) > 2:
                    for start in range(len(phrase) - 1):
                        counts[phrase[start : start + 2]] += 1
    return counts


@dataclass(frozen=True, slots=True)
class IndexedNodeInput:
    doc_id: int
    title: str
    summary_text: str
    cue_terms: Sequence[str] = ()
    topic_text: str = ""


@dataclass(frozen=True, slots=True)
class _IndexedDoc:
    doc_id: int
    meta_text: str
    body_text: str
    topic_text: str
    meta_counts: Counter[str]
    body_counts: Counter[str]
    topic_counts: Counter[str]
    leaf_grams: frozenset[str]
    length: float


class LexicalIndex:
    """Corpus-aware BM25F + domain-lexicon index over candidate memory tree nodes."""

    def __init__(
        self,
        docs: dict[int, _IndexedDoc],
        df: dict[str, int],
        avgdl: float,
        cjk_lexicon: frozenset[str],
        full_lexicon: frozenset[str],
    ) -> None:
        self._docs = docs
        self._df = df
        self._n = len(docs)
        self._avgdl = avgdl
        self._cjk_lexicon = cjk_lexicon
        self._max_cjk_lex_len = max((len(item) for item in cjk_lexicon), default=0)
        self._full_lexicon = full_lexicon
        if df and self._n > 0:
            self._avg_idf = sum(self._idf_for_df(count) for count in df.values()) / len(df)
        else:
            self._avg_idf = 1.0

    @classmethod
    def build(cls, items: Sequence[IndexedNodeInput]) -> LexicalIndex:
        full_lexicon_set: set[str] = set()
        cjk_lexicon_set: set[str] = set()
        for item in items:
            for raw in (item.title, *item.cue_terms):
                term = raw.strip().casefold()
                if (
                    2 <= len(term) <= 12
                    and term not in _EN_STOP
                    and term not in _ZH_STOP_PHRASE_SET
                ):
                    full_lexicon_set.add(term)
                    if _CJK_ONLY.match(term):
                        cjk_lexicon_set.add(term)

        cjk_lexicon = frozenset(cjk_lexicon_set)
        full_lexicon = frozenset(full_lexicon_set)
        max_cjk_len = max((len(term) for term in cjk_lexicon), default=0)

        docs: dict[int, _IndexedDoc] = {}
        df: Counter[str] = Counter()
        total_length = 0.0

        for item in items:
            meta_raw = " ".join(part for part in (item.title, *item.cue_terms) if part).strip()
            body_raw = item.summary_text.strip()
            topic_raw = item.topic_text.strip()
            meta_text = meta_raw.casefold()
            body_text = body_raw.casefold()
            topic_text = topic_raw.casefold()

            meta_counts = _tokenize_field(meta_raw, cjk_lexicon, max_cjk_len)
            for cue in item.cue_terms:
                cleaned_cue = cue.strip().casefold()
                if len(cleaned_cue) >= 2:
                    meta_counts[cleaned_cue] = max(1, meta_counts[cleaned_cue])
            body_counts = _tokenize_field(body_raw, cjk_lexicon, max_cjk_len)
            topic_counts = _tokenize_field(topic_raw, cjk_lexicon, max_cjk_len)

            combined_leaf = f"{meta_text} {body_text}".strip()
            length = _document_length(combined_leaf)
            total_length += length

            doc = _IndexedDoc(
                doc_id=item.doc_id,
                meta_text=meta_text,
                body_text=body_text,
                topic_text=topic_text,
                meta_counts=meta_counts,
                body_counts=body_counts,
                topic_counts=topic_counts,
                leaf_grams=frozenset(character_grams(combined_leaf)),
                length=length,
            )
            docs[item.doc_id] = doc

            seen_terms = set(meta_counts) | set(body_counts) | set(topic_counts)
            for term in seen_terms:
                df[term] += 1

        avgdl = max(_MIN_AVGDL, total_length / len(docs)) if docs else _MIN_AVGDL
        return cls(docs, dict(df), avgdl, cjk_lexicon, full_lexicon)

    def _idf_for_df(self, doc_freq: int) -> float:
        return math.log(1.0 + (self._n - doc_freq + 0.5) / (doc_freq + 0.5))

    def lexicon_matches(self, text: str) -> list[str]:
        """Find corpus lexicon terms directly present in raw query text."""
        if not text or not self._full_lexicon:
            return []
        lowered = text[:512].casefold()
        found = [term for term in self._full_lexicon if _contains_term(lowered, term)]
        found.sort(key=len, reverse=True)
        return found

    def prepare_query(
        self,
        terms: Sequence[str],
        *,
        priority_terms: Collection[str] = (),
        query_text: str = "",
    ) -> tuple[list[tuple[str, float, bool]], float, float]:
        """Precompute query term weights once before scoring candidate nodes."""
        lexicon_hits = self.lexicon_matches(query_text) if query_text else []
        merged_terms = list(
            dict.fromkeys(
                term.strip().casefold() for term in (*lexicon_hits, *terms) if term and term.strip()
            )
        )
        if not merged_terms:
            return [], 0.0, 0.0

        priority_set = {term.casefold() for term in priority_terms}
        if priority_set and lexicon_hits:
            priority_set.update(lexicon_hits)

        longer_terms = [term for term in merged_terms if len(term) >= 3]
        active_terms = [
            term
            for term in merged_terms
            if not (
                len(term) == 2
                and self._df.get(term, 0) == 0
                and any(term in parent for parent in longer_terms)
            )
        ]
        if not active_terms:
            active_terms = merged_terms

        prepared: list[tuple[str, float, bool]] = []
        for term in active_terms:
            df = self._df.get(term, 0)
            present = df > 0
            idf = self._idf_for_df(df) if present else 0.25 * self._avg_idf
            priority_mult = 1.0 if not priority_set or term in priority_set else 0.75
            if is_specific_code(term):
                spec_mult = 1.25
            elif term in self._full_lexicon:
                spec_mult = 1.15
            else:
                spec_mult = 1.0
            prepared.append((term, idf * priority_mult * spec_mult, present))

        total_weight = sum(weight for _, weight, _ in prepared)
        max_present_weight = max(
            (weight for _, weight, present in prepared if present),
            default=max(weight for _, weight, _ in prepared),
        )
        return prepared, total_weight, max_present_weight

    def score_prepared(
        self,
        doc_id: int,
        prepared: Sequence[tuple[str, float, bool]],
        total_weight: float,
        max_present_weight: float,
        *,
        entity_match: bool = False,
    ) -> float:
        doc = self._docs.get(doc_id)
        if doc is None or not prepared or total_weight <= 0.0:
            return 0.0

        norm_len = 1.0 - _BM25_B + _BM25_B * (doc.length / self._avgdl)
        weighted_sum = 0.0
        best_weighted = 0.0
        any_hit = False
        effective_total = total_weight
        effective_max = max_present_weight

        for term, weight, present in prepared:
            meta_tf = float(doc.meta_counts.get(term, 0))
            if meta_tf == 0.0 and _contains_term(doc.meta_text, term):
                meta_tf = 1.0
            body_tf = float(doc.body_counts.get(term, 0))
            if body_tf == 0.0 and _contains_term(doc.body_text, term):
                body_tf = 1.0
            topic_tf = float(doc.topic_counts.get(term, 0))
            if topic_tf == 0.0 and _contains_term(doc.topic_text, term):
                topic_tf = 1.0

            tf = _META_WEIGHT * meta_tf + _BODY_WEIGHT * body_tf + _TOPIC_WEIGHT * topic_tf
            if tf == 0.0 and len(term) >= 3:
                grams = character_grams(term)
                overlap = len(grams & doc.leaf_grams)
                if overlap >= 2:
                    tf = _FUZZY_WEIGHT * overlap / len(grams)

            if tf <= 0.0:
                continue

            any_hit = True
            term_weight = weight
            if not present:
                # Substring or fuzzy hit for a term absent from exact token DF: upgrade to df=1 IDF.
                upgraded = self._idf_for_df(1) * (weight / max(1e-9, 0.25 * self._avg_idf))
                effective_total += upgraded - weight
                term_weight = upgraded
                effective_max = max(effective_max, upgraded)

            bm25_tf = (tf * (_BM25_K1 + 1.0)) / (tf + _BM25_K1 * norm_len)
            strength = min(1.0, bm25_tf / _BM25_NORM_SCALE)
            weighted_sum += strength * term_weight
            candidate_best = strength * min(1.0, term_weight / max(1e-9, effective_max))
            best_weighted = max(best_weighted, candidate_best)

        if not any_hit or effective_total <= 0.0:
            return 0.0

        weighted_coverage = weighted_sum / effective_total
        score = 0.60 * weighted_coverage + 0.40 * best_weighted + (0.08 if entity_match else 0.0)
        return min(1.0, score)

    def score(
        self,
        doc_id: int,
        terms: Sequence[str],
        *,
        priority_terms: Collection[str] = (),
        entity_match: bool = False,
        query_text: str = "",
    ) -> float:
        prepared, total_weight, max_present_weight = self.prepare_query(
            terms, priority_terms=priority_terms, query_text=query_text
        )
        return self.score_prepared(
            doc_id, prepared, total_weight, max_present_weight, entity_match=entity_match
        )


def lexical_relevance(
    terms: Sequence[str],
    leaf_text: str,
    *,
    topic_text: str = "",
    entity_match: bool = False,
    priority_terms: Collection[str] = (),
) -> float:
    """Standalone lexical relevance for callers without a prebuilt corpus LexicalIndex."""
    if not terms:
        return 0.0
    leaf_lower = leaf_text.casefold()
    topic_lower = topic_text.casefold()
    leaf_grams = character_grams(leaf_lower)
    priority_set = {term.casefold() for term in priority_terms}

    entries: list[tuple[float, float]] = []
    any_hit = False
    for raw_term in terms:
        term = raw_term.strip().casefold()
        if not term:
            continue
        if _contains_term(leaf_lower, term):
            strength = 1.0
        elif _contains_term(topic_lower, term):
            strength = 0.65
        else:
            grams = character_grams(term)
            overlap = len(grams & leaf_grams)
            strength = 0.55 * overlap / len(grams) if overlap >= 2 else 0.0
        if strength > 0.0:
            any_hit = True
        priority_mult = 1.0 if not priority_set or term in priority_set else 0.75
        spec_mult = 1.25 if is_specific_code(term) else 1.0
        entries.append((strength * priority_mult, spec_mult))

    if not any_hit or not entries:
        return 0.0

    total_weight = sum(weight for _, weight in entries)
    max_weight = max(weight for _, weight in entries)
    weighted_mean = sum(strength * weight for strength, weight in entries) / total_weight
    best = max(strength * (weight / max_weight) for strength, weight in entries)
    return min(1.0, 0.75 * best + 0.25 * weighted_mean + 0.08 * entity_match)
