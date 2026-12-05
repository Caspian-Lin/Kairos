from datetime import UTC, datetime

from kairos.memory.lexical import (
    IndexedNodeInput,
    LexicalIndex,
    _keywords,
    extract_keywords,
    is_specific_code,
    lexical_relevance,
)
from kairos.models import NormalizedMessage

_AT = datetime(2026, 12, 5, tzinfo=UTC)


def _msg(text: str, *, msg_id: str = "1") -> NormalizedMessage:
    return NormalizedMessage(
        bot_id="bot",
        group_id=200,
        msg_id=msg_id,
        last_msg_id=msg_id,
        sender_qq=10,
        sender_alias="U1:小明",
        content=text,
        reply_to_msg_id=None,
        is_bot=False,
        is_peer_bot=False,
        is_at_bot=False,
        is_reply_to_bot=False,
        created_at=_AT,
        latest_at=_AT,
    )


def test_extract_keywords_preserves_codes_models_and_numbers() -> None:
    terms = extract_keywords(
        [_msg("预算 1680 想买 RTX 5080，顺便查一下 苔鲸-47Q9 和 3D 打印")],
        max_keywords=10,
    )
    assert "苔鲸-47q9" in terms
    assert "47q9" in terms
    assert "5080" in terms
    assert "1680" in terms
    assert "3d" in terms
    assert is_specific_code("苔鲸-47q9")
    assert is_specific_code("47q9")
    assert is_specific_code("5080")
    assert not is_specific_code("咖啡")


def test_extract_keywords_filters_chat_fillers_and_ranks_real_words_above_interior_bigrams() -> (
    None
):
    terms = extract_keywords(
        [_msg("对了，你还记得之前大家商量说想去哪里吃火锅或者烧烤吗？其实我不太清楚")],
        max_keywords=8,
    )
    assert "火锅" in terms[:4]
    assert "烧烤" in terms[:4]
    for filler in ("对了", "记得", "之前", "哪里", "或者", "其实", "不太清楚"):
        assert filler not in terms

    coffee = _keywords(("聊聊手冲咖啡和耶加雪菲",), 8)
    assert set(coffee[:2]) == {"手冲咖啡", "耶加雪菲"}
    assert coffee.index("咖啡") < coffee.index("冲咖")
    assert coffee.index("雪菲") < coffee.index("加雪")


def test_bm25_idf_ranks_rare_specific_term_above_multiple_ubiquitous_terms() -> None:
    docs = [
        IndexedNodeInput(
            doc_id=i,
            title="周末安排",
            summary_text=f"群里周末活动安排第{i}期讨论",
            cue_terms=["群里", "活动", "安排"],
        )
        for i in range(1, 15)
    ]
    target_id = 99
    docs.append(
        IndexedNodeInput(
            doc_id=target_id,
            title="露营口令",
            summary_text="周末露营接头口令是 苔鲸-47Q9",
            cue_terms=["苔鲸-47Q9", "口令"],
        )
    )
    index = LexicalIndex.build(docs)
    query = "群里周末活动安排的苔鲸-47Q9口令是什么"
    terms = _keywords((query,), 12)

    target_score = index.score(target_id, terms, query_text=query)
    decoy_score = index.score(1, terms, query_text=query)
    assert target_score > 0.70
    assert decoy_score < 0.35
    assert target_score > decoy_score * 2.0


def test_bm25_length_normalization_prefers_focused_fact_over_long_rambling_note() -> None:
    docs = [
        IndexedNodeInput(
            doc_id=1,
            title="显卡记录",
            summary_text="群友计划升级 RTX 5080",
        ),
        IndexedNodeInput(
            doc_id=2,
            title="长流水账",
            summary_text=(
                "昨晚聊了天气和外卖以及加班安排还有通勤地铁线路调整"
                "以及周末看电影和桌游聚会时间表还有摄影器材与耳机配件"
                "最后顺口提了一句 RTX 5080 还没降价然后又继续聊旅游攻略和酒店预订"
            ),
        ),
        IndexedNodeInput(doc_id=3, title="咖啡", summary_text="手冲耶加雪菲豆子风味不错"),
    ]
    index = LexicalIndex.build(docs)
    short_score = index.score(1, ["5080"], query_text="5080")
    long_score = index.score(2, ["5080"], query_text="5080")
    assert short_score > long_score + 0.15


def test_bm25_field_weighting_and_corpus_lexicon_and_ascii_word_boundaries() -> None:
    docs = [
        IndexedNodeInput(
            doc_id=1,
            title="手冲咖啡",
            summary_text="讨论器具选型",
            cue_terms=["耶加雪菲"],
        ),
        IndexedNodeInput(
            doc_id=2,
            title="杂谈",
            summary_text="提到耶加雪菲不错",
        ),
        IndexedNodeInput(
            doc_id=3,
            title="杂谈",
            summary_text="讨论器具选型",
            topic_text="耶加雪菲",
        ),
        IndexedNodeInput(
            doc_id=4,
            title="英语笔记",
            summary_text="please wait before going outside",
            cue_terms=["wait"],
        ),
        IndexedNodeInput(
            doc_id=5,
            title="AI 工具",
            summary_text="本地部署 AI 助手与 Go 服务",
            cue_terms=["AI", "Go"],
        ),
    ]
    index = LexicalIndex.build(docs)
    # Field weighting: cue_terms/title > summary_text > parent topic
    cue_score = index.score(1, ["耶加雪菲"], query_text="耶加雪菲")
    body_score = index.score(2, ["耶加雪菲"], query_text="耶加雪菲")
    topic_score = index.score(3, ["耶加雪菲"], query_text="耶加雪菲")
    assert cue_score > body_score > topic_score > 0.0

    # Corpus lexicon snaps onto unspaced Chinese proper noun
    assert "耶加雪菲" in index.lexicon_matches("昨天聊到的那个耶加雪菲豆子还在卖吗")

    # ASCII word boundary guard: "ai" / "go" must not match inside "wait" / "going"
    assert index.score(4, ["ai", "go"], query_text="ai go") == 0.0
    assert index.score(5, ["ai", "go"], query_text="ai go") > 0.75
    assert lexical_relevance(["ai", "go"], "please wait before going") == 0.0
    assert lexical_relevance(["ai", "go"], "local AI and Go service") > 0.9
