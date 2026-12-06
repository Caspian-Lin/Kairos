import json
from collections.abc import Sequence
from contextlib import aclosing, asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from kairos.config import EmbeddingConfig
from kairos.memory import embedding
from kairos.memory.embedding import (
    OpenAICompatibleEmbeddingClient,
    build_embedding_client,
    cosine_similarity,
)
from kairos.runtime.local_service import ManagedLocalService


@pytest.mark.parametrize(
    "config",
    [
        EmbeddingConfig(),
        EmbeddingConfig(enabled=True, model=""),
        EmbeddingConfig(enabled=True, base_url=""),
    ],
)
def test_build_embedding_client_skips_disabled_or_incomplete_config(
    config: EmbeddingConfig,
) -> None:
    assert build_embedding_client(config) is None


async def test_build_embedding_client_accepts_local_endpoint_without_key() -> None:
    client = build_embedding_client(
        EmbeddingConfig(enabled=True, base_url="http://localhost:11434/v1", dimensions=None)
    )
    assert isinstance(client, OpenAICompatibleEmbeddingClient)
    await client.aclose()


async def test_embedding_only_leases_service_for_cache_misses_and_fails_open(caplog) -> None:
    leased = False
    service = Mock(spec=ManagedLocalService)

    @asynccontextmanager
    async def use():
        nonlocal leased
        leased = True
        try:
            yield
        finally:
            leased = False

    service.use.side_effect = use

    def respond(request: httpx.Request) -> httpx.Response:
        assert leased and json.loads(request.content)["input"] == ["cached"]
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0]}]})

    async with aclosing(
        OpenAICompatibleEmbeddingClient(
            EmbeddingConfig(dimensions=2), transport=httpx.MockTransport(respond), service=service
        )
    ) as client:
        assert await client.embed(["cached"]) == [[1.0, 0.0]]
        assert not leased
        service.use.side_effect = RuntimeError("startup failed with sensitive arguments")
        assert await client.embed(["cached"]) == [[1.0, 0.0]]
        service.use.assert_called_once()
        assert await client.embed(["uncached"]) is None
        assert "Embedding request failed (RuntimeError)" in caplog.text
        assert "sensitive arguments" not in caplog.text
    service.aclose.assert_awaited_once()


async def test_zhipu_request_batches_unique_inputs_and_restores_response_order() -> None:
    requests = []
    endpoint = "https://open.bigmodel.cn/api/paas/v4/embeddings"

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and str(request.url) == endpoint
        assert request.headers["Authorization"] == "Bearer test-key"
        assert request.extensions["timeout"]["read"] == 1.5
        payload = json.loads(request.content)
        requests.append(payload)
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": i, "embedding": [len(text), 0]}
                    for i, text in reversed(list(enumerate(payload["input"])))
                ],
            },
        )

    config = EmbeddingConfig(
        enabled=True,
        provider="zhipu",
        base_url=endpoint,
        api_key="test-key",
        dimensions=2,
        timeout_seconds=1.5,
        batch_size=2,
    )
    async with aclosing(
        OpenAICompatibleEmbeddingClient(config, transport=httpx.MockTransport(respond))
    ) as client:
        vectors = await client.embed(["甲", "银盒", "甲", "活动名"])
        assert vectors == [[1.0, 0.0], [2.0, 0.0], [1.0, 0.0], [3.0, 0.0]]
        vectors[0][0] = 99.0
        assert await client.embed(["活动名", "甲"]) == [[3.0, 0.0], [1.0, 0.0]]
        assert await client.embed([]) == []

    assert requests == [
        {"model": "embedding-3", "dimensions": 2, "input": ["甲", "银盒"]},
        {"model": "embedding-3", "dimensions": 2, "input": ["活动名"]},
    ]


async def test_local_request_omits_optional_fields_and_cache_evicts_least_recent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(embedding, "_CACHE_SIZE", 2)
    inputs = []

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/embeddings"
        assert "Authorization" not in request.headers
        payload = json.loads(request.content)
        assert set(payload) == {"model", "input"}
        inputs.extend(payload["input"])
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": i, "embedding": [0.1, 0.2]} for i, _ in enumerate(payload["input"])
                ],
            },
        )

    config = EmbeddingConfig(base_url="http://localhost:11434/v1/", dimensions=None)
    async with aclosing(
        OpenAICompatibleEmbeddingClient(config, transport=httpx.MockTransport(respond))
    ) as client:
        await client.embed(["first", "second"])
        await client.embed(["first"])
        await client.embed(["third"])
        await client.embed(["first", "second"])
    assert inputs == ["first", "second", "third", "second"]


async def test_embedding_retries_transient_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    pause = AsyncMock()
    monkeypatch.setattr(embedding, "sleep", pause)
    statuses = iter([None, 429, 503, 200])

    def respond(request: httpx.Request) -> httpx.Response:
        status = next(statuses)
        if status is None:
            raise httpx.ReadTimeout("read timeout", request=request)
        return httpx.Response(status, json={"data": [{"index": 0, "embedding": [0.5]}]})

    config = EmbeddingConfig(dimensions=1, max_retries=3)
    async with aclosing(
        OpenAICompatibleEmbeddingClient(config, transport=httpx.MockTransport(respond))
    ) as client:
        assert await client.embed(["query"]) == [[0.5]]
    assert [call.args[0] for call in pause.await_args_list] == [0.1, 0.2, 0.4]


@pytest.mark.parametrize(("status", "attempts"), [(400, 1), (429, 2), (503, 2)])
async def test_unavailable_embedding_returns_none_without_logging_request_data(
    status: int, attempts: int, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(embedding, "sleep", AsyncMock())
    calls = 0

    def respond(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status, text="private message / private key")

    config = EmbeddingConfig(api_key="private key", max_retries=1)
    async with aclosing(
        OpenAICompatibleEmbeddingClient(config, transport=httpx.MockTransport(respond))
    ) as client:
        assert await client.embed(["private message"]) is None
    assert calls == attempts
    assert f"Embedding request failed (HTTP {status})" in caplog.text
    assert "private" not in caplog.text


@pytest.mark.parametrize(
    "response_body",
    [
        "<html>invalid json</html>",
        '{"data": []}',
        '{"data": [{"index": 1, "embedding": [0.5]}]}',
        '{"data": [{"index": 0, "embedding": [0.5, 0.5]}]}',
        '{"data": [{"index": 0, "embedding": ["0.5"]}]}',
        '{"data": [{"index": 0, "embedding": [true]}]}',
        '{"data": [{"index": 0, "embedding": [NaN]}]}',
    ],
)
async def test_malformed_response_returns_none_and_is_not_cached(response_body: str) -> None:
    bodies = iter([response_body, '{"data": [{"index": 0, "embedding": [0.5]}]}'])

    def respond(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=next(bodies))

    async with aclosing(
        OpenAICompatibleEmbeddingClient(
            EmbeddingConfig(dimensions=1), transport=httpx.MockTransport(respond)
        )
    ) as client:
        assert await client.embed(["query"]) is None
        assert await client.embed(["query"]) == [[0.5]]


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        ([3, 4], [1, 0], 0.6),
        ([3, 4], [6, 8], 1.0),
        ([3, 4], [-6, -8], -1.0),
        ([], [], 0.0),
        ([0, 0], [1, 0], 0.0),
        ([1], [1, 0], 0.0),
    ],
)
def test_cosine_similarity(left: Sequence[float], right: Sequence[float], expected: float) -> None:
    assert cosine_similarity(left, right) == pytest.approx(expected)


async def test_query_prefix_and_max_input_chars_truncation_for_local_servers() -> None:
    seen_inputs: list[list[str]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert "dimensions" not in body
        seen_inputs.append(body["input"])
        return httpx.Response(
            200,
            json={
                "data": [{"index": i, "embedding": [1.0, 0.0]} for i in range(len(body["input"]))]
            },
        )

    config = EmbeddingConfig(
        enabled=True,
        base_url="http://127.0.0.1:18081/v1",
        model="bge-base-zh-v1.5",
        dimensions=None,
        query_prefix="为这个句子生成表示以用于检索相关文章：",
        max_input_chars=64,
    )
    async with aclosing(
        OpenAICompatibleEmbeddingClient(config, transport=httpx.MockTransport(respond))
    ) as client:
        long_text = "甲" * 200
        assert await client.embed([long_text]) == [[1.0, 0.0]]
        assert await client.embed_queries([long_text]) == [[1.0, 0.0]]

    assert len(seen_inputs) == 2
    assert seen_inputs[0][0] == "甲" * 64
    assert seen_inputs[1][0].startswith("为这个句子生成表示以用于检索相关文章：")
    assert len(seen_inputs[1][0]) == 64


@pytest.mark.parametrize(
    ("base_url", "trust_env"),
    [
        ("http://127.0.0.1:18081/v1", False),
        ("http://localhost:18081/v1", False),
        ("http://[::1]:18081/v1", False),
        ("https://embedding.example.com/v1", True),
    ],
)
async def test_local_embedding_bypasses_environment_proxy(base_url: str, trust_env: bool) -> None:
    async with aclosing(
        OpenAICompatibleEmbeddingClient(EmbeddingConfig(base_url=base_url))
    ) as client:
        assert client._client.trust_env is trust_env
