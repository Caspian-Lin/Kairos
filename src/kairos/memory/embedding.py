"""Batched text embeddings for OpenAI-compatible endpoints."""

import logging
import math
from asyncio import sleep
from collections import OrderedDict
from collections.abc import Sequence
from contextlib import nullcontext

import httpx

from kairos.config import EmbeddingConfig
from kairos.runtime.local_service import ManagedLocalService

logger = logging.getLogger(__name__)

_CACHE_SIZE = 512
_TRANSIENT_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)

type _CacheKey = tuple[str, int | None, str]
type _Vector = tuple[float, ...]


class OpenAICompatibleEmbeddingClient:
    def __init__(
        self,
        config: EmbeddingConfig,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        service: ManagedLocalService | None = None,
    ) -> None:
        self._config = config.model_copy()
        self._service = service
        base_url = config.base_url.rstrip("/")
        self._url = base_url if base_url.endswith("/embeddings") else f"{base_url}/embeddings"
        self._client = httpx.AsyncClient(
            timeout=config.timeout_seconds,
            transport=transport,
            trust_env=httpx.URL(base_url).host not in {"127.0.0.1", "localhost", "::1"},
        )
        self._cache: OrderedDict[_CacheKey, _Vector] = OrderedDict()
        self._dimensions = config.dimensions

    def _prepare_text(self, text: str, *, is_query: bool) -> str:
        limit = self._config.max_input_chars
        prefix = self._config.query_prefix if is_query else ""
        if prefix:
            room = max(1, limit - len(prefix))
            return f"{prefix}{text[:room]}"
        return text[:limit]

    async def embed_queries(self, texts: Sequence[str]) -> list[list[float]] | None:
        return await self.embed(texts, is_query=True)

    async def embed(
        self, texts: Sequence[str], *, is_query: bool = False
    ) -> list[list[float]] | None:
        config = self._config
        keys = [
            (config.model, config.dimensions, self._prepare_text(text, is_query=is_query))
            for text in texts
        ]
        resolved: dict[_CacheKey, _Vector] = {}
        missing: list[_CacheKey] = []
        for key in dict.fromkeys(keys):
            if (vector := self._cache.get(key)) is None:
                missing.append(key)
            else:
                self._cache.move_to_end(key)
                resolved[key] = vector

        for start in range(0, len(missing), config.batch_size):
            batch = missing[start : start + config.batch_size]
            vectors = await self._embed_batch([key[2] for key in batch])
            if vectors is None:
                return None
            for key, vector in zip(batch, vectors, strict=True):
                resolved[key] = self._cache[key] = vector
                self._cache.move_to_end(key)
                if len(self._cache) > _CACHE_SIZE:
                    self._cache.popitem(last=False)
        return [list(resolved[key]) for key in keys]

    async def _embed_batch(self, texts: list[str]) -> list[_Vector] | None:
        try:
            async with self._service.use() if self._service is not None else nullcontext():
                return await self._request_batch(texts)
        except RuntimeError as exc:
            logger.warning("Embedding request failed (%s)", type(exc).__name__)
            return None

    async def _request_batch(self, texts: list[str]) -> list[_Vector] | None:
        config = self._config
        payload: dict[str, object] = {"model": config.model, "input": texts}
        if config.dimensions is not None:
            payload["dimensions"] = config.dimensions
        headers = {"Authorization": f"Bearer {config.api_key}"} if config.api_key else None
        backoff = 0.1
        retries_remaining = config.max_retries
        while True:
            retryable = False
            try:
                response = await self._client.post(self._url, json=payload, headers=headers)
                response.raise_for_status()
                vectors = _parse_vectors(response.json(), len(texts), self._dimensions)
                self._dimensions = len(vectors[0])
                return vectors
            except _TRANSIENT_ERRORS as exc:
                reason = type(exc).__name__
                retryable = True
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                reason = f"HTTP {status}"
                retryable = status == 429 or 500 <= status < 600
            except (
                httpx.HTTPError,
                httpx.InvalidURL,
                TypeError,
                ValueError,
                OverflowError,
                RuntimeError,
            ) as exc:
                reason = type(exc).__name__

            if not retryable or retries_remaining == 0:
                # Responses and exception messages may include chat text or credentials.
                logger.warning("Embedding request failed (%s)", reason)
                return None
            await sleep(backoff)
            backoff = min(backoff * 2, 1.0)
            retries_remaining -= 1

    async def aclose(self) -> None:
        try:
            if self._service is not None:
                await self._service.aclose()
        finally:
            await self._client.aclose()


def _parse_vectors(body: object, count: int, dimensions: int | None) -> list[_Vector]:
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, list) or len(data) != count:
        raise ValueError("Embedding response has the wrong number of vectors")

    vectors: dict[int, _Vector] = {}
    for item in data:
        if not isinstance(item, dict):
            raise TypeError("Invalid embedding response entry")
        index = item.get("index")
        if type(index) is not int or not 0 <= index < count or index in vectors:
            raise ValueError("Invalid embedding index")
        values = item.get("embedding")
        if not isinstance(values, list) or not values:
            raise ValueError("Missing embedding vector")
        if dimensions is None:
            dimensions = len(values)
        if len(values) != dimensions or any(
            type(value) not in {int, float} or not math.isfinite(value) for value in values
        ):
            raise ValueError("Invalid embedding vector")
        vectors[index] = tuple(float(value) for value in values)
    return [vectors[index] for index in range(count)]


def cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    if not left or len(left) != len(right):
        return 0.0
    left_norm, right_norm = math.hypot(*left), math.hypot(*right)
    if not (left_norm and right_norm and math.isfinite(left_norm) and math.isfinite(right_norm)):
        return 0.0
    similarity = math.fsum(
        a / left_norm * (b / right_norm) for a, b in zip(left, right, strict=True)
    )
    return max(-1.0, min(1.0, similarity))


def build_embedding_client(
    config: EmbeddingConfig, *, service: ManagedLocalService | None = None
) -> OpenAICompatibleEmbeddingClient | None:
    if not (config.enabled and config.model.strip() and config.base_url.strip()):
        return None
    return OpenAICompatibleEmbeddingClient(config, service=service)
