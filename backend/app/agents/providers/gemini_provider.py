"""Google Gemini asynchronous LLM and embedding provider."""

import logging
from typing import Any, Dict, List, Optional, Sequence

import httpx

from app.agents.providers.openai_provider import OpenAICompatibleProvider
from app.agents.schemas import (
    ProviderNotConfiguredError,
    ProviderResponseError,
    ProviderTimeoutError,
)
from app.core.config import Settings
from app.services.elasticsearch_vector_service import validate_embedding

logger = logging.getLogger("neurogrid.llm.gemini")

GEMINI_OPENAI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai"
GEMINI_EMBED_BASE_URL = "https://generativelanguage.googleapis.com/v1beta"
GEMINI_DEFAULT_EMBEDDING_MODEL = "gemini-embedding-001"


class GeminiProvider(OpenAICompatibleProvider):
    """Async client for Google Gemini (OpenAI-compatible chat + native batchEmbedContents)."""

    def __init__(self, settings: Settings) -> None:
        super().__init__(settings)

        configured_base = settings.LLM_BASE_URL.strip().rstrip("/")
        if not configured_base or configured_base == "https://api.openai.com/v1":
            self._base_url = GEMINI_OPENAI_BASE_URL
        else:
            self._base_url = configured_base

        configured_model = settings.LLM_MODEL.strip()
        if not configured_model or configured_model.lower().startswith("gpt-"):
            raise ProviderNotConfiguredError(
                "LLM_MODEL must be configured with a valid Gemini model."
            )
        self._default_model = configured_model

        configured_embed = settings.LLM_EMBEDDING_MODEL.strip()
        if not configured_embed or configured_embed == "text-embedding-3-small":
            self._embedding_model = GEMINI_DEFAULT_EMBEDDING_MODEL
        else:
            self._embedding_model = configured_embed

    @property
    def name(self) -> str:
        return "gemini"

    async def _post_url(
        self, url: str, headers: Dict[str, str], body: Dict[str, Any]
    ) -> Dict[str, Any]:
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                response = await client.post(url, headers=headers, json=body)
        except httpx.TimeoutException as exc:
            logger.warning("Gemini request timed out (%s)", type(exc).__name__)
            raise ProviderTimeoutError("Gemini request timed out.") from exc
        except httpx.HTTPError as exc:
            logger.warning("Gemini transport error (%s)", type(exc).__name__)
            raise ProviderResponseError(
                f"Gemini request failed ({type(exc).__name__})."
            ) from exc

        if response.status_code in (401, 403):
            logger.warning("Gemini authentication failed (HTTP %s)", response.status_code)
            raise ProviderResponseError(
                f"Gemini authentication failed (HTTP {response.status_code})."
            )
        if response.status_code == 429:
            logger.warning("Gemini rate limit exceeded (HTTP 429)")
            raise ProviderResponseError("Gemini rate limit exceeded (HTTP 429).")
        if response.status_code >= 400:
            logger.warning("Gemini returned HTTP %s", response.status_code)
            raise ProviderResponseError(
                f"Gemini returned HTTP {response.status_code}."
            )

        try:
            data = response.json()
        except Exception as exc:
            raise ProviderResponseError("Gemini returned invalid JSON.") from exc

        if not isinstance(data, dict):
            raise ProviderResponseError("Gemini returned unexpected response shape.")
        return data

    async def _post(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        return await self._post_url(f"{self._base_url}{path}", self._headers(), body)

    async def embed_texts(
        self,
        texts: Sequence[str],
        *,
        expected_dimension: Optional[int] = None,
    ) -> List[List[float]]:
        if not texts:
            return []
        dim = expected_dimension or self._default_dimension
        if dim <= 0:
            raise ValueError("expected_dimension must be positive.")

        model_id = self._embedding_model.removeprefix("models/")
        url = f"{GEMINI_EMBED_BASE_URL}/models/{model_id}:batchEmbedContents"
        headers = {
            "x-goog-api-key": self._api_key,
            "Content-Type": "application/json",
        }
        body = {
            "requests": [
                {
                    "model": f"models/{model_id}",
                    "content": {"parts": [{"text": text}]},
                    "outputDimensionality": dim,
                }
                for text in texts
            ]
        }

        data = await self._post_url(url, headers, body)
        items = data.get("embeddings")
        if not isinstance(items, list) or len(items) != len(texts):
            raise ProviderResponseError("Gemini embeddings response length mismatch.")

        vectors: List[List[float]] = []
        for item in items:
            vec = item.get("values") if isinstance(item, dict) else None
            try:
                vectors.append(validate_embedding(vec, dim))
            except ValueError as exc:
                raise ProviderResponseError(str(exc)) from exc
        return vectors
