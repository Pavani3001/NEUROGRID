"""OpenAI-compatible asynchronous LLM and embedding provider."""

import logging
from typing import Any, Dict, List, Optional, Sequence, Type, TypeVar

import httpx
from pydantic import BaseModel

from app.agents.providers.base import BaseLLMProvider
from app.agents.schemas import (
    LLMRequest,
    LLMResponse,
    ProviderCapabilities,
    ProviderNotConfiguredError,
    ProviderResponseError,
    ProviderTimeoutError,
)
from app.core.config import Settings
from app.services.elasticsearch_vector_service import validate_embedding

logger = logging.getLogger("neurogrid.llm.openai")

ModelT = TypeVar("ModelT", bound=BaseModel)


class OpenAICompatibleProvider(BaseLLMProvider):
    """Async client for OpenAI-compatible chat completions and embeddings APIs."""

    def __init__(self, settings: Settings) -> None:
        if not settings.LLM_API_KEY or not settings.LLM_API_KEY.strip():
            raise ProviderNotConfiguredError("LLM_API_KEY is not configured.")
        if settings.LLM_REQUEST_TIMEOUT_SECONDS <= 0:
            raise ValueError("LLM_REQUEST_TIMEOUT_SECONDS must be positive.")

        self._api_key = settings.LLM_API_KEY.strip()
        self._base_url = settings.LLM_BASE_URL.rstrip("/")
        self._default_model = settings.LLM_MODEL
        self._embedding_model = settings.LLM_EMBEDDING_MODEL
        self._default_dimension = settings.LLM_EMBEDDING_DIMENSION
        self._timeout = settings.LLM_REQUEST_TIMEOUT_SECONDS

    @property
    def name(self) -> str:
        return "openai"

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(
            text_generation=True,
            structured_output=True,
            embeddings=True,
        )

    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }

    async def _post(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self._base_url}{path}"
        try:
            async with httpx.AsyncClient(timeout=self._timeout) as client:
                response = await client.post(url, headers=self._headers(), json=body)
        except httpx.TimeoutException as exc:
            logger.warning("LLM provider request timed out (%s)", type(exc).__name__)
            raise ProviderTimeoutError("LLM provider request timed out.") from exc
        except httpx.HTTPError as exc:
            logger.warning("LLM provider transport error (%s)", type(exc).__name__)
            raise ProviderResponseError(
                f"LLM provider request failed ({type(exc).__name__})."
            ) from exc

        if response.status_code >= 400:
            logger.warning(
                "LLM provider returned HTTP %s", response.status_code
            )
            raise ProviderResponseError(
                f"LLM provider returned HTTP {response.status_code}."
            )

        try:
            data = response.json()
        except Exception as exc:
            raise ProviderResponseError("LLM provider returned invalid JSON.") from exc

        if not isinstance(data, dict):
            raise ProviderResponseError("LLM provider returned unexpected response shape.")
        return data

    async def generate_text(self, request: LLMRequest) -> LLMResponse:
        model = request.model or self._default_model
        payload: Dict[str, Any] = {
            "model": model,
            "messages": [m.model_dump() for m in request.messages],
            "temperature": request.temperature,
        }
        if request.max_tokens is not None:
            payload["max_tokens"] = request.max_tokens

        data = await self._post("/chat/completions", payload)
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ProviderResponseError("LLM response missing choices.")

        first = choices[0]
        message = first.get("message", {}) if isinstance(first, dict) else {}
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, str):
            raise ProviderResponseError("LLM response missing message content.")

        raw_usage = data.get("usage")
        usage: Dict[str, int] = {}
        if isinstance(raw_usage, dict):
            for k in ("prompt_tokens", "completion_tokens", "total_tokens"):
                if isinstance(raw_usage.get(k), int):
                    usage[k] = raw_usage[k]

        return LLMResponse(
            content=content,
            model=str(data.get("model") or model),
            provider=self.name,
            usage=usage,
            finish_reason=first.get("finish_reason") if isinstance(first, dict) else None,
        )

    async def generate_structured(
        self, request: LLMRequest, schema: Type[ModelT]
    ) -> ModelT:
        model = request.model or self._default_model
        payload: Dict[str, Any] = {
            "model": model,
            "messages": [m.model_dump() for m in request.messages],
            "temperature": request.temperature,
            "response_format": {"type": "json_object"},
        }
        if request.max_tokens is not None:
            payload["max_tokens"] = request.max_tokens

        data = await self._post("/chat/completions", payload)
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ProviderResponseError("LLM structured response missing choices.")

        message = choices[0].get("message", {}) if isinstance(choices[0], dict) else {}
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, str):
            raise ProviderResponseError("LLM structured response missing content.")

        try:
            return schema.model_validate_json(content)
        except Exception as exc:
            raise ProviderResponseError(
                f"LLM structured output failed schema validation ({type(exc).__name__})."
            ) from exc

    async def embed_texts(
        self,
        texts: Sequence[str],
        *,
        expected_dimension: Optional[int] = None,
    ) -> List[List[float]]:
        if not texts:
            return []
        dim = expected_dimension or self._default_dimension
        payload = {
            "model": self._embedding_model,
            "input": list(texts),
        }
        data = await self._post("/embeddings", payload)
        items = data.get("data")
        if not isinstance(items, list) or len(items) != len(texts):
            raise ProviderResponseError("LLM embeddings response length mismatch.")

        ordered = sorted(
            items, key=lambda item: item.get("index", 0) if isinstance(item, dict) else 0
        )
        vectors: List[List[float]] = []
        for item in ordered:
            vec = item.get("embedding") if isinstance(item, dict) else None
            try:
                vectors.append(validate_embedding(vec, dim))
            except ValueError as exc:
                raise ProviderResponseError(str(exc)) from exc
        return vectors
