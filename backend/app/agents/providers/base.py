"""Abstract base provider and Elasticsearch EmbeddingProvider adapter."""

from abc import ABC, abstractmethod
from typing import List, Optional, Sequence, Type, TypeVar

from pydantic import BaseModel

from app.agents.schemas import LLMRequest, LLMResponse, ProviderCapabilities
from app.services.elasticsearch_vector_service import (
    EmbeddingProvider,
    validate_embedding,
)

ModelT = TypeVar("ModelT", bound=BaseModel)


class BaseLLMProvider(ABC):
    """Provider-independent async interface for text, structured JSON, and embeddings."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Unique provider identifier (e.g. 'openai')."""

    @property
    @abstractmethod
    def capabilities(self) -> ProviderCapabilities:
        """Declare supported provider capabilities."""

    @abstractmethod
    async def generate_text(self, request: LLMRequest) -> LLMResponse:
        """Generate a text completion for the given request."""

    @abstractmethod
    async def generate_structured(
        self, request: LLMRequest, schema: Type[ModelT]
    ) -> ModelT:
        """Generate and validate a structured JSON response against a Pydantic schema."""

    @abstractmethod
    async def embed_texts(
        self,
        texts: Sequence[str],
        *,
        expected_dimension: Optional[int] = None,
    ) -> List[List[float]]:
        """Generate embedding vectors for a sequence of texts."""


class ProviderEmbeddingAdapter(EmbeddingProvider):
    """Adapts any BaseLLMProvider to the Elasticsearch EmbeddingProvider interface."""

    def __init__(self, provider: BaseLLMProvider, dimension: int) -> None:
        if dimension <= 0:
            raise ValueError("dimension must be a positive integer.")
        self._provider = provider
        self._dimension = dimension

    @property
    def dimension(self) -> int:
        return self._dimension

    async def embed_text(self, text: str) -> List[float]:
        vectors = await self.embed_batch([text])
        return vectors[0]

    async def embed_batch(self, texts: Sequence[str]) -> List[List[float]]:
        if not texts:
            return []
        vectors = await self._provider.embed_texts(
            texts, expected_dimension=self._dimension
        )
        if len(vectors) != len(texts):
            raise ValueError("Provider returned unexpected number of embeddings.")
        return [validate_embedding(v, self._dimension) for v in vectors]
