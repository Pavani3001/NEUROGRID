"""Semantic vector indexing and hybrid retrieval service for Elasticsearch."""

import logging
import math
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

from elasticsearch import ApiError, NotFoundError, TransportError
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.config import Settings
from app.core.elasticsearch import ElasticsearchManager
from app.services.elasticsearch_index_service import (
    MAX_SEARCH_LIMIT,
    SearchHit,
    SearchResponse,
    _assert_no_secrets,
)

logger = logging.getLogger("neurogrid.elasticsearch_vector")

VECTOR_FINDINGS_INDEX = "neurogrid-findings-vectors-v1"
DEFAULT_EMBEDDING_DIMENSION = 1536


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def validate_embedding(
    vector: Optional[Sequence[float]], expected_dimension: int
) -> List[float]:
    """Validate that a vector is non-empty, finite, and matches expected_dimension."""
    if expected_dimension <= 0:
        raise ValueError("expected_dimension must be a positive integer.")
    if vector is None or len(vector) == 0:
        raise ValueError("Embedding vector must be non-empty.")
    if len(vector) != expected_dimension:
        raise ValueError(
            f"Embedding dimension mismatch: expected {expected_dimension}, got {len(vector)}."
        )

    validated: List[float] = []
    for item in vector:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise ValueError("Embedding vector must contain only numeric values.")
        fval = float(item)
        if not math.isfinite(fval):
            raise ValueError("Embedding vector must not contain NaN or infinite values.")
        validated.append(fval)
    return validated


def build_vector_index_mapping(dimension: int) -> Dict[str, Any]:
    """Build explicit Elasticsearch 8.x dense_vector mapping."""
    if dimension <= 0:
        raise ValueError("Embedding dimension must be a positive integer.")
    return {
        "properties": {
            "doc_id": {"type": "keyword"},
            "task_id": {"type": "keyword"},
            "execution_id": {"type": "keyword"},
            "agent_id": {"type": "keyword"},
            "category": {"type": "keyword"},
            "evidence_type": {"type": "keyword"},
            "title": {"type": "text"},
            "content": {"type": "text"},
            "embedding": {
                "type": "dense_vector",
                "dims": dimension,
                "index": True,
                "similarity": "cosine",
            },
            "created_at": {"type": "date"},
            "metadata": {"type": "object", "dynamic": True},
        }
    }


class EmbeddingProvider(ABC):
    """Provider-independent embedding interface (no external API calls in 5C)."""

    @property
    @abstractmethod
    def dimension(self) -> int:
        """Return the fixed embedding vector dimension for this provider."""

    @abstractmethod
    async def embed_text(self, text: str) -> List[float]:
        """Generate an embedding vector for a single text input."""

    @abstractmethod
    async def embed_batch(self, texts: Sequence[str]) -> List[List[float]]:
        """Generate embedding vectors for a batch of text inputs."""


class VectorDocument(BaseModel):
    """Validated document containing text and a dense embedding projection."""

    model_config = ConfigDict(extra="forbid")

    doc_id: uuid.UUID
    task_id: uuid.UUID
    execution_id: Optional[uuid.UUID] = None
    agent_id: Optional[uuid.UUID] = None
    category: Optional[str] = Field(default=None, max_length=100)
    evidence_type: Optional[str] = Field(default=None, max_length=100)
    title: Optional[str] = Field(default=None, max_length=300)
    content: str = Field(..., min_length=1)
    embedding: List[float]
    created_at: datetime = Field(default_factory=_utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @field_validator("embedding")
    @classmethod
    def validate_finite_vector(cls, value: List[float]) -> List[float]:
        if not value:
            raise ValueError("Embedding vector must be non-empty.")
        return validate_embedding(value, expected_dimension=len(value))

    @model_validator(mode="after")
    def validate_safe_metadata(self) -> "VectorDocument":
        _assert_no_secrets(self.metadata)
        return self


class ElasticsearchVectorService:
    """Semantic kNN and hybrid keyword+vector search backed by Elasticsearch."""

    def __init__(
        self,
        es_manager: Optional[ElasticsearchManager],
        settings: Settings,
        *,
        embedding_dimension: int = DEFAULT_EMBEDDING_DIMENSION,
        index_name: str = VECTOR_FINDINGS_INDEX,
        embedding_provider: Optional[EmbeddingProvider] = None,
    ) -> None:
        if embedding_dimension <= 0:
            raise ValueError("embedding_dimension must be a positive integer.")
        self._es_manager = es_manager
        self._settings = settings
        self._embedding_dimension = embedding_dimension
        self._index_name = index_name
        self._embedding_provider = embedding_provider

    @property
    def embedding_dimension(self) -> int:
        return self._embedding_dimension

    @property
    def index_name(self) -> str:
        return self._index_name

    def _is_available(self) -> bool:
        return (
            self._settings.is_elasticsearch_configured
            and self._es_manager is not None
            and self._es_manager.is_started
        )

    def _build_filter_clauses(
        self, filters: Optional[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        if not filters:
            return []
        return [{"term": {field: value}} for field, value in filters.items()]

    def _parse_search_response(
        self, resp: Dict[str, Any], *, offset: int, limit: int
    ) -> SearchResponse:
        hits_block = resp.get("hits", {})
        total_raw = hits_block.get("total", 0)
        total = (
            int(total_raw.get("value", 0))
            if isinstance(total_raw, dict)
            else int(total_raw or 0)
        )
        parsed_hits: List[SearchHit] = []
        for raw_hit in hits_block.get("hits", []):
            if not isinstance(raw_hit, dict):
                continue
            source = raw_hit.get("_source")
            doc_id = raw_hit.get("_id")
            if not isinstance(source, dict) or not doc_id:
                continue
            parsed_hits.append(
                SearchHit(id=str(doc_id), score=raw_hit.get("_score"), source=source)
            )
        return SearchResponse(total=total, offset=offset, limit=limit, hits=parsed_hits)

    async def ensure_vector_index(self) -> bool:
        """Create the versioned vector index with dense_vector mapping if missing."""
        if not self._is_available():
            return False
        client = self._es_manager.client  # type: ignore[union-attr]
        try:
            exists = await client.indices.exists(index=self._index_name)
            if not exists:
                await client.indices.create(
                    index=self._index_name,
                    mappings=build_vector_index_mapping(self._embedding_dimension),
                )
            return True
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning(
                "Elasticsearch ensure_vector_index failed (%s)", type(exc).__name__
            )
            return False

    async def index_vector_document(self, doc: VectorDocument) -> bool:
        """Idempotently index a VectorDocument using deterministic doc_id."""
        validate_embedding(doc.embedding, self._embedding_dimension)
        _assert_no_secrets(doc.metadata)
        if not self._is_available():
            return False
        try:
            resp = await self._es_manager.client.index(  # type: ignore[union-attr]
                index=self._index_name,
                id=str(doc.doc_id),
                document=doc.model_dump(mode="json"),
            )
            return resp.get("result") in ("created", "updated")
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning(
                "Elasticsearch index_vector_document failed (%s)", type(exc).__name__
            )
            return False

    async def knn_search(
        self,
        query_vector: Optional[Sequence[float]],
        *,
        filters: Optional[Dict[str, Any]] = None,
        k: int = 10,
        num_candidates: int = 50,
    ) -> SearchResponse:
        """Perform semantic kNN vector search with optional metadata filters."""
        validated_vec = validate_embedding(query_vector, self._embedding_dimension)
        if k < 1 or k > MAX_SEARCH_LIMIT:
            raise ValueError(f"k must be between 1 and {MAX_SEARCH_LIMIT}.")
        if num_candidates < k:
            raise ValueError("num_candidates must be >= k.")

        if not self._is_available():
            return SearchResponse(total=0, offset=0, limit=k, hits=[])

        knn_clause: Dict[str, Any] = {
            "field": "embedding",
            "query_vector": validated_vec,
            "k": k,
            "num_candidates": num_candidates,
        }
        filter_clauses = self._build_filter_clauses(filters)
        if filter_clauses:
            knn_clause["filter"] = filter_clauses

        try:
            resp = await self._es_manager.client.search(  # type: ignore[union-attr]
                index=self._index_name,
                knn=knn_clause,
                size=k,
            )
            return self._parse_search_response(resp, offset=0, limit=k)
        except NotFoundError:
            return SearchResponse(total=0, offset=0, limit=k, hits=[])
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning("Elasticsearch knn_search failed (%s)", type(exc).__name__)
            return SearchResponse(total=0, offset=0, limit=k, hits=[])

    async def hybrid_search(
        self,
        query_text: Optional[str],
        query_vector: Optional[Sequence[float]],
        *,
        filters: Optional[Dict[str, Any]] = None,
        k: int = 10,
        num_candidates: int = 50,
        limit: int = 10,
    ) -> SearchResponse:
        """Combine keyword full-text search and kNN vector similarity search."""
        validated_vec = validate_embedding(query_vector, self._embedding_dimension)
        if k < 1 or k > MAX_SEARCH_LIMIT or limit < 1 or limit > MAX_SEARCH_LIMIT:
            raise ValueError(f"k and limit must be between 1 and {MAX_SEARCH_LIMIT}.")
        if num_candidates < k:
            raise ValueError("num_candidates must be >= k.")

        if not self._is_available():
            return SearchResponse(total=0, offset=0, limit=limit, hits=[])

        filter_clauses = self._build_filter_clauses(filters)
        must_clauses: List[Dict[str, Any]] = []
        if query_text and query_text.strip():
            must_clauses.append(
                {
                    "multi_match": {
                        "query": query_text.strip(),
                        "fields": ["title^2", "content"],
                    }
                }
            )

        keyword_query: Dict[str, Any] = {
            "bool": {
                "must": must_clauses if must_clauses else [{"match_all": {}}],
                "filter": filter_clauses,
            }
        }
        knn_clause: Dict[str, Any] = {
            "field": "embedding",
            "query_vector": validated_vec,
            "k": k,
            "num_candidates": num_candidates,
        }
        if filter_clauses:
            knn_clause["filter"] = filter_clauses

        try:
            resp = await self._es_manager.client.search(  # type: ignore[union-attr]
                index=self._index_name,
                query=keyword_query,
                knn=knn_clause,
                size=limit,
            )
            return self._parse_search_response(resp, offset=0, limit=limit)
        except NotFoundError:
            return SearchResponse(total=0, offset=0, limit=limit, hits=[])
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning("Elasticsearch hybrid_search failed (%s)", type(exc).__name__)
            return SearchResponse(total=0, offset=0, limit=limit, hits=[])
