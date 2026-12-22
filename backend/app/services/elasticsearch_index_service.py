"""Elasticsearch indexing and search service for NEUROGRID findings and evidence."""

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from elasticsearch import ApiError, NotFoundError, TransportError
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.config import Settings
from app.core.elasticsearch import ElasticsearchManager

logger = logging.getLogger("neurogrid.elasticsearch_index")

FINDINGS_INDEX = "neurogrid-findings-v1"
EVIDENCE_INDEX = "neurogrid-evidence-v1"
MAX_SEARCH_LIMIT = 100

_FORBIDDEN_METADATA_KEYS = frozenset(
    {
        "api_key",
        "api_secret",
        "password",
        "secret",
        "token",
        "database_url",
        "redis_url",
        "elasticsearch_api_key",
        "elasticsearch_password",
        "kafka_api_secret",
        "llm_api_key",
    }
)

FINDINGS_MAPPING: Dict[str, Any] = {
    "properties": {
        "finding_id": {"type": "keyword"},
        "task_id": {"type": "keyword"},
        "execution_id": {"type": "keyword"},
        "agent_id": {"type": "keyword"},
        "title": {
            "type": "text",
            "fields": {"raw": {"type": "keyword", "ignore_above": 256}},
        },
        "content": {"type": "text"},
        "category": {"type": "keyword"},
        "confidence": {"type": "float"},
        "source": {"type": "keyword"},
        "created_at": {"type": "date"},
        "metadata": {"type": "object", "dynamic": True},
    }
}

EVIDENCE_MAPPING: Dict[str, Any] = {
    "properties": {
        "evidence_id": {"type": "keyword"},
        "task_id": {"type": "keyword"},
        "execution_id": {"type": "keyword"},
        "finding_id": {"type": "keyword"},
        "evidence_type": {"type": "keyword"},
        "content": {"type": "text"},
        "source_url": {"type": "keyword"},
        "created_at": {"type": "date"},
        "metadata": {"type": "object", "dynamic": True},
    }
}

INDEX_MAPPINGS: Dict[str, Dict[str, Any]] = {
    FINDINGS_INDEX: FINDINGS_MAPPING,
    EVIDENCE_INDEX: EVIDENCE_MAPPING,
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _assert_no_secrets(obj: Any) -> None:
    """Recursively reject keys that could store credentials or secrets."""
    if isinstance(obj, BaseModel):
        _assert_no_secrets(obj.model_dump())
    elif isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_METADATA_KEYS:
                raise ValueError(
                    f"Forbidden sensitive key in Elasticsearch document: {key}"
                )
            _assert_no_secrets(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_secrets(item)


class _BaseIndexDocument(BaseModel):
    model_config = ConfigDict(extra="forbid")

    created_at: datetime = Field(default_factory=_utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_safe_metadata(self) -> "_BaseIndexDocument":
        _assert_no_secrets(self.metadata)
        return self


class FindingDocument(_BaseIndexDocument):
    """Searchable projection of an agent finding."""

    finding_id: uuid.UUID
    task_id: uuid.UUID
    execution_id: uuid.UUID
    agent_id: uuid.UUID
    title: str = Field(..., min_length=1, max_length=300)
    content: str = Field(..., min_length=1)
    category: str = Field(..., min_length=1, max_length=100)
    confidence: float = Field(..., ge=0.0, le=1.0)
    source: str = Field(..., min_length=1, max_length=120)


class EvidenceDocument(_BaseIndexDocument):
    """Searchable projection of supporting evidence."""

    evidence_id: uuid.UUID
    task_id: uuid.UUID
    execution_id: uuid.UUID
    finding_id: uuid.UUID
    evidence_type: str = Field(..., min_length=1, max_length=100)
    content: str = Field(..., min_length=1)
    source_url: Optional[str] = Field(default=None, max_length=2048)


class BulkIndexResult(BaseModel):
    """Explicit summary of a bulk indexing operation."""

    succeeded: int = 0
    failed: int = 0
    failed_ids: List[str] = Field(default_factory=list)
    unavailable: bool = False


class SearchHit(BaseModel):
    """Single search hit returned by Elasticsearch."""

    id: str
    score: Optional[float] = None
    source: Dict[str, Any]


class SearchResponse(BaseModel):
    """Structured search response with pagination metadata."""

    total: int = 0
    offset: int = 0
    limit: int = 20
    hits: List[SearchHit] = Field(default_factory=list)


class ElasticsearchIndexService:
    """Manages versioned Elasticsearch indices, projections, and search queries."""

    def __init__(
        self,
        es_manager: Optional[ElasticsearchManager],
        settings: Settings,
    ) -> None:
        self._es_manager = es_manager
        self._settings = settings

    def _is_available(self) -> bool:
        return (
            self._settings.is_elasticsearch_configured
            and self._es_manager is not None
            and self._es_manager.is_started
        )

    async def ensure_indices(self) -> bool:
        """Create versioned findings and evidence indices if they do not exist."""
        if not self._is_available():
            return False

        client = self._es_manager.client  # type: ignore[union-attr]
        try:
            for index_name, mappings in INDEX_MAPPINGS.items():
                exists = await client.indices.exists(index=index_name)
                if not exists:
                    await client.indices.create(index=index_name, mappings=mappings)
            return True
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning(
                "Elasticsearch ensure_indices failed (%s)", type(exc).__name__
            )
            return False

    async def index_finding(self, doc: FindingDocument) -> bool:
        """Idempotently index a FindingDocument using deterministic finding_id."""
        return await self.index_document(
            FINDINGS_INDEX, str(doc.finding_id), doc.model_dump(mode="json")
        )

    async def index_evidence(self, doc: EvidenceDocument) -> bool:
        """Idempotently index an EvidenceDocument using deterministic evidence_id."""
        return await self.index_document(
            EVIDENCE_INDEX, str(doc.evidence_id), doc.model_dump(mode="json")
        )

    async def index_document(
        self, index: str, doc_id: str, document: Dict[str, Any]
    ) -> bool:
        """Index a document with deterministic ID; returns False on failure."""
        _assert_no_secrets(document)
        if not self._is_available():
            return False
        try:
            resp = await self._es_manager.client.index(  # type: ignore[union-attr]
                index=index, id=doc_id, document=document
            )
            return resp.get("result") in ("created", "updated")
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning(
                "Elasticsearch index_document failed (%s)", type(exc).__name__
            )
            return False

    async def bulk_index_findings(
        self, docs: Sequence[FindingDocument]
    ) -> BulkIndexResult:
        """Bulk index FindingDocuments without discarding partial failures."""
        items = [(str(d.finding_id), d.model_dump(mode="json")) for d in docs]
        return await self.bulk_index_documents(FINDINGS_INDEX, items)

    async def bulk_index_evidence(
        self, docs: Sequence[EvidenceDocument]
    ) -> BulkIndexResult:
        """Bulk index EvidenceDocuments without discarding partial failures."""
        items = [(str(d.evidence_id), d.model_dump(mode="json")) for d in docs]
        return await self.bulk_index_documents(EVIDENCE_INDEX, items)

    async def bulk_index_documents(
        self, index: str, items: Sequence[Tuple[str, Dict[str, Any]]]
    ) -> BulkIndexResult:
        """Bulk index (doc_id, body) pairs and report any per-item failures."""
        for _doc_id, body in items:
            _assert_no_secrets(body)

        if not items:
            return BulkIndexResult(succeeded=0, failed=0, failed_ids=[])
        if not self._is_available():
            return BulkIndexResult(
                succeeded=0,
                failed=len(items),
                failed_ids=[doc_id for doc_id, _ in items],
                unavailable=True,
            )

        operations: List[Dict[str, Any]] = []
        for doc_id, body in items:
            operations.append({"index": {"_index": index, "_id": doc_id}})
            operations.append(body)

        try:
            resp = await self._es_manager.client.bulk(operations=operations)  # type: ignore[union-attr]
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning("Elasticsearch bulk failed (%s)", type(exc).__name__)
            return BulkIndexResult(
                succeeded=0,
                failed=len(items),
                failed_ids=[doc_id for doc_id, _ in items],
                unavailable=True,
            )

        succeeded = 0
        failed_ids: List[str] = []
        for entry in resp.get("items", []):
            action_res = entry.get("index") or next(iter(entry.values()), {})
            status_code = int(action_res.get("status", 500))
            item_id = str(action_res.get("_id", ""))
            if status_code >= 400 or "error" in action_res:
                failed_ids.append(item_id)
            else:
                succeeded += 1

        return BulkIndexResult(
            succeeded=succeeded,
            failed=len(failed_ids),
            failed_ids=failed_ids,
        )

    async def get_document(
        self, index: str, doc_id: str
    ) -> Optional[Dict[str, Any]]:
        """Fetch a document by ID, returning None if missing or unavailable."""
        if not self._is_available():
            return None
        try:
            resp = await self._es_manager.client.get(index=index, id=doc_id)  # type: ignore[union-attr]
            source = resp.get("_source")
            return source if isinstance(source, dict) else None
        except NotFoundError:
            return None
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning("Elasticsearch get_document failed (%s)", type(exc).__name__)
            return None

    async def delete_document(self, index: str, doc_id: str) -> bool:
        """Delete a document by ID; returns False if missing or unavailable."""
        if not self._is_available():
            return False
        try:
            resp = await self._es_manager.client.delete(index=index, id=doc_id)  # type: ignore[union-attr]
            return resp.get("result") == "deleted"
        except NotFoundError:
            return False
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning(
                "Elasticsearch delete_document failed (%s)", type(exc).__name__
            )
            return False

    async def search(
        self,
        index: str,
        *,
        query_text: Optional[str] = None,
        filters: Optional[Dict[str, Any]] = None,
        offset: int = 0,
        limit: int = 20,
    ) -> SearchResponse:
        """Execute full-text search with metadata filters and bounded pagination."""
        if offset < 0:
            raise ValueError("offset must be non-negative.")
        if limit < 1 or limit > MAX_SEARCH_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_SEARCH_LIMIT}.")

        if not self._is_available():
            return SearchResponse(total=0, offset=offset, limit=limit, hits=[])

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

        filter_clauses: List[Dict[str, Any]] = []
        if filters:
            for field, value in filters.items():
                filter_clauses.append({"term": {field: value}})

        query: Dict[str, Any]
        if must_clauses or filter_clauses:
            query = {
                "bool": {
                    "must": must_clauses if must_clauses else [{"match_all": {}}],
                    "filter": filter_clauses,
                }
            }
        else:
            query = {"match_all": {}}

        try:
            resp = await self._es_manager.client.search(  # type: ignore[union-attr]
                index=index,
                query=query,
                from_=offset,
                size=limit,
            )
        except NotFoundError:
            return SearchResponse(total=0, offset=offset, limit=limit, hits=[])
        except (ApiError, TransportError, TimeoutError, OSError) as exc:
            logger.warning("Elasticsearch search failed (%s)", type(exc).__name__)
            return SearchResponse(total=0, offset=offset, limit=limit, hits=[])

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
                SearchHit(
                    id=str(doc_id),
                    score=raw_hit.get("_score"),
                    source=source,
                )
            )

        return SearchResponse(
            total=total,
            offset=offset,
            limit=limit,
            hits=parsed_hits,
        )
