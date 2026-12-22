"""Mocked unit tests for ElasticsearchVectorService."""

import math
import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from elasticsearch import NotFoundError, TransportError

from app.core.config import Settings
from app.services.elasticsearch_vector_service import (
    VECTOR_FINDINGS_INDEX,
    ElasticsearchVectorService,
    VectorDocument,
    build_vector_index_mapping,
    validate_embedding,
)


def _settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        ELASTICSEARCH_URL="https://es.example.cloud:443",
        ELASTICSEARCH_API_KEY="es-key",
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _mock_manager(client):
    mgr = MagicMock()
    mgr.is_started = True
    mgr.client = client
    return mgr


def _sample_vector_doc(dim: int = 4, **overrides) -> VectorDocument:
    data = dict(
        doc_id=uuid.uuid4(),
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        category="architecture",
        evidence_type="finding",
        title="Vector retrieval design",
        content="Hybrid kNN and BM25 search over agent findings.",
        embedding=[0.1 * (i + 1) for i in range(dim)],
        metadata={"env": "dev"},
    )
    data.update(overrides)
    return VectorDocument(**data)


def test_vector_mapping_and_dimension_validation() -> None:
    """dense_vector mapping uses configured dimension; invalid dims/NaN/inf are rejected."""
    mapping = build_vector_index_mapping(384)
    emb_prop = mapping["properties"]["embedding"]
    assert emb_prop["type"] == "dense_vector"
    assert emb_prop["dims"] == 384
    assert emb_prop["index"] is True
    assert emb_prop["similarity"] == "cosine"

    # Valid dimension
    assert validate_embedding([1.0, 2.0, 3.0], 3) == [1.0, 2.0, 3.0]

    # Wrong dimension
    with pytest.raises(ValueError, match="dimension mismatch"):
        validate_embedding([1.0, 2.0], 3)

    # Missing / empty vector
    with pytest.raises(ValueError, match="non-empty"):
        validate_embedding(None, 3)
    with pytest.raises(ValueError, match="non-empty"):
        validate_embedding([], 3)

    # NaN and infinite values
    with pytest.raises(ValueError, match="NaN or infinite"):
        validate_embedding([1.0, math.nan, 3.0], 3)
    with pytest.raises(ValueError, match="NaN or infinite"):
        validate_embedding([1.0, math.inf, 3.0], 3)
    with pytest.raises(ValueError, match="NaN or infinite"):
        VectorDocument(
            doc_id=uuid.uuid4(),
            task_id=uuid.uuid4(),
            content="bad",
            embedding=[0.1, float("-inf")],
        )


@pytest.mark.asyncio
async def test_vector_index_creation_and_deterministic_indexing() -> None:
    """Vector index initializes with configured dims and indexes with deterministic doc_id."""
    client = MagicMock()
    client.indices = MagicMock()
    client.indices.exists = AsyncMock(return_value=False)
    client.indices.create = AsyncMock()
    client.index = AsyncMock(return_value={"result": "created"})

    service = ElasticsearchVectorService(
        _mock_manager(client), _settings(), embedding_dimension=4
    )
    assert await service.ensure_vector_index() is True
    client.indices.create.assert_awaited_once_with(
        index=VECTOR_FINDINGS_INDEX, mappings=build_vector_index_mapping(4)
    )

    doc = _sample_vector_doc(dim=4)
    assert await service.index_vector_document(doc) is True
    assert client.index.await_args.kwargs["id"] == str(doc.doc_id)

    # Mismatched doc dimension rejected before calling ES
    wrong_dim_doc = _sample_vector_doc(dim=3)
    with pytest.raises(ValueError, match="dimension mismatch"):
        await service.index_vector_document(wrong_dim_doc)


@pytest.mark.asyncio
async def test_knn_and_hybrid_search_with_filters_and_malformed_hits() -> None:
    """kNN and hybrid search pass filters, skip malformed hits, and handle missing index."""
    task_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    client = MagicMock()
    client.search = AsyncMock(
        side_effect=[
            {
                "hits": {
                    "total": {"value": 2},
                    "hits": [
                        {"_id": "v-1", "_score": 0.91, "_source": {"title": "Hit"}},
                        {"_id": None, "_source": "bad"},  # malformed skipped
                    ],
                }
            },
            {
                "hits": {
                    "total": {"value": 1},
                    "hits": [
                        {"_id": "v-2", "_score": 1.85, "_source": {"title": "Hybrid"}},
                    ],
                }
            },
            NotFoundError("index_not_found", meta=MagicMock(status=404), body={}),
        ]
    )

    service = ElasticsearchVectorService(
        _mock_manager(client), _settings(), embedding_dimension=4
    )
    filters = {
        "task_id": str(task_id),
        "agent_id": str(agent_id),
        "category": "architecture",
        "evidence_type": "finding",
    }

    knn_resp = await service.knn_search(
        [0.1, 0.2, 0.3, 0.4], filters=filters, k=5, num_candidates=20
    )
    assert knn_resp.total == 2
    assert len(knn_resp.hits) == 1
    assert knn_resp.hits[0].id == "v-1"
    knn_kw = client.search.await_args_list[0].kwargs
    assert knn_kw["knn"]["k"] == 5
    assert knn_kw["knn"]["num_candidates"] == 20
    assert len(knn_kw["knn"]["filter"]) == 4

    hyb_resp = await service.hybrid_search(
        "vector retrieval",
        [0.1, 0.2, 0.3, 0.4],
        filters={"task_id": str(task_id)},
        k=5,
        num_candidates=20,
        limit=10,
    )
    assert hyb_resp.total == 1
    assert hyb_resp.hits[0].id == "v-2"
    hyb_kw = client.search.await_args_list[1].kwargs
    assert "multi_match" in hyb_kw["query"]["bool"]["must"][0]
    assert hyb_kw["knn"]["field"] == "embedding"

    # Missing index returns empty SearchResponse safely
    missing_resp = await service.knn_search([0.1, 0.2, 0.3, 0.4])
    assert missing_resp.total == 0
    assert missing_resp.hits == []


@pytest.mark.asyncio
async def test_vector_service_sensitive_metadata_and_unavailable_es() -> None:
    """Sensitive metadata is rejected; unavailable or failing ES degrades safely."""
    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_vector_doc(dim=4, metadata={"api_key": "sk-secret"})

    unconf = ElasticsearchVectorService(
        None, Settings(_env_file=None), embedding_dimension=4
    )
    doc = _sample_vector_doc(dim=4)
    assert await unconf.ensure_vector_index() is False
    assert await unconf.index_vector_document(doc) is False
    assert (await unconf.knn_search([0.1, 0.2, 0.3, 0.4])).hits == []
    assert (await unconf.hybrid_search("q", [0.1, 0.2, 0.3, 0.4])).hits == []

    failing = MagicMock()
    failing.index = AsyncMock(side_effect=TransportError("timeout"))
    failing.search = AsyncMock(side_effect=TransportError("timeout"))
    svc = ElasticsearchVectorService(
        _mock_manager(failing), _settings(), embedding_dimension=4
    )
    assert await svc.index_vector_document(doc) is False
    assert (await svc.hybrid_search("q", [0.1, 0.2, 0.3, 0.4])).hits == []
