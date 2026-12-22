"""Mocked unit tests for ElasticsearchIndexService."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from elasticsearch import NotFoundError, TransportError

from app.core.config import Settings
from app.services.elasticsearch_index_service import (
    EVIDENCE_INDEX,
    EVIDENCE_MAPPING,
    FINDINGS_INDEX,
    FINDINGS_MAPPING,
    ElasticsearchIndexService,
    EvidenceDocument,
    FindingDocument,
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


def _sample_finding(**overrides) -> FindingDocument:
    data = dict(
        finding_id=uuid.uuid4(),
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        title="Kafka consumer lag spike",
        content="Detected consumer lag on partition 0.",
        category="performance",
        confidence=0.92,
        source="agent-observer",
        metadata={"env": "dev"},
    )
    data.update(overrides)
    return FindingDocument(**data)


def _sample_evidence(**overrides) -> EvidenceDocument:
    data = dict(
        evidence_id=uuid.uuid4(),
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        finding_id=uuid.uuid4(),
        evidence_type="log_snippet",
        content="lag=420 at offset 1002",
        source_url="https://logs.example.com/1",
        metadata={"partition": 0},
    )
    data.update(overrides)
    return EvidenceDocument(**data)


def test_index_mappings_structure() -> None:
    """Versioned findings and evidence mappings define keyword, text, date, and float fields."""
    assert FINDINGS_INDEX == "neurogrid-findings-v1"
    assert EVIDENCE_INDEX == "neurogrid-evidence-v1"
    assert FINDINGS_MAPPING["properties"]["finding_id"]["type"] == "keyword"
    assert FINDINGS_MAPPING["properties"]["content"]["type"] == "text"
    assert FINDINGS_MAPPING["properties"]["confidence"]["type"] == "float"
    assert FINDINGS_MAPPING["properties"]["created_at"]["type"] == "date"
    assert EVIDENCE_MAPPING["properties"]["evidence_id"]["type"] == "keyword"
    assert EVIDENCE_MAPPING["properties"]["content"]["type"] == "text"
    assert EVIDENCE_MAPPING["properties"]["created_at"]["type"] == "date"


@pytest.mark.asyncio
async def test_ensure_indices_creates_missing_indices() -> None:
    """ensure_indices checks existence and creates missing versioned indices with mappings."""
    client = MagicMock()
    client.indices = MagicMock()
    client.indices.exists = AsyncMock(side_effect=[False, True])
    client.indices.create = AsyncMock()

    service = ElasticsearchIndexService(_mock_manager(client), _settings())
    assert await service.ensure_indices() is True
    assert client.indices.exists.await_count == 2
    client.indices.create.assert_awaited_once_with(
        index=FINDINGS_INDEX, mappings=FINDINGS_MAPPING
    )


@pytest.mark.asyncio
async def test_index_get_and_delete_document() -> None:
    """Indexing uses deterministic IDs; get and delete handle found and missing docs."""
    finding = _sample_finding()
    evidence = _sample_evidence()

    client = MagicMock()
    client.index = AsyncMock(return_value={"result": "created"})
    client.get = AsyncMock(
        side_effect=[
            {"_source": {"title": finding.title}},
            NotFoundError("not_found", meta=MagicMock(status=404), body={}),
        ]
    )
    client.delete = AsyncMock(
        side_effect=[
            {"result": "deleted"},
            NotFoundError("not_found", meta=MagicMock(status=404), body={}),
        ]
    )

    service = ElasticsearchIndexService(_mock_manager(client), _settings())
    assert await service.index_finding(finding) is True
    assert client.index.await_args.kwargs["id"] == str(finding.finding_id)
    assert await service.index_evidence(evidence) is True

    doc = await service.get_document(FINDINGS_INDEX, str(finding.finding_id))
    assert doc == {"title": finding.title}
    assert await service.get_document(FINDINGS_INDEX, "missing") is None

    assert await service.delete_document(FINDINGS_INDEX, str(finding.finding_id)) is True
    assert await service.delete_document(FINDINGS_INDEX, "missing") is False


@pytest.mark.asyncio
async def test_bulk_index_reports_partial_failures() -> None:
    """Partial bulk failures are explicitly reported and never silently discarded."""
    f1 = _sample_finding()
    f2 = _sample_finding()
    client = MagicMock()
    client.bulk = AsyncMock(
        return_value={
            "errors": True,
            "items": [
                {"index": {"_id": str(f1.finding_id), "status": 201}},
                {
                    "index": {
                        "_id": str(f2.finding_id),
                        "status": 400,
                        "error": {"type": "mapper_parsing_exception"},
                    }
                },
            ],
        }
    )

    service = ElasticsearchIndexService(_mock_manager(client), _settings())
    res = await service.bulk_index_findings([f1, f2])
    assert res.succeeded == 1
    assert res.failed == 1
    assert res.failed_ids == [str(f2.finding_id)]
    assert res.unavailable is False


@pytest.mark.asyncio
async def test_search_filtering_pagination_malformed_and_missing_index() -> None:
    """Search supports full-text query, metadata filters, pagination, and skips malformed hits."""
    client = MagicMock()
    client.search = AsyncMock(
        side_effect=[
            {
                "hits": {
                    "total": {"value": 2},
                    "hits": [
                        {"_id": "id-1", "_score": 1.5, "_source": {"title": "Valid"}},
                        {"_id": "", "_source": "malformed"},  # skipped safely
                    ],
                }
            },
            NotFoundError("index_not_found", meta=MagicMock(status=404), body={}),
        ]
    )

    service = ElasticsearchIndexService(_mock_manager(client), _settings())
    resp = await service.search(
        FINDINGS_INDEX,
        query_text="kafka lag",
        filters={"category": "performance"},
        offset=10,
        limit=25,
    )
    assert resp.total == 2
    assert resp.offset == 10
    assert resp.limit == 25
    assert len(resp.hits) == 1
    assert resp.hits[0].id == "id-1"
    assert resp.hits[0].score == 1.5

    # Verify query structure passed to ES
    call_kw = client.search.await_args_list[0].kwargs
    assert call_kw["from_"] == 10
    assert call_kw["size"] == 25
    assert call_kw["query"]["bool"]["filter"] == [{"term": {"category": "performance"}}]

    # Missing index returns empty SearchResponse safely
    missing_resp = await service.search(FINDINGS_INDEX, query_text="anything")
    assert missing_resp.total == 0
    assert missing_resp.hits == []

    # Invalid pagination rejected
    with pytest.raises(ValueError):
        await service.search(FINDINGS_INDEX, offset=-1)
    with pytest.raises(ValueError):
        await service.search(FINDINGS_INDEX, limit=101)


@pytest.mark.asyncio
async def test_sensitive_metadata_rejected_and_unavailable_es_graceful() -> None:
    """Sensitive keys are rejected; unconfigured or failing ES never claims success."""
    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_finding(metadata={"api_key": "sk-secret"})

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_evidence(metadata={"nested": {"password": "secret"}})

    # Unconfigured ES
    unconf = ElasticsearchIndexService(None, Settings(_env_file=None))
    f = _sample_finding()
    assert await unconf.ensure_indices() is False
    assert await unconf.index_finding(f) is False
    bulk_res = await unconf.bulk_index_findings([f])
    assert bulk_res.unavailable is True and bulk_res.failed == 1
    assert await unconf.get_document(FINDINGS_INDEX, str(f.finding_id)) is None
    assert await unconf.delete_document(FINDINGS_INDEX, str(f.finding_id)) is False
    assert (await unconf.search(FINDINGS_INDEX, query_text="test")).hits == []

    # TransportError on live calls
    failing = MagicMock()
    failing.index = AsyncMock(side_effect=TransportError("timeout"))
    failing.search = AsyncMock(side_effect=TransportError("timeout"))
    svc = ElasticsearchIndexService(_mock_manager(failing), _settings())
    assert await svc.index_finding(f) is False
    assert (await svc.search(FINDINGS_INDEX, query_text="test")).hits == []
