"""Mocked unit tests for ElasticsearchManager, health endpoint, and lifespan."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.core.elasticsearch import (
    ElasticsearchManager,
    ElasticsearchNotConfiguredError,
    build_elasticsearch_kwargs,
    validate_elasticsearch_url,
)
from app.main import create_app


def test_validate_url_and_auth_kwargs() -> None:
    """HTTPS/HTTP URLs and API-key / basic-auth kwargs are constructed safely."""
    assert (
        validate_elasticsearch_url("https://es.example.cloud:443")
        == "https://es.example.cloud:443"
    )
    with pytest.raises(ElasticsearchNotConfiguredError):
        validate_elasticsearch_url("")
    with pytest.raises(ValueError) as exc_info:
        validate_elasticsearch_url("ftp://user:secret@es.example.com")
    assert "secret" not in str(exc_info.value)

    api_key_settings = Settings(
        _env_file=None,
        ELASTICSEARCH_URL="https://es.example.cloud:443",
        ELASTICSEARCH_API_KEY="es-api-key-123",
        ELASTICSEARCH_USERNAME="elastic",
        ELASTICSEARCH_PASSWORD="ignored",
        ELASTICSEARCH_VERIFY_CERTS=True,
        ELASTICSEARCH_REQUEST_TIMEOUT_SECONDS=12.0,
    )
    kw1 = build_elasticsearch_kwargs(api_key_settings)
    assert kw1["api_key"] == "es-api-key-123"
    assert "basic_auth" not in kw1
    assert kw1["verify_certs"] is True
    assert kw1["request_timeout"] == 12.0

    basic_settings = Settings(
        _env_file=None,
        ELASTICSEARCH_URL="https://es.example.cloud:443",
        ELASTICSEARCH_USERNAME="elastic",
        ELASTICSEARCH_PASSWORD="pw",
    )
    kw2 = build_elasticsearch_kwargs(basic_settings)
    assert kw2["basic_auth"] == ("elastic", "pw")


@pytest.mark.asyncio
async def test_elasticsearch_manager_lifecycle_and_repeated_shutdown() -> None:
    """ElasticsearchManager starts once, pings, and supports repeated close()."""
    settings = Settings(
        _env_file=None,
        ELASTICSEARCH_URL="https://es.example.cloud:443",
        ELASTICSEARCH_API_KEY="key",
    )
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)

    with patch(
        "app.core.elasticsearch.AsyncElasticsearch", return_value=mock_client
    ) as es_cls:
        mgr = ElasticsearchManager(settings)
        await mgr.start()
        await mgr.start()  # idempotent
        assert mgr.is_started is True
        assert await mgr.ping() is True
        es_cls.assert_called_once()

        await mgr.stop()
        await mgr.stop()  # repeated shutdown safe
        assert mgr.is_started is False
        mock_client.close.assert_awaited_once()


def test_elasticsearch_health_endpoint_states_and_redaction() -> None:
    """GET /api/v1/health/elasticsearch distinguishes unconfigured, connected, unreachable."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(_env_file=None)
    client = TestClient(app)

    # 1. Unconfigured
    r_unconf = client.get("/api/v1/health/elasticsearch")
    assert r_unconf.status_code == 503
    assert r_unconf.json()["elasticsearch"] == "not_configured"

    # 2. Connected
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        ELASTICSEARCH_URL="https://secret-es-host.cloud:9243",
        ELASTICSEARCH_API_KEY="super-secret-es-key",
    )
    mock_mgr = MagicMock()
    mock_mgr.start = AsyncMock()
    mock_mgr.ping = AsyncMock(return_value=True)
    mock_mgr.stop = AsyncMock()

    with patch(
        "app.services.elasticsearch_health_service.ElasticsearchManager",
        return_value=mock_mgr,
    ):
        r_ok = client.get("/api/v1/health/elasticsearch")
    assert r_ok.status_code == 200
    assert r_ok.json()["status"] == "healthy"
    assert r_ok.json()["elasticsearch"] == "connected"
    assert isinstance(r_ok.json()["latency_ms"], float)
    assert "super-secret-es-key" not in r_ok.text
    assert "secret-es-host.cloud" not in r_ok.text

    # 3. Unreachable (must redact credentials and URLs)
    mock_mgr.ping = AsyncMock(
        side_effect=ConnectionError(
            "Failed https://secret-es-host.cloud:9243 with super-secret-es-key"
        )
    )
    with patch(
        "app.services.elasticsearch_health_service.ElasticsearchManager",
        return_value=mock_mgr,
    ):
        r_down = client.get("/api/v1/health/elasticsearch")
    assert r_down.status_code == 503
    assert r_down.json()["elasticsearch"] == "unreachable"
    assert r_down.json()["detail"] == "Elasticsearch connectivity check failed."
    assert "super-secret-es-key" not in r_down.text
    assert "secret-es-host.cloud" not in r_down.text


@pytest.mark.asyncio
async def test_lifespan_degraded_es_startup_and_independent_shutdown() -> None:
    """Degraded ES startup succeeds and ES dispose failure does not block other cleanups."""
    app = create_app()
    es_settings = Settings(
        _env_file=None,
        ELASTICSEARCH_URL="https://es.example.cloud:443",
        ELASTICSEARCH_API_KEY="key",
    )
    failing_es_mgr = MagicMock()
    failing_es_mgr.start = AsyncMock()
    failing_es_mgr.ping = AsyncMock(side_effect=ConnectionError("es down"))

    with (
        patch("app.main.get_settings", return_value=es_settings),
        patch("app.main.get_elasticsearch_manager", return_value=failing_es_mgr),
        patch(
            "app.main.dispose_elasticsearch_manager",
            side_effect=RuntimeError("es close error"),
        ) as mock_es_dispose,
        patch("app.main.dispose_redis_manager", new=AsyncMock()) as mock_redis_dispose,
        patch("app.main.dispose_kafka_producer", new=AsyncMock()) as mock_kafka_dispose,
        patch("app.main.dispose_engine", new=AsyncMock()) as mock_db_dispose,
    ):
        async with app.router.lifespan_context(app):
            pass

    mock_es_dispose.assert_awaited_once()
    mock_redis_dispose.assert_awaited_once()
    mock_kafka_dispose.assert_awaited_once()
    mock_db_dispose.assert_awaited_once()
