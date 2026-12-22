"""Tests for health endpoints, configuration, and centralized error handling."""

from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.core.exceptions import NotFoundError
from app.main import create_app


def _make_client() -> TestClient:
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(_env_file=None)
    return TestClient(app)


def test_root_health_endpoint() -> None:
    """GET /health should return 200 and accurate unconfigured integration states."""
    client = _make_client()
    response = client.get("/health")
    assert response.status_code == 200

    data = response.json()
    assert data["status"] == "ok"
    assert data["service"] == "neurogrid-backend"
    assert "timestamp" in data
    assert data["integrations"] == {
        "database": "not_configured",
        "kafka": "not_configured",
        "redis": "not_configured",
        "elasticsearch": "not_configured",
        "llm": "not_configured",
    }


def test_api_v1_health_endpoint() -> None:
    """GET /api/v1/health should return 200 and match the health payload."""
    client = _make_client()
    response = client.get("/api/v1/health")
    assert response.status_code == 200

    data = response.json()
    assert data["status"] == "ok"
    assert data["service"] == "neurogrid-backend"
    assert all(value == "not_configured" for value in data["integrations"].values())


def test_centralized_http_404_error_format() -> None:
    """Unknown routes should return the standardized error envelope."""
    client = _make_client()
    response = client.get("/api/v1/does-not-exist")
    assert response.status_code == 404

    payload = response.json()
    assert "error" in payload
    assert payload["error"]["code"] == "http_error"
    assert "message" in payload["error"]


def test_app_error_handler_format() -> None:
    """Custom AppError subclasses should serialize with structured error codes."""
    app = create_app()

    @app.get("/_test/not-found")
    async def trigger_not_found() -> None:
        raise NotFoundError("Agent not found", details={"agent_id": "test"})

    client = TestClient(app)
    response = client.get("/_test/not-found")
    assert response.status_code == 404
    assert response.json() == {
        "error": {
            "code": "not_found",
            "message": "Agent not found",
            "details": {"agent_id": "test"},
        }
    }


def test_settings_development_defaults() -> None:
    """Settings should default to development mode with optional cloud keys unset."""
    settings = Settings(_env_file=None)
    assert settings.APP_ENV == "development"
    assert settings.is_development is True
    assert settings.DATABASE_URL is None
    assert settings.KAFKA_BOOTSTRAP_SERVERS is None
    assert settings.REDIS_URL is None
    assert settings.ELASTICSEARCH_URL is None
    assert settings.LLM_API_KEY is None
