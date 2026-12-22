"""Live Neon PostgreSQL integration tests (skipped unless RUN_LIVE_DB_TESTS=1)."""

import os

import pytest
from fastapi.testclient import TestClient

from app.core.config import get_settings
from app.core.database import dispose_engine
from app.main import create_app

pytestmark = pytest.mark.live_db

_RUN_LIVE = os.getenv("RUN_LIVE_DB_TESTS") == "1"


@pytest.mark.skipif(
    not _RUN_LIVE,
    reason="Set RUN_LIVE_DB_TESTS=1 to execute live Neon PostgreSQL checks.",
)
@pytest.mark.asyncio
async def test_live_neon_database_health_endpoint() -> None:
    """Verify real Neon PostgreSQL connectivity via /api/v1/health/database."""
    settings = get_settings()
    if not settings.DATABASE_URL:
        pytest.skip("DATABASE_URL is not configured in environment/.env.")

    await dispose_engine()
    client = TestClient(create_app())
    response = client.get("/api/v1/health/database")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "healthy"
    assert payload["database"] == "connected"
    await dispose_engine()
