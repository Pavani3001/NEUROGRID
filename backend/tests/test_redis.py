"""Unit tests for Redis connection manager, health endpoint, and lifecycle."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.core.redis import RedisManager, RedisNotConfiguredError, validate_redis_url
from app.main import create_app


def test_validate_redis_url_schemes() -> None:
    """Both redis:// and rediss:// are accepted; blank or invalid schemes fail safely."""
    assert validate_redis_url("redis://localhost:6379/0") == "redis://localhost:6379/0"
    assert (
        validate_redis_url("rediss://default:secret@host.upstash.io:6379")
        == "rediss://default:secret@host.upstash.io:6379"
    )

    with pytest.raises(RedisNotConfiguredError):
        validate_redis_url("")

    with pytest.raises(ValueError) as exc_info:
        validate_redis_url("http://default:secret@host:6379")
    assert "secret" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_redis_manager_pool_config_no_duplicate_pool_and_shutdown() -> None:
    """RedisManager configures pool options, avoids duplicate pools, and closes cleanly."""
    settings = Settings(
        _env_file=None,
        REDIS_URL="rediss://default:topsecret@ep.upstash.io:6379",
        REDIS_MAX_CONNECTIONS=10,
        REDIS_SOCKET_TIMEOUT_SECONDS=5.0,
    )
    mock_pool = AsyncMock()
    mock_client = AsyncMock()
    mock_client.ping = AsyncMock(return_value=True)

    with (
        patch(
            "app.core.redis.ConnectionPool.from_url", return_value=mock_pool
        ) as pool_from_url,
        patch("app.core.redis.Redis", return_value=mock_client),
    ):
        manager = RedisManager(settings)
        await manager.start()
        # Calling start() a second time must not create a duplicate pool
        await manager.start()

        assert manager.is_started is True
        assert await manager.ping() is True
        pool_from_url.assert_called_once_with(
            "rediss://default:topsecret@ep.upstash.io:6379",
            max_connections=10,
            socket_timeout=5.0,
            socket_connect_timeout=5.0,
            decode_responses=True,
        )

        await manager.stop()
        assert manager.is_started is False
        mock_client.aclose.assert_awaited_once()
        mock_pool.aclose.assert_awaited_once()


def test_redis_health_endpoint_unconfigured_healthy_and_unreachable() -> None:
    """GET /api/v1/health/redis reports unconfigured, healthy, and unreachable safely."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(_env_file=None)
    client = TestClient(app)

    # 1. Unconfigured
    res_unconf = client.get("/api/v1/health/redis")
    assert res_unconf.status_code == 503
    assert res_unconf.json()["redis"] == "not_configured"

    # 2. Healthy (TLS rediss://)
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        REDIS_URL="rediss://default:myredispass@redis.example.com:6379",
    )
    mock_mgr = MagicMock()
    mock_mgr.start = AsyncMock()
    mock_mgr.ping = AsyncMock(return_value=True)
    mock_mgr.stop = AsyncMock()

    with patch("app.services.redis_health_service.RedisManager", return_value=mock_mgr):
        res_ok = client.get("/api/v1/health/redis")
    assert res_ok.status_code == 200
    data_ok = res_ok.json()
    assert data_ok["status"] == "healthy"
    assert data_ok["redis"] == "connected"
    assert isinstance(data_ok["latency_ms"], float)
    assert "myredispass" not in res_ok.text
    assert "redis.example.com" not in res_ok.text

    # 3. Unreachable (exception containing credentials must never leak)
    mock_mgr.ping = AsyncMock(
        side_effect=ConnectionError(
            "Error connecting to rediss://default:myredispass@redis.example.com:6379"
        )
    )
    with patch("app.services.redis_health_service.RedisManager", return_value=mock_mgr):
        res_down = client.get("/api/v1/health/redis")
    assert res_down.status_code == 503
    data_down = res_down.json()
    assert data_down["status"] == "unavailable"
    assert data_down["redis"] == "unreachable"
    assert data_down["detail"] == "Redis connectivity check failed."
    assert "myredispass" not in res_down.text
    assert "redis.example.com" not in res_down.text


@pytest.mark.asyncio
async def test_redis_manager_stop_closes_pool_when_client_fails_and_repeats_safely() -> None:
    """Pool aclose() runs even if client.aclose() fails, and repeated stop() is safe."""
    settings = Settings(_env_file=None, REDIS_URL="redis://localhost:6379/0")
    mock_pool = AsyncMock()
    mock_client = AsyncMock()
    mock_client.aclose.side_effect = RuntimeError("client close failed")

    with (
        patch("app.core.redis.ConnectionPool.from_url", return_value=mock_pool),
        patch("app.core.redis.Redis", return_value=mock_client),
    ):
        manager = RedisManager(settings)
        await manager.start()
        await manager.stop()
        # Repeated shutdown must be a safe no-op
        await manager.stop()

    assert manager.is_started is False
    mock_client.aclose.assert_awaited_once()
    mock_pool.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_lifespan_disposes_kafka_and_db_when_redis_dispose_fails() -> None:
    """Failure of dispose_redis_manager() must not skip Kafka or DB cleanup."""
    app = create_app()
    with (
        patch(
            "app.main.get_settings",
            return_value=Settings(_env_file=None),
        ),
        patch(
            "app.main.dispose_redis_manager",
            side_effect=RuntimeError("redis dispose failed"),
        ) as mock_redis_dispose,
        patch("app.main.dispose_kafka_producer", new=AsyncMock()) as mock_kafka_dispose,
        patch("app.main.dispose_engine", new=AsyncMock()) as mock_db_dispose,
    ):
        async with app.router.lifespan_context(app):
            pass

    mock_redis_dispose.assert_awaited_once()
    mock_kafka_dispose.assert_awaited_once()
    mock_db_dispose.assert_awaited_once()
