"""Asynchronous Redis connection manager using redis.asyncio."""

import logging
from typing import Optional
from urllib.parse import urlsplit

from redis.asyncio import ConnectionPool, Redis

from app.core.config import Settings, get_settings

logger = logging.getLogger("neurogrid.redis")


class RedisNotConfiguredError(RuntimeError):
    """Raised when Redis operations are requested without REDIS_URL."""


def validate_redis_url(raw_url: Optional[str]) -> str:
    """Validate that a Redis URL uses redis:// or rediss:// without exposing secrets."""
    if not raw_url or not raw_url.strip():
        raise RedisNotConfiguredError("REDIS_URL is not configured.")

    cleaned = raw_url.strip()
    scheme = urlsplit(cleaned).scheme.lower()
    if scheme not in ("redis", "rediss"):
        raise ValueError("Unsupported Redis URL scheme; expected redis:// or rediss://.")
    return cleaned


class RedisManager:
    """Lifecycle-managed async Redis connection pool and client."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._pool: Optional[ConnectionPool] = None
        self._client: Optional[Redis] = None

    @property
    def is_started(self) -> bool:
        """Return True when the connection pool and client are initialized."""
        return self._pool is not None and self._client is not None

    @property
    def client(self) -> Redis:
        """Return the active async Redis client."""
        if self._client is None:
            raise RedisNotConfiguredError("Redis client is not initialized.")
        return self._client

    async def start(self) -> None:
        """Create the connection pool once and initialize the Redis client."""
        url = validate_redis_url(self._settings.REDIS_URL)
        if self.is_started:
            return

        self._pool = ConnectionPool.from_url(
            url,
            max_connections=self._settings.REDIS_MAX_CONNECTIONS,
            socket_timeout=self._settings.REDIS_SOCKET_TIMEOUT_SECONDS,
            socket_connect_timeout=self._settings.REDIS_SOCKET_TIMEOUT_SECONDS,
            decode_responses=True,
        )
        self._client = Redis(connection_pool=self._pool)
        logger.info("Redis connection pool initialized")

    async def ping(self) -> bool:
        """Verify Redis connectivity via PING."""
        if not self.is_started or self._client is None:
            return False
        return bool(await self._client.ping())

    async def stop(self) -> None:
        """Close the Redis client and connection pool independently and safely."""
        if self._client is None and self._pool is None:
            return
        try:
            if self._client is not None:
                try:
                    await self._client.aclose()
                except Exception as exc:
                    logger.warning(
                        "Redis client close failed (%s)", type(exc).__name__
                    )
            if self._pool is not None:
                try:
                    await self._pool.aclose()
                except Exception as exc:
                    logger.warning(
                        "Redis pool close failed (%s)", type(exc).__name__
                    )
        finally:
            self._client = None
            self._pool = None
            logger.info("Redis connection pool closed")


_redis_manager: Optional[RedisManager] = None


def get_redis_manager() -> RedisManager:
    """Return the singleton RedisManager."""
    global _redis_manager
    if _redis_manager is None:
        _redis_manager = RedisManager(get_settings())
    return _redis_manager


async def dispose_redis_manager() -> None:
    """Close and clear the singleton RedisManager."""
    global _redis_manager
    if _redis_manager is not None:
        await _redis_manager.stop()
        _redis_manager = None
