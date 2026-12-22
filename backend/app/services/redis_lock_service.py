"""Production-conscious Redis distributed lock service using Lua ownership checks."""

import asyncio
import logging
import secrets
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional

from redis.exceptions import RedisError

from app.core.config import Settings
from app.core.redis import RedisManager

logger = logging.getLogger("neurogrid.redis_lock")

_RELEASE_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

_RENEW_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
else
    return 0
end
"""


class LockAcquisitionError(RuntimeError):
    """Raised when a distributed lock cannot be acquired."""


class RedisLockService:
    """Lease-based distributed locks backed by Redis SET NX PX and Lua scripts."""

    def __init__(
        self,
        redis_manager: Optional[RedisManager],
        settings: Settings,
        *,
        poll_interval_seconds: float = 0.05,
    ) -> None:
        self._redis_manager = redis_manager
        self._settings = settings
        self._poll_interval = max(0.005, poll_interval_seconds)

    def _lock_key(self, lock_name: str) -> str:
        clean = lock_name.strip()
        if not clean or len(clean) > 128 or any(ch.isspace() for ch in clean):
            raise ValueError("Invalid lock_name; expected non-empty name without spaces.")
        return self._settings.redis_key(f"locks:{clean}")

    def _to_ttl_ms(self, ttl_seconds: float) -> int:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive.")
        ttl_ms = int(round(ttl_seconds * 1000))
        if ttl_ms < 1:
            raise ValueError("ttl_seconds is too small.")
        return ttl_ms

    def _is_available(self) -> bool:
        return (
            self._settings.is_redis_configured
            and self._redis_manager is not None
            and self._redis_manager.is_started
        )

    async def acquire(
        self,
        lock_name: str,
        ttl_seconds: float,
        wait_timeout_seconds: float = 0.0,
    ) -> Optional[str]:
        """Attempt to acquire a distributed lock; returns ownership token or None."""
        key = self._lock_key(lock_name)
        ttl_ms = self._to_ttl_ms(ttl_seconds)
        if wait_timeout_seconds < 0:
            raise ValueError("wait_timeout_seconds must be non-negative.")

        if not self._is_available():
            return None

        token = secrets.token_urlsafe(32)
        deadline = time.monotonic() + wait_timeout_seconds
        client = self._redis_manager.client  # type: ignore[union-attr]

        while True:
            try:
                result = await client.set(key, token, nx=True, px=ttl_ms)
                if result is True or result == "OK":
                    return token
            except (RedisError, TimeoutError, OSError) as exc:
                logger.warning("Redis lock acquire failed (%s)", type(exc).__name__)
                return None

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            await asyncio.sleep(min(self._poll_interval, remaining))

    async def release(self, lock_name: str, token: str) -> bool:
        """Release a lock only if the stored value matches the ownership token."""
        key = self._lock_key(lock_name)
        if not token:
            raise ValueError("Ownership token must be non-empty.")
        if not self._is_available():
            return False

        try:
            result = await self._redis_manager.client.eval(  # type: ignore[union-attr]
                _RELEASE_LUA, 1, key, token
            )
            return result == 1
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis lock release failed (%s)", type(exc).__name__)
            return False

    async def renew(
        self, lock_name: str, token: str, ttl_seconds: float
    ) -> bool:
        """Extend lock TTL only if the stored value matches the ownership token."""
        key = self._lock_key(lock_name)
        if not token:
            raise ValueError("Ownership token must be non-empty.")
        ttl_ms = self._to_ttl_ms(ttl_seconds)
        if not self._is_available():
            return False

        try:
            result = await self._redis_manager.client.eval(  # type: ignore[union-attr]
                _RENEW_LUA, 1, key, token, str(ttl_ms)
            )
            return result == 1
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis lock renew failed (%s)", type(exc).__name__)
            return False

    @asynccontextmanager
    async def lock(
        self,
        lock_name: str,
        ttl_seconds: float,
        wait_timeout_seconds: float = 0.0,
    ) -> AsyncIterator[str]:
        """Acquire a distributed lock and guarantee owner-verified release on exit."""
        token = await self.acquire(
            lock_name,
            ttl_seconds=ttl_seconds,
            wait_timeout_seconds=wait_timeout_seconds,
        )
        if token is None:
            raise LockAcquisitionError(f"Could not acquire lock '{lock_name}'.")
        try:
            yield token
        finally:
            await self.release(lock_name, token)
