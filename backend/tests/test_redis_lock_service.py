"""Mocked unit tests for RedisLockService."""

from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError

from app.core.config import Settings
from app.services.redis_lock_service import (
    _RELEASE_LUA,
    _RENEW_LUA,
    LockAcquisitionError,
    RedisLockService,
)


def _settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        REDIS_URL="rediss://default:secret@redis.example.com:6379",
        REDIS_KEY_PREFIX="neurogrid",
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _in_memory_redis_client():
    """Create an async mock Redis client simulating SET NX PX and Lua release/renew."""
    store = {}
    client = MagicMock()

    async def _set(key, value, nx=False, px=None):
        if nx and key in store:
            return None
        store[key] = (value, px)
        return True

    async def _eval(script, numkeys, key, token, *args):
        assert numkeys == 1
        entry = store.get(key)
        if script == _RELEASE_LUA:
            if entry is not None and entry[0] == token:
                del store[key]
                return 1
            return 0
        if script == _RENEW_LUA:
            if entry is not None and entry[0] == token:
                store[key] = (entry[0], int(args[0]))
                return 1
            return 0
        raise AssertionError("Unexpected Lua script")

    client.set = AsyncMock(side_effect=_set)
    client.eval = AsyncMock(side_effect=_eval)
    client._store = store
    return client


def _mock_manager(client):
    mgr = MagicMock()
    mgr.is_started = True
    mgr.client = client
    return mgr


@pytest.mark.asyncio
async def test_acquire_owner_renew_and_release() -> None:
    """Successful acquisition, owner renewal, and owner release via Lua scripts."""
    client = _in_memory_redis_client()
    locks = RedisLockService(_mock_manager(client), _settings())

    token = await locks.acquire("task:123", ttl_seconds=10)
    assert token is not None and len(token) >= 32
    assert "neurogrid:locks:task:123" in client._store

    assert await locks.renew("task:123", token, ttl_seconds=20) is True
    assert client._store["neurogrid:locks:task:123"][1] == 20000

    assert await locks.release("task:123", token) is True
    assert "neurogrid:locks:task:123" not in client._store


@pytest.mark.asyncio
async def test_contention_wrong_token_rejection_and_expired_reacquisition() -> None:
    """Contended locks reject second worker; wrong token cannot release/renew; expired can reacquire."""
    client = _in_memory_redis_client()
    locks = RedisLockService(_mock_manager(client), _settings())

    token1 = await locks.acquire("job:1", ttl_seconds=5)
    assert token1 is not None

    # Contended
    assert await locks.acquire("job:1", ttl_seconds=5) is None

    # Wrong token cannot release or renew
    assert await locks.release("job:1", "wrong-token") is False
    assert await locks.renew("job:1", "wrong-token", ttl_seconds=15) is False
    assert "neurogrid:locks:job:1" in client._store

    # Simulate TTL expiration
    client._store.clear()
    assert await locks.release("job:1", token1) is False
    assert await locks.renew("job:1", token1, ttl_seconds=15) is False

    token2 = await locks.acquire("job:1", ttl_seconds=5)
    assert token2 is not None and token2 != token1


@pytest.mark.asyncio
async def test_bounded_wait_timeout_succeeds_and_times_out() -> None:
    """Bounded waiting retries until lock frees or wait_timeout_seconds elapses."""
    client = MagicMock()
    client.set = AsyncMock(side_effect=[None, None, True])
    locks = RedisLockService(
        _mock_manager(client), _settings(), poll_interval_seconds=0.005
    )

    token = await locks.acquire("wait-key", ttl_seconds=5, wait_timeout_seconds=0.5)
    assert token is not None
    assert client.set.await_count == 3

    # Always contended -> returns None after bounded timeout
    client.set = AsyncMock(return_value=None)
    assert (
        await locks.acquire("wait-key", ttl_seconds=5, wait_timeout_seconds=0.02)
        is None
    )


@pytest.mark.asyncio
async def test_context_manager_cleanup_and_failure() -> None:
    """Async context manager releases on normal exit and exception, and raises if unacquired."""
    client = _in_memory_redis_client()
    locks = RedisLockService(_mock_manager(client), _settings())

    async with locks.lock("ctx:1", ttl_seconds=10) as token:
        assert "neurogrid:locks:ctx:1" in client._store
        assert token is not None
    assert "neurogrid:locks:ctx:1" not in client._store

    # Exception inside block still releases lock
    with pytest.raises(RuntimeError, match="boom"):
        async with locks.lock("ctx:2", ttl_seconds=10):
            raise RuntimeError("boom")
    assert "neurogrid:locks:ctx:2" not in client._store

    # Contended lock raises LockAcquisitionError
    await locks.acquire("ctx:3", ttl_seconds=10)
    with pytest.raises(LockAcquisitionError):
        async with locks.lock("ctx:3", ttl_seconds=10):
            pass


@pytest.mark.asyncio
async def test_redis_unavailable_and_unexpected_eval_results() -> None:
    """Redis unavailable, errors, invalid inputs, and unknown eval results fail safely."""
    unconf = RedisLockService(None, Settings(_env_file=None))
    assert await unconf.acquire("k", ttl_seconds=5) is None
    assert await unconf.release("k", "tok") is False
    assert await unconf.renew("k", "tok", ttl_seconds=5) is False

    failing_client = MagicMock()
    failing_client.set = AsyncMock(side_effect=RedisError("down"))
    failing_client.eval = AsyncMock(side_effect=[RedisError("down"), "unexpected"])
    locks = RedisLockService(_mock_manager(failing_client), _settings())

    assert await locks.acquire("k", ttl_seconds=5) is None
    assert await locks.release("k", "tok") is False
    assert await locks.renew("k", "tok", ttl_seconds=5) is False  # "unexpected" != 1

    with pytest.raises(ValueError):
        await locks.acquire("invalid lock name", ttl_seconds=5)
    with pytest.raises(ValueError):
        await locks.acquire("valid", ttl_seconds=0)
