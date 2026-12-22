"""Mocked unit tests for RedisCacheService."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError

from app.core.config import Settings
from app.services.redis_cache_service import (
    CachedAgentConfig,
    CachedWorkflowConfig,
    RedisCacheService,
)


def _settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        REDIS_URL="rediss://default:secret@redis.example.com:6379",
        REDIS_KEY_PREFIX="neurogrid",
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _mock_manager(client):
    mgr = MagicMock()
    mgr.is_started = True
    mgr.client = client
    return mgr


@pytest.mark.asyncio
async def test_cache_set_get_delete_and_ttl() -> None:
    """Cache set/get/delete use namespaced keys, JSON validation, and 300s default TTL."""
    agent_id = uuid.uuid4()
    wf_id = uuid.uuid4()
    store = {}

    client = MagicMock()

    async def _set(key, value, ex=None):
        store[key] = (value, ex)
        return True

    async def _get(key):
        return store[key][0] if key in store else None

    async def _delete(key):
        return 1 if store.pop(key, None) is not None else 0

    client.set = AsyncMock(side_effect=_set)
    client.get = AsyncMock(side_effect=_get)
    client.delete = AsyncMock(side_effect=_delete)

    cache = RedisCacheService(_mock_manager(client), _settings())
    assert cache.agent_key(agent_id) == f"neurogrid:cache:agent:{agent_id}"
    assert cache.workflow_key(wf_id) == f"neurogrid:cache:workflow:{wf_id}"

    agent_cfg = CachedAgentConfig(
        id=agent_id,
        name="planner-1",
        role="planner",
        system_prompt="Plan tasks.",
        model_provider="openai",
        model_name="gpt-4o",
        configuration={"temperature": 0.2},
    )
    assert await cache.set(cache.agent_key(agent_id), agent_cfg) is True
    assert store[cache.agent_key(agent_id)][1] == 300

    loaded_agent = await cache.get(cache.agent_key(agent_id), model=CachedAgentConfig)
    assert loaded_agent is not None
    assert loaded_agent.name == "planner-1"

    wf_cfg = CachedWorkflowConfig(
        id=wf_id, name="wf-1", status="active", configuration={"steps": 3}
    )
    assert await cache.set(cache.workflow_key(wf_id), wf_cfg, ttl=120) is True
    assert store[cache.workflow_key(wf_id)][1] == 120

    assert await cache.invalidate_agent(agent_id) is True
    assert await cache.get(cache.agent_key(agent_id), model=CachedAgentConfig) is None
    assert await cache.invalidate_workflow(wf_id) is True
    assert await cache.get(cache.workflow_key(wf_id), model=CachedWorkflowConfig) is None


@pytest.mark.asyncio
async def test_cache_aside_get_or_set_hit_miss_and_loader_exception() -> None:
    """get_or_set returns cached hit without calling loader, loads on miss, and propagates loader errors."""
    store = {}
    client = MagicMock()

    async def _set(key, value, ex=None):
        store[key] = (value, ex)
        return True

    async def _get(key):
        return store[key][0] if key in store else None

    client.set = AsyncMock(side_effect=_set)
    client.get = AsyncMock(side_effect=_get)

    cache = RedisCacheService(_mock_manager(client), _settings())
    loader = AsyncMock(return_value={"name": "wf-alpha", "status": "active"})

    # 1. Cache miss -> invokes loader and caches result
    res1 = await cache.get_or_set("neurogrid:cache:workflow:1", loader)
    assert res1 == {"name": "wf-alpha", "status": "active"}
    loader.assert_awaited_once()

    # 2. Cache hit -> does not invoke loader again
    res2 = await cache.get_or_set("neurogrid:cache:workflow:1", loader)
    assert res2 == {"name": "wf-alpha", "status": "active"}
    loader.assert_awaited_once()

    # 3. Loader exception propagates cleanly
    failing_loader = AsyncMock(side_effect=RuntimeError("neon query failed"))
    with pytest.raises(RuntimeError, match="neon query failed"):
        await cache.get_or_set("neurogrid:cache:workflow:2", failing_loader)


@pytest.mark.asyncio
async def test_cache_malformed_json_and_sensitive_rejection() -> None:
    """Malformed JSON returns cache miss (None); sensitive keys and bad TTL raise ValueError."""
    client = MagicMock()
    client.get = AsyncMock(side_effect=["{bad-json", '{"id": "not-a-uuid"}'])

    cache = RedisCacheService(_mock_manager(client), _settings())
    assert await cache.get("k1") is None
    assert await cache.get("k2", model=CachedAgentConfig) is None

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        CachedAgentConfig(
            id=uuid.uuid4(),
            name="bad",
            role="r",
            system_prompt="s",
            model_provider="p",
            model_name="m",
            configuration={"api_key": "sk-secret"},
        )

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        await cache.set("k3", {"nested": {"password": "secret"}})

    with pytest.raises(ValueError, match="TTL"):
        await cache.set("k4", {"ok": True}, ttl=0)


@pytest.mark.asyncio
async def test_cache_redis_unavailable_fallback() -> None:
    """Redis unavailability falls back to loader on get_or_set and never claims write success."""
    failing_client = MagicMock()
    failing_client.get = AsyncMock(side_effect=RedisError("down"))
    failing_client.set = AsyncMock(side_effect=RedisError("down"))
    failing_client.delete = AsyncMock(side_effect=RedisError("down"))

    cache = RedisCacheService(_mock_manager(failing_client), _settings())
    assert await cache.get("k") is None
    assert await cache.set("k", {"a": 1}) is False
    assert await cache.delete("k") is False

    # Unconfigured Redis also returns False / falls back to loader
    unconf = RedisCacheService(None, Settings(_env_file=None))
    loader = AsyncMock(return_value={"id": "from-neon"})
    result = await unconf.get_or_set("k", loader)
    assert result == {"id": "from-neon"}
    loader.assert_awaited_once()
