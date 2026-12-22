"""Mocked unit tests for RedisStateService."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError, WatchError

from app.core.config import Settings
from app.services.redis_state_service import (
    ExecutionStateRecord,
    RedisStateService,
    TaskStateRecord,
)


def _settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        REDIS_URL="rediss://default:secret@redis.example.com:6379",
        REDIS_KEY_PREFIX="neurogrid",
        REDIS_STATE_TTL_SECONDS=3600,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _mock_manager(client):
    mgr = MagicMock()
    mgr.is_started = True
    mgr.client = client
    return mgr


def _mock_pipeline(raw_value=None, watch_side_effect=None):
    pipe = MagicMock()
    pipe.__aenter__ = AsyncMock(return_value=pipe)
    pipe.__aexit__ = AsyncMock(return_value=False)
    pipe.watch = AsyncMock(side_effect=watch_side_effect)
    pipe.get = AsyncMock(return_value=raw_value)
    pipe.unwatch = AsyncMock()
    pipe.multi = MagicMock()
    pipe.set = MagicMock()
    pipe.execute = AsyncMock(return_value=[True])
    return pipe


@pytest.mark.asyncio
async def test_set_get_delete_task_and_execution_state_with_ttl() -> None:
    """Create, retrieve, and delete task/execution states with namespaced keys and TTL."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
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

    service = RedisStateService(_mock_manager(client), _settings())

    task_state = TaskStateRecord(
        task_id=task_id,
        status="queued",
        stage="orchestration",
        progress=25.0,
        metadata={"step": "dispatched"},
    )
    assert await service.set_task_state(task_state) is True
    assert store[f"neurogrid:state:task:{task_id}"][1] == 3600

    loaded_task = await service.get_task_state(task_id)
    assert loaded_task is not None
    assert loaded_task.task_id == task_id
    assert loaded_task.progress == 25.0

    exec_state = ExecutionStateRecord(
        task_id=task_id,
        execution_id=exec_id,
        status="running",
        stage="agent_step",
        progress=50.0,
    )
    assert await service.set_execution_state(exec_state, ttl_seconds=600) is True
    assert store[f"neurogrid:state:execution:{exec_id}"][1] == 600

    loaded_exec = await service.get_execution_state(exec_id)
    assert loaded_exec is not None
    assert loaded_exec.execution_id == exec_id

    assert await service.delete_task_state(task_id) is True
    assert await service.get_task_state(task_id) is None
    assert await service.delete_execution_state(exec_id) is True
    assert await service.get_execution_state(exec_id) is None


@pytest.mark.asyncio
async def test_atomic_update_merges_metadata_and_retries_on_watch_error() -> None:
    """update_task_state and update_execution_state use WATCH/MULTI/EXEC and retry WatchError."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    initial_task = TaskStateRecord(
        task_id=task_id,
        status="queued",
        stage="init",
        progress=10.0,
        metadata={"agent_count": 2},
    ).model_dump_json()

    pipe1 = _mock_pipeline(raw_value=initial_task)
    pipe1.execute = AsyncMock(side_effect=WatchError("concurrent modification"))
    pipe2 = _mock_pipeline(raw_value=initial_task)

    client = MagicMock()
    client.pipeline = MagicMock(side_effect=[pipe1, pipe2])

    service = RedisStateService(_mock_manager(client), _settings())
    updated = await service.update_task_state(
        task_id,
        status="running",
        stage="executing",
        progress=60.0,
        metadata={"active_agent": "planner"},
    )
    assert updated is not None
    assert updated.status == "running"
    assert updated.progress == 60.0
    assert updated.metadata == {"agent_count": 2, "active_agent": "planner"}
    assert client.pipeline.call_count == 2

    # Execution update on missing key returns None cleanly
    missing_pipe = _mock_pipeline(raw_value=None)
    client.pipeline = MagicMock(return_value=missing_pipe)
    assert await service.update_execution_state(exec_id, status="completed") is None
    missing_pipe.unwatch.assert_awaited_once()


@pytest.mark.asyncio
async def test_missing_keys_and_malformed_data_handled_safely() -> None:
    """Missing keys and corrupt JSON return None without raising."""
    client = MagicMock()
    client.get = AsyncMock(side_effect=[None, "{not-valid-json", '{"task_id": "bad"}'])

    service = RedisStateService(_mock_manager(client), _settings())
    assert await service.get_task_state(uuid.uuid4()) is None
    assert await service.get_task_state(uuid.uuid4()) is None
    assert await service.get_execution_state(uuid.uuid4()) is None


@pytest.mark.asyncio
async def test_sensitive_metadata_and_invalid_ttl_rejected() -> None:
    """Sensitive keys in metadata and non-positive TTLs must be rejected."""
    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        TaskStateRecord(
            task_id=uuid.uuid4(),
            status="running",
            stage="step",
            metadata={"api_key": "sk-secret"},
        )

    service = RedisStateService(_mock_manager(MagicMock()), _settings())
    with pytest.raises(ValueError, match="TTL"):
        await service.set_task_state(
            TaskStateRecord(task_id=uuid.uuid4(), status="pending", stage="init"),
            ttl_seconds=0,
        )

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        await service.update_execution_state(
            uuid.uuid4(), metadata={"nested": {"password": "123"}}
        )


@pytest.mark.asyncio
async def test_graceful_degradation_when_redis_unconfigured_or_unavailable() -> None:
    """Unconfigured or failing Redis never claims write success and degrades gracefully."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    # 1. Unconfigured
    unconf = RedisStateService(None, Settings(_env_file=None))
    rec = TaskStateRecord(task_id=task_id, status="pending", stage="init")
    assert await unconf.set_task_state(rec) is False
    assert await unconf.get_task_state(task_id) is None
    assert await unconf.update_task_state(task_id, status="running") is None
    assert await unconf.delete_task_state(task_id) is False

    # 2. RedisError on live operations
    failing_client = MagicMock()
    failing_client.set = AsyncMock(side_effect=RedisError("connection lost"))
    failing_client.get = AsyncMock(side_effect=RedisError("connection lost"))
    failing_client.delete = AsyncMock(side_effect=RedisError("connection lost"))
    failing_pipe = _mock_pipeline(watch_side_effect=RedisError("connection lost"))
    failing_client.pipeline = MagicMock(return_value=failing_pipe)

    service = RedisStateService(_mock_manager(failing_client), _settings())
    exec_rec = ExecutionStateRecord(
        task_id=task_id, execution_id=exec_id, status="running", stage="run"
    )
    assert await service.set_task_state(rec) is False
    assert await service.set_execution_state(exec_rec) is False
    assert await service.get_task_state(task_id) is None
    assert await service.get_execution_state(exec_id) is None
    assert await service.update_task_state(task_id, status="completed") is None
    assert await service.update_execution_state(exec_id, status="completed") is None
    assert await service.delete_task_state(task_id) is False
    assert await service.delete_execution_state(exec_id) is False
