"""Mocked unit tests for RedisPubSubService."""

import contextlib
import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError

from app.core.config import Settings
from app.services.redis_pubsub_service import PubSubEvent, RedisPubSubService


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


def _sample_event(**overrides) -> PubSubEvent:
    data = dict(
        event_type="task.progress.updated",
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        source="unit-test",
        payload={"percent": 50, "stage": "running"},
    )
    data.update(overrides)
    return PubSubEvent(**data)


@pytest.mark.asyncio
async def test_pubsub_channel_namespacing_and_publish() -> None:
    """Channels are namespaced and publish returns receiver count cleanly."""
    client = MagicMock()
    client.publish = AsyncMock(return_value=2)
    service = RedisPubSubService(_mock_manager(client), _settings())

    assert service.channel_name("task:123") == "neurogrid:events:task:123"
    with pytest.raises(ValueError):
        service.channel_name("invalid channel")

    event = _sample_event()
    receivers = await service.publish("task:123", event)
    assert receivers == 2
    client.publish.assert_awaited_once_with(
        "neurogrid:events:task:123",
        event.model_dump_json(),
    )


@pytest.mark.asyncio
async def test_pubsub_subscribe_validation_and_malformed_handling() -> None:
    """Subscriber yields validated PubSubEvent objects and skips malformed messages."""
    valid_event = _sample_event()
    raw_valid = valid_event.model_dump_json()

    pubsub = MagicMock()
    pubsub.subscribe = AsyncMock()
    pubsub.unsubscribe = AsyncMock()
    pubsub.aclose = AsyncMock()
    pubsub.get_message = AsyncMock(
        side_effect=[
            {"type": "message", "data": "{not-valid-json"},
            {"type": "message", "data": '{"event_type": "x"}'},  # missing required fields
            {"type": "message", "data": raw_valid.encode("utf-8")},
            None,
        ]
    )

    client = MagicMock()
    client.pubsub = MagicMock(return_value=pubsub)
    service = RedisPubSubService(
        _mock_manager(client), _settings(), poll_timeout_seconds=0.01
    )

    received = []
    async with contextlib.aclosing(service.subscribe("tasks")) as stream:
        async for evt in stream:
            received.append(evt)
            break

    assert len(received) == 1
    assert received[0].event_id == valid_event.event_id
    assert received[0].task_id == valid_event.task_id
    pubsub.subscribe.assert_awaited_once_with("neurogrid:events:tasks")
    pubsub.unsubscribe.assert_awaited()
    pubsub.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_pubsub_rejects_sensitive_nested_payloads() -> None:
    """Sensitive keys in nested dicts and lists are rejected."""
    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_event(payload={"nested": {"api_key": "sk-secret"}})

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_event(payload={"items": [{"password": "secret"}]})


@pytest.mark.asyncio
async def test_pubsub_duplicate_subscription_unsubscribe_and_close() -> None:
    """Duplicate active subscription is rejected; unsubscribe and close clean up resources."""
    pubsub = MagicMock()
    pubsub.subscribe = AsyncMock()
    pubsub.unsubscribe = AsyncMock()
    pubsub.aclose = AsyncMock()

    service = RedisPubSubService(_mock_manager(MagicMock()), _settings())
    service._pubsub = pubsub
    service._active_channels.add("neurogrid:events:updates")

    with pytest.raises(ValueError, match="Already subscribed"):
        async for _ in service.subscribe("updates"):
            pass

    assert await service.unsubscribe("updates") is True
    assert await service.unsubscribe("updates") is False

    service._active_channels.add("neurogrid:events:a")
    await service.close()
    assert len(service._active_channels) == 0
    pubsub.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_pubsub_redis_unavailable_publish_failure_and_subscriber_disconnect() -> None:
    """Redis unavailable, publish failures, and subscriber disconnects degrade cleanly."""
    unconf = RedisPubSubService(None, Settings(_env_file=None))
    assert await unconf.publish("ch", _sample_event()) is None
    items = [e async for e in unconf.subscribe("ch")]
    assert items == []

    # Publish failure
    failing_client = MagicMock()
    failing_client.publish = AsyncMock(side_effect=RedisError("connection lost"))

    # Subscriber disconnect during get_message
    pubsub = MagicMock()
    pubsub.subscribe = AsyncMock()
    pubsub.unsubscribe = AsyncMock(side_effect=RedisError("socket closed"))
    pubsub.aclose = AsyncMock()
    pubsub.get_message = AsyncMock(side_effect=RedisError("disconnected"))
    failing_client.pubsub = MagicMock(return_value=pubsub)

    service = RedisPubSubService(
        _mock_manager(failing_client), _settings(), poll_timeout_seconds=0.01
    )
    assert await service.publish("ch", _sample_event()) is None

    received = [e async for e in service.subscribe("ch")]
    assert received == []
    pubsub.aclose.assert_awaited_once()
