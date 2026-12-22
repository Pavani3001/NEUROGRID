"""Best-effort Redis Pub/Sub service for ephemeral real-time event fanout."""

import asyncio
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Dict, Optional, Set

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from redis.exceptions import RedisError

from app.core.config import Settings
from app.core.redis import RedisManager

logger = logging.getLogger("neurogrid.redis_pubsub")

_FORBIDDEN_PAYLOAD_KEYS = frozenset(
    {
        "api_key",
        "api_secret",
        "password",
        "secret",
        "token",
        "database_url",
        "redis_url",
        "kafka_api_secret",
        "llm_api_key",
    }
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _assert_no_secrets(obj: Any) -> None:
    """Recursively reject sensitive keys inside dicts and lists."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_PAYLOAD_KEYS:
                raise ValueError(f"Forbidden sensitive key in Pub/Sub payload: {key}")
            _assert_no_secrets(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_secrets(item)


class PubSubEvent(BaseModel):
    """Validated real-time event schema for Redis Pub/Sub fanout."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: str = Field(..., min_length=1, max_length=100)
    task_id: uuid.UUID
    execution_id: Optional[uuid.UUID] = None
    correlation_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    timestamp: datetime = Field(default_factory=_utcnow)
    source: str = Field(..., min_length=1, max_length=120)
    payload: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_safe_payload(self) -> "PubSubEvent":
        _assert_no_secrets(self.payload)
        return self


class RedisPubSubService:
    """Best-effort Redis Pub/Sub fanout; Kafka remains the durable event backbone."""

    def __init__(
        self,
        redis_manager: Optional[RedisManager],
        settings: Settings,
        *,
        poll_timeout_seconds: float = 0.5,
    ) -> None:
        self._redis_manager = redis_manager
        self._settings = settings
        self._poll_timeout = max(0.01, poll_timeout_seconds)
        self._pubsub: Any = None
        self._active_channels: Set[str] = set()
        self._closed: bool = False

    def channel_name(self, channel: str) -> str:
        """Build a namespaced Pub/Sub channel: <prefix>:events:<channel>."""
        clean = channel.strip()
        if not clean or len(clean) > 128 or any(ch.isspace() for ch in clean):
            raise ValueError("Invalid channel name.")
        return self._settings.redis_key(f"events:{clean}")

    def _is_available(self) -> bool:
        return (
            self._settings.is_redis_configured
            and self._redis_manager is not None
            and self._redis_manager.is_started
        )

    async def publish(self, channel: str, event: PubSubEvent) -> Optional[int]:
        """Publish a validated event; returns subscriber count or None on failure.

        Note: Returning 0 means Redis accepted the publish with zero active subscribers;
        Redis Pub/Sub is best-effort and does not guarantee delivery.
        """
        full_channel = self.channel_name(channel)
        _assert_no_secrets(event.payload)
        if not self._is_available():
            return None

        try:
            receivers = await self._redis_manager.client.publish(  # type: ignore[union-attr]
                full_channel,
                event.model_dump_json(),
            )
            return int(receivers)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis Pub/Sub publish failed (%s)", type(exc).__name__)
            return None

    async def subscribe(self, channel: str) -> AsyncIterator[PubSubEvent]:
        """Subscribe to a namespaced channel and yield validated PubSubEvent objects."""
        full_channel = self.channel_name(channel)
        if full_channel in self._active_channels:
            raise ValueError(f"Already subscribed to channel '{full_channel}'.")
        if not self._is_available():
            return

        self._closed = False
        if self._pubsub is None:
            self._pubsub = self._redis_manager.client.pubsub(  # type: ignore[union-attr]
                ignore_subscribe_messages=True
            )

        await self._pubsub.subscribe(full_channel)
        self._active_channels.add(full_channel)

        try:
            while not self._closed and full_channel in self._active_channels:
                try:
                    msg = await self._pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=self._poll_timeout,
                    )
                except (RedisError, TimeoutError, OSError) as exc:
                    logger.warning(
                        "Redis Pub/Sub subscriber disconnected (%s)",
                        type(exc).__name__,
                    )
                    break

                if msg is None:
                    await asyncio.sleep(0)
                    continue

                if msg.get("type") != "message":
                    continue

                raw_data = msg.get("data")
                if raw_data is None:
                    continue
                if isinstance(raw_data, (bytes, bytearray)):
                    raw_data = raw_data.decode("utf-8", errors="replace")

                try:
                    yield PubSubEvent.model_validate_json(raw_data)
                except Exception as exc:
                    logger.warning(
                        "Ignoring malformed Pub/Sub message (%s)",
                        type(exc).__name__,
                    )
        finally:
            await self.unsubscribe(channel)
            if not self._active_channels:
                await self.close()

    async def unsubscribe(self, channel: str) -> bool:
        """Unsubscribe from a channel cleanly."""
        full_channel = self.channel_name(channel)
        was_active = full_channel in self._active_channels
        self._active_channels.discard(full_channel)
        if self._pubsub is None or not was_active:
            return False
        try:
            await self._pubsub.unsubscribe(full_channel)
            return True
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis Pub/Sub unsubscribe failed (%s)", type(exc).__name__)
            return False

    async def close(self) -> None:
        """Unsubscribe all active channels and close Pub/Sub resources cleanly."""
        self._closed = True
        pubsub = self._pubsub
        active = list(self._active_channels)
        self._active_channels.clear()
        self._pubsub = None
        if pubsub is None:
            return
        try:
            if active:
                try:
                    await pubsub.unsubscribe(*active)
                except (RedisError, TimeoutError, OSError) as exc:
                    logger.warning(
                        "Redis Pub/Sub unsubscribe on close failed (%s)",
                        type(exc).__name__,
                    )
        finally:
            try:
                await pubsub.aclose()
            except (RedisError, TimeoutError, OSError) as exc:
                logger.warning(
                    "Redis Pub/Sub close failed (%s)", type(exc).__name__
                )
