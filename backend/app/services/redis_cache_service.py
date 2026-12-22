"""Asynchronous Redis cache-aside service for Agent and Workflow configurations."""

import inspect
import json
import logging
import uuid
from typing import Any, Awaitable, Callable, Dict, Optional, Type, TypeVar, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator
from redis.exceptions import RedisError

from app.core.config import Settings
from app.core.redis import RedisManager

logger = logging.getLogger("neurogrid.redis_cache")

DEFAULT_CACHE_TTL_SECONDS = 300

_FORBIDDEN_CACHE_KEYS = frozenset(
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

ModelT = TypeVar("ModelT", bound=BaseModel)


def _assert_no_secrets(obj: Any) -> None:
    """Recursively reject keys that could store credentials or secrets in cache."""
    if isinstance(obj, BaseModel):
        _assert_no_secrets(obj.model_dump())
    elif isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_CACHE_KEYS:
                raise ValueError(f"Forbidden sensitive key in cache payload: {key}")
            _assert_no_secrets(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_secrets(item)


class CachedAgentConfig(BaseModel):
    """Validated cache projection for an Agent definition."""

    model_config = ConfigDict(extra="forbid")

    id: uuid.UUID
    name: str
    description: Optional[str] = None
    role: str
    system_prompt: str
    model_provider: str
    model_name: str
    configuration: Dict[str, Any] = Field(default_factory=dict)
    is_active: bool = True

    @model_validator(mode="after")
    def _reject_secrets(self) -> "CachedAgentConfig":
        _assert_no_secrets(self.configuration)
        return self


class CachedWorkflowConfig(BaseModel):
    """Validated cache projection for a Workflow definition."""

    model_config = ConfigDict(extra="forbid")

    id: uuid.UUID
    name: str
    description: Optional[str] = None
    status: str
    configuration: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _reject_secrets(self) -> "CachedWorkflowConfig":
        _assert_no_secrets(self.configuration)
        return self


class RedisCacheService:
    """Cache-aside optimization backed by Redis; Neon remains source of truth."""

    def __init__(
        self,
        redis_manager: Optional[RedisManager],
        settings: Settings,
        *,
        default_ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS,
    ) -> None:
        if default_ttl_seconds <= 0:
            raise ValueError("default_ttl_seconds must be a positive integer.")
        self._redis_manager = redis_manager
        self._settings = settings
        self._default_ttl = default_ttl_seconds

    def agent_key(self, agent_id: uuid.UUID) -> str:
        """Build the namespaced Redis cache key for an agent."""
        return self._settings.redis_key(f"cache:agent:{agent_id}")

    def workflow_key(self, workflow_id: uuid.UUID) -> str:
        """Build the namespaced Redis cache key for a workflow."""
        return self._settings.redis_key(f"cache:workflow:{workflow_id}")

    def _is_available(self) -> bool:
        return (
            self._settings.is_redis_configured
            and self._redis_manager is not None
            and self._redis_manager.is_started
        )

    def _resolve_ttl(self, ttl: Optional[int]) -> int:
        resolved = self._default_ttl if ttl is None else ttl
        if resolved <= 0:
            raise ValueError("Cache TTL must be a positive integer.")
        return resolved

    async def get(
        self, key: str, *, model: Optional[Type[ModelT]] = None
    ) -> Optional[Any]:
        """Fetch and validate a cached JSON value, returning None on miss or error."""
        if not self._is_available():
            return None
        try:
            raw = await self._redis_manager.client.get(key)  # type: ignore[union-attr]
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis cache get failed (%s)", type(exc).__name__)
            return None

        if raw is None:
            return None

        try:
            if model is not None:
                return model.model_validate_json(raw)
            return json.loads(raw)
        except Exception as exc:
            logger.warning("Malformed cached JSON ignored (%s)", type(exc).__name__)
            return None

    async def set(
        self, key: str, value: Any, ttl: Optional[int] = None
    ) -> bool:
        """Serialize and store a value in Redis with TTL; returns False if unavailable."""
        resolved_ttl = self._resolve_ttl(ttl)
        _assert_no_secrets(value)

        if isinstance(value, BaseModel):
            serialized = value.model_dump_json()
        else:
            serialized = json.dumps(value, default=str)

        if not self._is_available():
            return False
        try:
            ok = await self._redis_manager.client.set(  # type: ignore[union-attr]
                key, serialized, ex=resolved_ttl
            )
            return bool(ok)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis cache set failed (%s)", type(exc).__name__)
            return False

    async def delete(self, key: str) -> bool:
        """Invalidate a cache key; returns False and logs safely on Redis failure."""
        if not self._is_available():
            return False
        try:
            deleted = await self._redis_manager.client.delete(key)  # type: ignore[union-attr]
            return bool(deleted)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis cache delete failed (%s)", type(exc).__name__)
            return False

    async def get_or_set(
        self,
        key: str,
        loader: Callable[[], Union[Awaitable[Any], Any]],
        ttl: Optional[int] = None,
        *,
        model: Optional[Type[ModelT]] = None,
    ) -> Any:
        """Return cached value on hit, or invoke loader and cache the result on miss."""
        cached = await self.get(key, model=model)
        if cached is not None:
            return cached

        loaded = loader()
        if inspect.isawaitable(loaded):
            loaded = await loaded

        if loaded is not None:
            await self.set(key, loaded, ttl=ttl)
        return loaded

    async def invalidate_agent(self, agent_id: uuid.UUID) -> bool:
        """Invalidate cached configuration for an agent."""
        return await self.delete(self.agent_key(agent_id))

    async def invalidate_workflow(self, workflow_id: uuid.UUID) -> bool:
        """Invalidate cached configuration for a workflow."""
        return await self.delete(self.workflow_key(workflow_id))
