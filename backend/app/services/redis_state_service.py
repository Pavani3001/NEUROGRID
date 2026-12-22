"""Ephemeral Redis execution and task state projection service."""

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from redis.exceptions import RedisError, WatchError

from app.core.config import Settings
from app.core.redis import RedisManager

logger = logging.getLogger("neurogrid.redis_state")

_FORBIDDEN_METADATA_KEYS = frozenset(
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


def _assert_safe_metadata(obj: Any) -> None:
    """Reject keys that could store credentials or secrets in Redis."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_METADATA_KEYS:
                raise ValueError(f"Forbidden sensitive key in Redis metadata: {key}")
            _assert_safe_metadata(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_safe_metadata(item)


class _BaseStateRecord(BaseModel):
    """Shared fields and validation for temporary Redis state projections."""

    model_config = ConfigDict(extra="forbid")

    status: str = Field(..., min_length=1, max_length=64)
    stage: str = Field(..., min_length=1, max_length=120)
    progress: float = Field(default=0.0, ge=0.0, le=100.0)
    updated_at: datetime = Field(default_factory=_utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("updated_at")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_safe_metadata(self) -> "_BaseStateRecord":
        _assert_safe_metadata(self.metadata)
        return self


class TaskStateRecord(_BaseStateRecord):
    """Ephemeral task progress projection stored in Redis."""

    task_id: uuid.UUID


class ExecutionStateRecord(_BaseStateRecord):
    """Ephemeral agent execution progress projection stored in Redis."""

    task_id: uuid.UUID
    execution_id: uuid.UUID


class RedisStateService:
    """Manages TTL-bounded temporary task and execution state in Redis.

    Neon PostgreSQL remains the permanent source of truth; failures here
    degrade gracefully and never claim successful writes when Redis is unavailable.
    """

    def __init__(
        self,
        redis_manager: Optional[RedisManager],
        settings: Settings,
    ) -> None:
        self._redis_manager = redis_manager
        self._settings = settings

    def _task_key(self, task_id: uuid.UUID) -> str:
        return self._settings.redis_key(f"state:task:{task_id}")

    def _execution_key(self, execution_id: uuid.UUID) -> str:
        return self._settings.redis_key(f"state:execution:{execution_id}")

    def _resolve_ttl(self, ttl_seconds: Optional[int]) -> int:
        ttl = self._settings.REDIS_STATE_TTL_SECONDS if ttl_seconds is None else ttl_seconds
        if ttl <= 0:
            raise ValueError("TTL must be a positive integer.")
        return ttl

    def _is_available(self) -> bool:
        return (
            self._settings.is_redis_configured
            and self._redis_manager is not None
            and self._redis_manager.is_started
        )

    async def set_task_state(
        self,
        state: TaskStateRecord,
        *,
        ttl_seconds: Optional[int] = None,
    ) -> bool:
        """Create or overwrite a temporary task state projection with TTL."""
        ttl = self._resolve_ttl(ttl_seconds)
        if not self._is_available():
            return False
        try:
            ok = await self._redis_manager.client.set(  # type: ignore[union-attr]
                self._task_key(state.task_id),
                state.model_dump_json(),
                ex=ttl,
            )
            return bool(ok)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis set_task_state failed (%s)", type(exc).__name__)
            return False

    async def get_task_state(self, task_id: uuid.UUID) -> Optional[TaskStateRecord]:
        """Retrieve temporary task state, returning None if missing, invalid, or unavailable."""
        if not self._is_available():
            return None
        try:
            raw = await self._redis_manager.client.get(  # type: ignore[union-attr]
                self._task_key(task_id)
            )
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis get_task_state failed (%s)", type(exc).__name__)
            return None

        if raw is None:
            return None
        try:
            return TaskStateRecord.model_validate_json(raw)
        except Exception as exc:
            logger.warning("Malformed Redis task state ignored (%s)", type(exc).__name__)
            return None

    async def update_task_state(
        self,
        task_id: uuid.UUID,
        *,
        status: Optional[str] = None,
        stage: Optional[str] = None,
        progress: Optional[float] = None,
        metadata: Optional[Dict[str, Any]] = None,
        ttl_seconds: Optional[int] = None,
    ) -> Optional[TaskStateRecord]:
        """Atomically update existing task state via WATCH/MULTI/EXEC."""
        if metadata is not None:
            _assert_safe_metadata(metadata)
        ttl = self._resolve_ttl(ttl_seconds)
        if not self._is_available():
            return None

        key = self._task_key(task_id)
        client = self._redis_manager.client  # type: ignore[union-attr]
        for _ in range(3):
            try:
                async with client.pipeline(transaction=True) as pipe:
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if raw is None:
                        await pipe.unwatch()
                        return None
                    current = TaskStateRecord.model_validate_json(raw)
                    merged_meta = dict(current.metadata)
                    if metadata is not None:
                        merged_meta.update(metadata)
                    updated = TaskStateRecord(
                        task_id=task_id,
                        status=status if status is not None else current.status,
                        stage=stage if stage is not None else current.stage,
                        progress=progress if progress is not None else current.progress,
                        updated_at=_utcnow(),
                        metadata=merged_meta,
                    )
                    pipe.multi()
                    pipe.set(key, updated.model_dump_json(), ex=ttl)
                    await pipe.execute()
                    return updated
            except WatchError:
                continue
            except (RedisError, TimeoutError, OSError) as exc:
                logger.warning("Redis update_task_state failed (%s)", type(exc).__name__)
                return None
            except Exception as exc:
                logger.warning("Invalid Redis task state during update (%s)", type(exc).__name__)
                return None
        return None

    async def delete_task_state(self, task_id: uuid.UUID) -> bool:
        """Delete a temporary task state projection."""
        if not self._is_available():
            return False
        try:
            deleted = await self._redis_manager.client.delete(  # type: ignore[union-attr]
                self._task_key(task_id)
            )
            return bool(deleted)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis delete_task_state failed (%s)", type(exc).__name__)
            return False

    async def set_execution_state(
        self,
        state: ExecutionStateRecord,
        *,
        ttl_seconds: Optional[int] = None,
    ) -> bool:
        """Create or overwrite a temporary execution state projection with TTL."""
        ttl = self._resolve_ttl(ttl_seconds)
        if not self._is_available():
            return False
        try:
            ok = await self._redis_manager.client.set(  # type: ignore[union-attr]
                self._execution_key(state.execution_id),
                state.model_dump_json(),
                ex=ttl,
            )
            return bool(ok)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis set_execution_state failed (%s)", type(exc).__name__)
            return False

    async def get_execution_state(
        self, execution_id: uuid.UUID
    ) -> Optional[ExecutionStateRecord]:
        """Retrieve temporary execution state, returning None if missing, invalid, or unavailable."""
        if not self._is_available():
            return None
        try:
            raw = await self._redis_manager.client.get(  # type: ignore[union-attr]
                self._execution_key(execution_id)
            )
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis get_execution_state failed (%s)", type(exc).__name__)
            return None

        if raw is None:
            return None
        try:
            return ExecutionStateRecord.model_validate_json(raw)
        except Exception as exc:
            logger.warning(
                "Malformed Redis execution state ignored (%s)", type(exc).__name__
            )
            return None

    async def update_execution_state(
        self,
        execution_id: uuid.UUID,
        *,
        status: Optional[str] = None,
        stage: Optional[str] = None,
        progress: Optional[float] = None,
        metadata: Optional[Dict[str, Any]] = None,
        ttl_seconds: Optional[int] = None,
    ) -> Optional[ExecutionStateRecord]:
        """Atomically update existing execution state via WATCH/MULTI/EXEC."""
        if metadata is not None:
            _assert_safe_metadata(metadata)
        ttl = self._resolve_ttl(ttl_seconds)
        if not self._is_available():
            return None

        key = self._execution_key(execution_id)
        client = self._redis_manager.client  # type: ignore[union-attr]
        for _ in range(3):
            try:
                async with client.pipeline(transaction=True) as pipe:
                    await pipe.watch(key)
                    raw = await pipe.get(key)
                    if raw is None:
                        await pipe.unwatch()
                        return None
                    current = ExecutionStateRecord.model_validate_json(raw)
                    merged_meta = dict(current.metadata)
                    if metadata is not None:
                        merged_meta.update(metadata)
                    updated = ExecutionStateRecord(
                        task_id=current.task_id,
                        execution_id=execution_id,
                        status=status if status is not None else current.status,
                        stage=stage if stage is not None else current.stage,
                        progress=progress if progress is not None else current.progress,
                        updated_at=_utcnow(),
                        metadata=merged_meta,
                    )
                    pipe.multi()
                    pipe.set(key, updated.model_dump_json(), ex=ttl)
                    await pipe.execute()
                    return updated
            except WatchError:
                continue
            except (RedisError, TimeoutError, OSError) as exc:
                logger.warning(
                    "Redis update_execution_state failed (%s)", type(exc).__name__
                )
                return None
            except Exception as exc:
                logger.warning(
                    "Invalid Redis execution state during update (%s)",
                    type(exc).__name__,
                )
                return None
        return None

    async def delete_execution_state(self, execution_id: uuid.UUID) -> bool:
        """Delete a temporary execution state projection."""
        if not self._is_available():
            return False
        try:
            deleted = await self._redis_manager.client.delete(  # type: ignore[union-attr]
                self._execution_key(execution_id)
            )
            return bool(deleted)
        except (RedisError, TimeoutError, OSError) as exc:
            logger.warning("Redis delete_execution_state failed (%s)", type(exc).__name__)
            return False
