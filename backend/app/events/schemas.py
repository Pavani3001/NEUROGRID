"""Versioned Pydantic v2 event contracts for NEUROGRID Kafka messaging."""

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Generic, List, Literal, Optional, Type, TypeVar, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SUPPORTED_SCHEMA_VERSIONS = frozenset({"1.0"})
CURRENT_SCHEMA_VERSION = "1.0"

_FORBIDDEN_SECRET_KEYS = frozenset(
    {
        "api_key",
        "api_secret",
        "password",
        "secret",
        "token",
        "database_url",
        "kafka_api_secret",
        "llm_api_key",
    }
)

EventTypeLiteral = Literal[
    "task.created",
    "task.dispatched",
    "agent.task.assigned",
    "agent.execution.started",
    "agent.execution.completed",
    "agent.execution.failed",
    "task.progress.updated",
    "task.completed",
    "task.failed",
]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _assert_no_secrets(obj: Any) -> None:
    """Recursively reject dict keys that indicate credentials or secrets."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_SECRET_KEYS:
                raise ValueError(f"Forbidden sensitive key in event payload: {key}")
            _assert_no_secrets(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_secrets(item)


class _StrictPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="after")
    def _reject_sensitive_keys(self) -> "_StrictPayload":
        _assert_no_secrets(self.model_dump())
        return self


class TaskCreatedPayload(_StrictPayload):
    title: str = Field(..., min_length=1, max_length=200)
    priority: int = Field(default=5, ge=1, le=10)
    status: str = Field(default="pending")
    workflow_id: Optional[uuid.UUID] = None


class TaskDispatchedPayload(_StrictPayload):
    workflow_id: Optional[uuid.UUID] = None
    execution_ids: List[uuid.UUID] = Field(default_factory=list)


class AgentTaskAssignedPayload(_StrictPayload):
    agent_id: uuid.UUID
    agent_name: str = Field(..., min_length=1)
    agent_role: str = Field(..., min_length=1)
    model_provider: str = Field(..., min_length=1)
    model_name: str = Field(..., min_length=1)
    input_data: Dict[str, Any] = Field(default_factory=dict)


class AgentExecutionStartedPayload(_StrictPayload):
    agent_id: uuid.UUID
    started_at: datetime


class AgentExecutionCompletedPayload(_StrictPayload):
    agent_id: uuid.UUID
    output_data: Dict[str, Any] = Field(default_factory=dict)
    duration_ms: Optional[float] = Field(default=None, ge=0.0)


class AgentExecutionFailedPayload(_StrictPayload):
    agent_id: uuid.UUID
    error_code: str = Field(..., min_length=1)
    error_message: str = Field(..., min_length=1)
    retryable: bool = True


class TaskProgressUpdatedPayload(_StrictPayload):
    completed_steps: int = Field(..., ge=0)
    total_steps: int = Field(..., ge=1)
    percent: float = Field(..., ge=0.0, le=100.0)
    status: str = Field(..., min_length=1)


class TaskCompletedPayload(_StrictPayload):
    completed_at: datetime
    total_executions: int = Field(..., ge=0)


class TaskFailedPayload(_StrictPayload):
    error_message: str = Field(..., min_length=1)
    failed_execution_id: Optional[uuid.UUID] = None


PayloadT = TypeVar("PayloadT", bound=_StrictPayload)

EVENT_PAYLOAD_MAP: Dict[str, Type[_StrictPayload]] = {
    "task.created": TaskCreatedPayload,
    "task.dispatched": TaskDispatchedPayload,
    "agent.task.assigned": AgentTaskAssignedPayload,
    "agent.execution.started": AgentExecutionStartedPayload,
    "agent.execution.completed": AgentExecutionCompletedPayload,
    "agent.execution.failed": AgentExecutionFailedPayload,
    "task.progress.updated": TaskProgressUpdatedPayload,
    "task.completed": TaskCompletedPayload,
    "task.failed": TaskFailedPayload,
}


class EventEnvelope(BaseModel, Generic[PayloadT]):
    """Versioned envelope wrapping all NEUROGRID domain events."""

    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: EventTypeLiteral
    schema_version: str = Field(default=CURRENT_SCHEMA_VERSION)
    task_id: uuid.UUID
    execution_id: Optional[uuid.UUID] = None
    correlation_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    timestamp: datetime = Field(default_factory=_utcnow)
    source: str = Field(..., min_length=1, max_length=120)
    attempt: int = Field(default=1, ge=1)
    payload: PayloadT

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, value: str) -> str:
        if value not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(f"Unsupported event schema_version: {value}")
        return value

    @field_validator("timestamp")
    @classmethod
    def ensure_utc_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


def validate_event_dict(raw: Dict[str, Any]) -> EventEnvelope[Any]:
    """Validate and parse a raw dictionary into a typed EventEnvelope."""
    if not isinstance(raw, dict):
        raise ValueError("Event message must be a JSON object.")

    schema_version = raw.get("schema_version")
    if schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        raise ValueError(f"Unsupported event schema_version: {schema_version}")

    event_type = raw.get("event_type")
    payload_cls = EVENT_PAYLOAD_MAP.get(str(event_type))
    if payload_cls is None:
        raise ValueError(f"Unsupported event_type: {event_type}")

    envelope_cls = EventEnvelope[payload_cls]  # type: ignore[valid-type]
    return envelope_cls.model_validate(raw)


def serialize_event(event: EventEnvelope[Any]) -> bytes:
    """Serialize an EventEnvelope to UTF-8 JSON bytes."""
    return event.model_dump_json().encode("utf-8")


def deserialize_event(raw_bytes: Union[bytes, str]) -> EventEnvelope[Any]:
    """Deserialize JSON bytes/string into a validated EventEnvelope."""
    text = raw_bytes.decode("utf-8") if isinstance(raw_bytes, (bytes, bytearray)) else raw_bytes
    data = json.loads(text)
    return validate_event_dict(data)
