"""Unit tests for versioned Kafka event contracts and serialization."""

import json
import uuid
from datetime import datetime, timezone

import pytest

from app.events import (
    AgentExecutionCompletedPayload,
    AgentExecutionFailedPayload,
    AgentExecutionStartedPayload,
    AgentTaskAssignedPayload,
    EventEnvelope,
    TaskCompletedPayload,
    TaskCreatedPayload,
    TaskDispatchedPayload,
    TaskFailedPayload,
    TaskProgressUpdatedPayload,
    deserialize_event,
    serialize_event,
    validate_event_dict,
)


@pytest.mark.parametrize(
    ("event_type", "payload_obj"),
    [
        ("task.created", TaskCreatedPayload(title="Analyze logs", priority=8)),
        ("task.dispatched", TaskDispatchedPayload(execution_ids=[uuid.uuid4()])),
        (
            "agent.task.assigned",
            AgentTaskAssignedPayload(
                agent_id=uuid.uuid4(),
                agent_name="researcher-1",
                agent_role="researcher",
                model_provider="openai",
                model_name="gpt-4o",
            ),
        ),
        (
            "agent.execution.started",
            AgentExecutionStartedPayload(
                agent_id=uuid.uuid4(), started_at=datetime.now(timezone.utc)
            ),
        ),
        (
            "agent.execution.completed",
            AgentExecutionCompletedPayload(
                agent_id=uuid.uuid4(), output_data={"summary": "ok"}, duration_ms=120.5
            ),
        ),
        (
            "agent.execution.failed",
            AgentExecutionFailedPayload(
                agent_id=uuid.uuid4(),
                error_code="timeout",
                error_message="Upstream timed out",
                retryable=True,
            ),
        ),
        (
            "task.progress.updated",
            TaskProgressUpdatedPayload(
                completed_steps=1, total_steps=2, percent=50.0, status="running"
            ),
        ),
        (
            "task.completed",
            TaskCompletedPayload(
                completed_at=datetime.now(timezone.utc), total_executions=2
            ),
        ),
        (
            "task.failed",
            TaskFailedPayload(
                error_message="Execution failed", failed_execution_id=uuid.uuid4()
            ),
        ),
    ],
)
def test_all_event_types_roundtrip_serialization(event_type, payload_obj) -> None:
    """All nine event types serialize to JSON and deserialize cleanly."""
    envelope = EventEnvelope(
        event_type=event_type,
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        source="unit-test",
        payload=payload_obj,
    )
    raw = serialize_event(envelope)
    decoded = deserialize_event(raw)

    assert decoded.event_id == envelope.event_id
    assert decoded.event_type == event_type
    assert decoded.schema_version == "1.0"
    assert decoded.task_id == envelope.task_id
    assert decoded.timestamp.tzinfo is timezone.utc


def test_unsupported_schema_version_rejected() -> None:
    """Unsupported schema_version values must raise ValueError."""
    raw = {
        "event_id": str(uuid.uuid4()),
        "event_type": "task.created",
        "schema_version": "99.0",
        "task_id": str(uuid.uuid4()),
        "correlation_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "unit-test",
        "attempt": 1,
        "payload": {"title": "Test"},
    }
    with pytest.raises(ValueError, match="Unsupported event schema_version"):
        validate_event_dict(raw)


def test_invalid_payload_and_unknown_event_type_rejected() -> None:
    """Unknown event types and invalid payload fields are rejected."""
    with pytest.raises(ValueError, match="Unsupported event_type"):
        validate_event_dict(
            {
                "event_type": "unknown.event",
                "schema_version": "1.0",
                "task_id": str(uuid.uuid4()),
                "source": "unit-test",
                "payload": {},
            }
        )

    bad_json = json.dumps(
        {
            "event_type": "task.created",
            "schema_version": "1.0",
            "task_id": str(uuid.uuid4()),
            "source": "unit-test",
            "payload": {"title": ""},  # violates min_length=1
        }
    )
    with pytest.raises(ValueError):
        deserialize_event(bad_json)


def test_sensitive_keys_forbidden_in_payload() -> None:
    """Event payloads must reject credential/secret keys."""
    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        AgentTaskAssignedPayload(
            agent_id=uuid.uuid4(),
            agent_name="agent-1",
            agent_role="researcher",
            model_provider="openai",
            model_name="gpt-4o",
            input_data={"api_key": "sk-secret"},
        )
