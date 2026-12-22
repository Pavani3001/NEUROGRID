"""Unit tests for transactional outbox, workers, retry/DLQ, and Kafka health."""

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka.errors import KafkaError
from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.core.kafka import KafkaProducerManager, KafkaPublishError
from app.events import (
    AgentTaskAssignedPayload,
    EventEnvelope,
    TaskCreatedPayload,
    serialize_event,
)
from app.main import create_app
from app.models.outbox import OutboxEvent
from app.repositories.outbox_repository import OutboxRepository
from app.services.outbox_relay_service import OutboxRelayService
from app.services.task_service import TaskService
from app.workers.agent_worker import AgentWorker
from app.workers.base import BaseKafkaWorker
from app.workers.retry import (
    DeadLetterEnvelope,
    NonRetryableError,
    RetryEnvelope,
    RetryableError,
)


class _DummyWorker(BaseKafkaWorker):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.handled_events = []
        self.raise_exc = None

    async def handle_event(self, event, session) -> None:
        if self.raise_exc is not None:
            raise self.raise_exc
        self.handled_events.append(event)


def _sample_task_created_bytes(attempt: int = 1) -> bytes:
    env = EventEnvelope[TaskCreatedPayload](
        event_type="task.created",
        task_id=uuid.uuid4(),
        source="unit-test",
        attempt=attempt,
        payload=TaskCreatedPayload(title="Build report", priority=5),
    )
    return serialize_event(env)


@pytest.mark.asyncio
async def test_outbox_repository_enqueue_and_retry_state() -> None:
    """OutboxRepository stages events and transitions retry/failed states."""
    session = AsyncMock()
    session.add = MagicMock()
    repo = OutboxRepository(session)

    event = await repo.enqueue(
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.created",
        schema_version="1.0",
        topic="neurogrid.task.events",
        partition_key="key-1",
        payload={"hello": "world"},
    )
    assert event.status == "pending"
    assert event.attempts == 0
    session.add.assert_called_once_with(event)

    await repo.mark_retry_or_failed(
        event, error_message="KafkaError", max_attempts=2, backoff_base_seconds=1.0
    )
    assert event.attempts == 1
    assert event.status == "pending"

    await repo.mark_retry_or_failed(
        event, error_message="KafkaError", max_attempts=2, backoff_base_seconds=1.0
    )
    assert event.attempts == 2
    assert event.status == "failed"

    await repo.mark_published(event)
    assert event.status == "published"
    assert event.published_at is not None


@pytest.mark.asyncio
async def test_task_service_atomic_task_and_outbox_commit() -> None:
    """TaskService.create_task persists Task and OutboxEvent in one commit."""
    session = AsyncMock()
    session.add = MagicMock()
    service = TaskService(session, Settings(_env_file=None))

    task = await service.create_task(title="Coordinate agents", priority=7)
    assert task.title == "Coordinate agents"
    assert session.add.call_count == 2  # Task + OutboxEvent
    session.commit.assert_awaited_once()
    session.rollback.assert_not_called()


@pytest.mark.asyncio
async def test_task_service_rolls_back_when_outbox_fails() -> None:
    """If outbox enqueue fails, TaskService rolls back and never commits."""
    session = AsyncMock()
    session.add = MagicMock()
    service = TaskService(session, Settings(_env_file=None))

    with patch.object(
        service.outbox_repository,
        "enqueue",
        side_effect=RuntimeError("db failure"),
    ):
        with pytest.raises(RuntimeError, match="db failure"):
            await service.create_task(title="Will fail")

    session.rollback.assert_awaited_once()
    session.commit.assert_not_called()


@pytest.mark.asyncio
async def test_outbox_relay_publishes_and_handles_failure() -> None:
    """OutboxRelayService publishes pending events and marks retry on failure."""
    event = OutboxEvent(
        id=uuid.uuid4(),
        aggregate_type="task",
        aggregate_id=uuid.uuid4(),
        event_type="task.created",
        schema_version="1.0",
        topic="neurogrid.task.events",
        partition_key="k1",
        payload={"event_type": "task.created"},
        status="pending",
        attempts=0,
    )
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    producer = AsyncMock(spec=KafkaProducerManager)
    settings = Settings(_env_file=None, KAFKA_MAX_RETRIES=3)
    relay = OutboxRelayService(
        session_factory=mock_factory, producer=producer, settings=settings
    )

    with patch.object(
        OutboxRepository, "claim_pending_batch", return_value=[event]
    ):
        count = await relay.relay_once()

    assert count == 1
    assert event.status == "published"
    producer.publish.assert_awaited_once()
    mock_session.commit.assert_awaited_once()

    # Now test failure path
    event.status = "pending"
    producer.publish.side_effect = KafkaPublishError("broker down")
    with patch.object(
        OutboxRepository, "claim_pending_batch", return_value=[event]
    ):
        count = await relay.relay_once()

    assert count == 0
    assert event.attempts == 1
    assert event.status == "pending"


@pytest.mark.asyncio
async def test_producer_raises_on_kafka_error() -> None:
    """KafkaProducerManager never silently discards failed messages."""
    settings = Settings(
        _env_file=None, KAFKA_BOOTSTRAP_SERVERS="broker.example:9092"
    )
    manager = KafkaProducerManager(settings)
    with pytest.raises(KafkaPublishError):
        await manager.publish("neurogrid.task.events", b"{}", key="1")

    manager._producer = AsyncMock()
    manager._producer.send_and_wait.side_effect = KafkaError("timeout")
    manager._started = True
    with pytest.raises(KafkaPublishError):
        await manager.publish("neurogrid.task.events", b"{}", key="1")


@pytest.mark.asyncio
async def test_worker_deduplication_skips_duplicate_event() -> None:
    """Duplicate events recorded in processed_events are skipped safely."""
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    producer = AsyncMock(spec=KafkaProducerManager)
    worker = _DummyWorker(
        topics=["neurogrid.task.events"],
        group_id="test-group",
        session_factory=mock_factory,
        producer=producer,
        settings=Settings(_env_file=None),
    )

    with patch(
        "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
        return_value=False,
    ):
        await worker.process_raw_message(
            topic="neurogrid.task.events",
            partition=0,
            offset=1,
            key=b"k",
            value=_sample_task_created_bytes(),
        )

    assert len(worker.handled_events) == 0
    mock_session.rollback.assert_awaited_once()
    mock_session.commit.assert_not_called()


@pytest.mark.asyncio
async def test_worker_routes_malformed_and_non_retryable_to_dlq() -> None:
    """Malformed JSON and NonRetryableError go directly to events.dlq."""
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    producer = AsyncMock(spec=KafkaProducerManager)
    settings = Settings(_env_file=None, KAFKA_TOPIC_PREFIX="neurogrid")
    worker = _DummyWorker(
        topics=["neurogrid.task.events"],
        group_id="test-group",
        session_factory=mock_factory,
        producer=producer,
        settings=settings,
    )

    await worker.process_raw_message(
        topic="neurogrid.task.events",
        partition=0,
        offset=5,
        key=b"k",
        value=b"not-valid-json",
    )
    assert producer.publish.await_args.args[0] == "neurogrid.events.dlq"
    dlq = DeadLetterEnvelope.model_validate_json(
        producer.publish.await_args.kwargs["value"].decode("utf-8")
    )
    assert dlq.original_topic == "neurogrid.task.events"

    producer.reset_mock()
    worker.raise_exc = NonRetryableError("bad reference")
    with patch(
        "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
        return_value=True,
    ):
        await worker.process_raw_message(
            topic="neurogrid.task.events",
            partition=0,
            offset=6,
            key=b"k",
            value=_sample_task_created_bytes(),
        )
    assert producer.publish.await_args.args[0] == "neurogrid.events.dlq"


@pytest.mark.asyncio
async def test_worker_missing_db_record_logs_diagnostics_and_routes_to_dlq(caplog) -> None:
    """Missing Neon records on stale Kafka events log safe diagnostics and route to DLQ."""
    from app.workers.orchestrator_worker import OrchestratorWorker

    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    producer = AsyncMock()
    worker = OrchestratorWorker(
        topics=["neurogrid.task.events"],
        group_id="neurogrid-workers-orchestrator",
        session_factory=mock_factory,
        producer=producer,
        settings=Settings(_env_file=None),
    )

    with (
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            return_value=True,
        ),
        patch(
            "app.workers.orchestrator_worker.TaskRepository.get_by_id",
            return_value=None,
        ),
        caplog.at_level("WARNING", logger="neurogrid.worker"),
    ):
        await worker.process_raw_message(
            topic="neurogrid.task.events",
            partition=0,
            offset=7,
            key=b"stale-task",
            value=_sample_task_created_bytes(),
        )

    assert producer.publish.await_args.args[0] == "neurogrid.events.dlq"
    assert any(
        "neurogrid-workers-orchestrator" in rec.message
        and "task.created" in rec.message
        and "neurogrid.task.events[0]@7" in rec.message
        and "does not exist" in rec.message
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_worker_retry_schedule_and_max_attempts_to_dlq() -> None:
    """Retryable errors publish to events.retry until KAFKA_MAX_RETRIES, then DLQ."""
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    producer = AsyncMock(spec=KafkaProducerManager)
    settings = Settings(_env_file=None, KAFKA_MAX_RETRIES=2)
    worker = _DummyWorker(
        topics=["neurogrid.task.events"],
        group_id="test-group",
        session_factory=mock_factory,
        producer=producer,
        settings=settings,
    )
    worker.raise_exc = RetryableError("temporary outage")

    with patch(
        "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
        return_value=True,
    ):
        await worker.process_raw_message(
            topic="neurogrid.task.events",
            partition=0,
            offset=10,
            key=b"k",
            value=_sample_task_created_bytes(attempt=1),
        )
    assert producer.publish.await_args.args[0] == "neurogrid.events.retry"
    retry_env = RetryEnvelope.model_validate_json(
        producer.publish.await_args.kwargs["value"].decode("utf-8")
    )
    assert retry_env.attempt == 2

    producer.reset_mock()
    with patch(
        "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
        return_value=True,
    ):
        await worker.process_raw_message(
            topic="neurogrid.task.events",
            partition=0,
            offset=11,
            key=b"k",
            value=_sample_task_created_bytes(attempt=2),
        )
    assert producer.publish.await_args.args[0] == "neurogrid.events.dlq"


@pytest.mark.asyncio
async def test_worker_manual_commit_and_graceful_shutdown() -> None:
    """BaseKafkaWorker commits offsets manually and stops cleanly on stop_event."""
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    stop_event = asyncio.Event()
    msg = SimpleNamespace(
        topic="neurogrid.task.events",
        partition=0,
        offset=42,
        key=b"k",
        value=_sample_task_created_bytes(),
    )

    mock_consumer = AsyncMock()

    async def _getmany(**_kwargs):
        if not stop_event.is_set():
            stop_event.set()
            return {"tp": [msg]}
        return {}

    mock_consumer.getmany.side_effect = _getmany

    worker = _DummyWorker(
        topics=["neurogrid.task.events"],
        group_id="test-group",
        session_factory=mock_factory,
        producer=AsyncMock(spec=KafkaProducerManager),
        settings=Settings(_env_file=None),
    )

    with (
        patch("app.workers.base.create_kafka_consumer", return_value=mock_consumer),
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            return_value=True,
        ),
    ):
        # Run with a fresh event, let _getmany set stop_event after returning 1 batch
        stop_event = asyncio.Event()

        async def _getmany_once(**_kwargs):
            stop_event.set()
            return {"tp": [msg]}

        # Keep stop_event unset during message processing, set after commit
        mock_consumer.getmany.side_effect = [
            {"tp": [msg]},
            {},
        ]

        async def _commit_and_stop(_offsets=None):
            stop_event.set()

        mock_consumer.commit.side_effect = _commit_and_stop
        await worker.run(stop_event)

    mock_consumer.start.assert_awaited_once()
    mock_consumer.commit.assert_awaited_once()
    mock_consumer.stop.assert_awaited_once()


def test_agent_worker_routing_by_role_and_id() -> None:
    """AgentWorker enforces role and agent_id routing constraints."""
    target_id = uuid.uuid4()
    worker = AgentWorker(
        topics=["neurogrid.agent.executions"],
        group_id="research-workers",
        session_factory=MagicMock(),
        producer=MagicMock(),
        settings=Settings(_env_file=None),
        supported_roles={"researcher"},
    )
    matching = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        source="orchestrator",
        payload=AgentTaskAssignedPayload(
            agent_id=target_id,
            agent_name="r1",
            agent_role="researcher",
            model_provider="openai",
            model_name="gpt-4o",
        ),
    )
    non_matching = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        source="orchestrator",
        payload=AgentTaskAssignedPayload(
            agent_id=target_id,
            agent_name="c1",
            agent_role="coder",
            model_provider="openai",
            model_name="gpt-4o",
        ),
    )
    assert worker.can_handle(matching) is True
    assert worker.can_handle(non_matching) is False


def test_kafka_health_endpoint_states() -> None:
    """GET /api/v1/health/kafka distinguishes unconfigured, connected, and unreachable."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(_env_file=None)
    client = TestClient(app)

    res_unconf = client.get("/api/v1/health/kafka")
    assert res_unconf.status_code == 503
    assert res_unconf.json()["kafka"] == "not_configured"

    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        KAFKA_BOOTSTRAP_SERVERS="secret-broker.example:9092",
        KAFKA_API_KEY="mykey",
        KAFKA_API_SECRET="mysecret",
    )

    mock_probe = AsyncMock()
    mock_probe.client.fetch_all_metadata = AsyncMock(return_value={})
    with patch(
        "app.services.kafka_health_service.AIOKafkaProducer",
        return_value=mock_probe,
    ):
        res_ok = client.get("/api/v1/health/kafka")
    assert res_ok.status_code == 200
    assert res_ok.json()["status"] == "healthy"
    assert res_ok.json()["kafka"] == "connected"
    assert "mysecret" not in res_ok.text

    mock_probe.start.side_effect = OSError(
        "failed to connect to secret-broker.example:9092 with mysecret"
    )
    with patch(
        "app.services.kafka_health_service.AIOKafkaProducer",
        return_value=mock_probe,
    ):
        res_down = client.get("/api/v1/health/kafka")
    assert res_down.status_code == 503
    assert res_down.json()["kafka"] == "unreachable"
    assert "mysecret" not in res_down.text
    assert "secret-broker.example" not in res_down.text
