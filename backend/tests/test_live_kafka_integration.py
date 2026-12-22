r"""Opt-in live integration tests against ntail Kafka and Neon PostgreSQL.

Run only when explicitly enabled:
    $env:RUN_LIVE_KAFKA_TESTS = "1"
    .\.venv\Scripts\python.exe -m pytest tests/test_live_kafka_integration.py -v
"""

import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest
from aiokafka import TopicPartition
from sqlalchemy import delete, select

from app.core.config import get_settings
from app.core.database import dispose_engine, get_session_factory
from app.core.kafka import KafkaProducerManager
from app.events import (
    TASK_EVENTS_TOPIC,
    EventEnvelope,
    TaskCreatedPayload,
    serialize_event,
)
from app.models import Agent, AgentExecution, OutboxEvent, ProcessedEvent, Task
from app.services.kafka_health_service import verify_kafka_health
from app.services.outbox_relay_service import OutboxRelayService
from app.services.task_service import TaskService
from app.workers.orchestrator_worker import OrchestratorWorker

pytestmark = pytest.mark.live_kafka

_RUN_LIVE = os.getenv("RUN_LIVE_KAFKA_TESTS") == "1"


def _require_live_env():
    if not _RUN_LIVE:
        pytest.skip("Set RUN_LIVE_KAFKA_TESTS=1 to run live ntail Kafka tests.")
    settings = get_settings()
    if not settings.is_kafka_configured or not settings.DATABASE_URL:
        pytest.skip("Both KAFKA_BOOTSTRAP_SERVERS and DATABASE_URL must be configured.")
    return settings


@pytest.mark.asyncio
async def test_live_kafka_broker_connectivity() -> None:
    """Test 1: Verify the real ntail Kafka broker is reachable via verify_kafka_health."""
    settings = _require_live_env()
    status = await verify_kafka_health(settings)
    assert status.healthy is True
    assert status.kafka == "connected"
    assert status.latency_ms is not None and status.latency_ms > 0


@pytest.mark.asyncio
async def test_live_kafka_producer_publish() -> None:
    """Test 2: Publish a uniquely tagged EventEnvelope to neurogrid.task.events."""
    settings = _require_live_env()
    run_id = uuid.uuid4().hex[:8]
    task_id = uuid.uuid4()
    envelope = EventEnvelope[TaskCreatedPayload](
        event_type="task.created",
        task_id=task_id,
        correlation_id=uuid.uuid4(),
        source=f"live-test-producer-{run_id}",
        payload=TaskCreatedPayload(
            title=f"[LIVE-TEST-{run_id}] Producer smoke event",
            priority=5,
        ),
    )

    producer = KafkaProducerManager(settings)
    await producer.start()
    try:
        await producer.publish(
            settings.kafka_topic(TASK_EVENTS_TOPIC),
            value=serialize_event(envelope),
            key=str(task_id),
        )
        await producer.flush()
    finally:
        await producer.stop()


@pytest.mark.asyncio
async def test_live_outbox_relay_publishes_to_ntail() -> None:
    """Test 3: Atomic Task + OutboxEvent persistence followed by OutboxRelayService publish."""
    settings = _require_live_env()
    await dispose_engine()
    run_id = uuid.uuid4().hex[:8]
    session_factory = get_session_factory()
    producer = KafkaProducerManager(settings)
    created_task_id = None

    try:
        async with session_factory() as session:
            service = TaskService(session, settings)
            task = await service.create_task(
                title=f"[LIVE-TEST-{run_id}] Outbox relay test",
                priority=6,
            )
            created_task_id = task.id

        await producer.start()
        relay = OutboxRelayService(
            session_factory=session_factory,
            producer=producer,
            settings=settings,
        )
        published_count = await relay.relay_once()
        assert published_count >= 1

        async with session_factory() as session:
            row = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.aggregate_id == created_task_id)
                )
            ).scalar_one()
            assert row.status == "published"
            assert row.published_at is not None
    finally:
        if created_task_id is not None:
            async with session_factory() as session:
                await session.execute(
                    delete(OutboxEvent).where(OutboxEvent.aggregate_id == created_task_id)
                )
                await session.execute(delete(Task).where(Task.id == created_task_id))
                await session.commit()
        await producer.stop()
        await dispose_engine()


@pytest.mark.asyncio
async def test_live_orchestrator_consumer_and_duplicate_deduplication() -> None:
    """Tests 4 & 5: Single OrchestratorWorker consumes live event, persists execution, and deduplicates redelivery."""
    settings = _require_live_env()
    await dispose_engine()
    run_id = uuid.uuid4().hex[:8]
    isolated_group = f"neurogrid-live-test-{run_id}"
    session_factory = get_session_factory()
    producer = KafkaProducerManager(settings)

    agent_id = uuid.uuid4()
    task_id = None
    event_id = None
    raw_event_bytes = None
    consumed_tp = None
    consumed_offset = None

    try:
        # 1. Create an isolated active test agent + task + outbox event
        async with session_factory() as session:
            agent = Agent(
                id=agent_id,
                name=f"live-test-agent-{run_id}",
                role="tester",
                system_prompt="Live integration test agent.",
                model_provider="test",
                model_name="test-model",
                configuration={},
                is_active=True,
                created_at=datetime.now(timezone.utc),
                updated_at=datetime.now(timezone.utc),
            )
            session.add(agent)
            await session.commit()

        async with session_factory() as session:
            service = TaskService(session, settings)
            task = await service.create_task(
                title=f"[LIVE-TEST-{run_id}] Orchestrator e2e",
                priority=7,
            )
            task_id = task.id

        async with session_factory() as session:
            outbox_row = (
                await session.execute(
                    select(OutboxEvent).where(OutboxEvent.aggregate_id == task_id)
                )
            ).scalar_one()
            event_id = uuid.UUID(str(outbox_row.payload["event_id"]))

        # 2. Relay outbox event to ntail
        await producer.start()
        relay = OutboxRelayService(
            session_factory=session_factory,
            producer=producer,
            settings=settings,
        )
        await relay.relay_once()

        # 3. Consume with a single isolated OrchestratorWorker
        topic = settings.kafka_topic(TASK_EVENTS_TOPIC)
        worker = OrchestratorWorker(
            topics=[topic],
            group_id=isolated_group,
            session_factory=session_factory,
            producer=producer,
            settings=settings,
        )
        from app.core.kafka import create_kafka_consumer
        from aiokafka import OffsetAndMetadata

        consumer = create_kafka_consumer([topic], isolated_group, settings)
        worker._consumer = consumer
        await consumer.start()
        try:
            deadline = asyncio.get_running_loop().time() + 25.0
            found = False
            while not found and asyncio.get_running_loop().time() < deadline:
                records = await consumer.getmany(timeout_ms=1000, max_records=20)
                for _tp, messages in records.items():
                    for msg in messages:
                        tp = TopicPartition(msg.topic, msg.partition)
                        if msg.key != str(task_id).encode("utf-8"):
                            await consumer.commit(
                                {tp: OffsetAndMetadata(msg.offset + 1, "")}
                            )
                            continue

                        await worker.process_raw_message(
                            topic=msg.topic,
                            partition=msg.partition,
                            offset=msg.offset,
                            key=msg.key,
                            value=msg.value,
                        )
                        await consumer.commit(
                            {tp: OffsetAndMetadata(msg.offset + 1, "")}
                        )
                        found = True
                        raw_event_bytes = msg.value
                        consumed_tp = tp
                        consumed_offset = msg.offset
                        break
                    if found:
                        break
            assert found, "OrchestratorWorker did not receive the live test event in time."
            committed = await consumer.committed(consumed_tp)
            assert committed is not None and committed >= consumed_offset + 1
        finally:
            await consumer.stop()

        # 4. Verify Neon persistence after consumption
        async with session_factory() as session:
            refreshed_task = (
                await session.execute(select(Task).where(Task.id == task_id))
            ).scalar_one()
            assert refreshed_task.status == "queued"

            executions = (
                await session.execute(
                    select(AgentExecution).where(AgentExecution.task_id == task_id)
                )
            ).scalars().all()
            assert len(executions) >= 1
            assert any(ex.agent_id == agent_id for ex in executions)

            dedup = (
                await session.execute(
                    select(ProcessedEvent).where(
                        ProcessedEvent.event_id == event_id,
                        ProcessedEvent.consumer_group == isolated_group,
                    )
                )
            ).scalar_one_or_none()
            assert dedup is not None

            exec_count_before = len(executions)

        # 5. Test 5: Simulate duplicate redelivery of the exact same event
        assert raw_event_bytes is not None
        await worker.process_raw_message(
            topic=topic,
            partition=consumed_tp.partition,
            offset=consumed_offset,
            key=str(task_id).encode("utf-8"),
            value=raw_event_bytes,
        )

        async with session_factory() as session:
            executions_after = (
                await session.execute(
                    select(AgentExecution).where(AgentExecution.task_id == task_id)
                )
            ).scalars().all()
            assert len(executions_after) == exec_count_before
    finally:
        async with session_factory() as session:
            if event_id is not None:
                await session.execute(
                    delete(ProcessedEvent).where(
                        ProcessedEvent.event_id == event_id,
                        ProcessedEvent.consumer_group == isolated_group,
                    )
                )
            if task_id is not None:
                exec_ids = (
                    await session.execute(
                        select(AgentExecution.id).where(AgentExecution.task_id == task_id)
                    )
                ).scalars().all()
                if exec_ids:
                    await session.execute(
                        delete(OutboxEvent).where(OutboxEvent.aggregate_id.in_(exec_ids))
                    )
                await session.execute(
                    delete(AgentExecution).where(AgentExecution.task_id == task_id)
                )
                await session.execute(
                    delete(OutboxEvent).where(OutboxEvent.aggregate_id == task_id)
                )
                await session.execute(delete(Task).where(Task.id == task_id))
            await session.execute(delete(Agent).where(Agent.id == agent_id))
            await session.commit()
        await producer.stop()
        await dispose_engine()
