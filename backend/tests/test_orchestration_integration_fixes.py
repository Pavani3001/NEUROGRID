"""Tests for Milestone 7B.1 orchestration runtime integration fixes."""

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka import OffsetAndMetadata, TopicPartition

from app.core.config import Settings
from app.events import (
    AgentExecutionCompletedPayload,
    AgentExecutionFailedPayload,
    AgentTaskAssignedPayload,
    EventEnvelope,
    serialize_event,
)
from app.models.execution import AgentExecution
from app.models.task import Task
from app.orchestration import (
    WorkflowAgent,
    WorkflowCoordinator,
    WorkflowDefinition,
    WorkflowLimits,
    WorkflowPlanner,
    WorkflowStep,
    WorkflowValidationError,
)
from app.workers.agent_worker import AgentWorker
from app.workers.retry import NonRetryableError, RetryableError
from app.workers.runner import build_orchestrator_worker, run_workers


def _mock_session_factory(session):
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = False
    return MagicMock(return_value=cm)


@pytest.mark.asyncio
async def test_runner_orchestrator_worker_subscribes_both_topics_and_routes_events() -> None:
    """build_orchestrator_worker subscribes to task.events and agent.executions and routes to coordinator."""
    settings = Settings(_env_file=None, KAFKA_TOPIC_PREFIX="neurogrid", KAFKA_CONSUMER_GROUP="neurogrid-workers")
    session = AsyncMock()
    worker = build_orchestrator_worker(
        settings=settings,
        session_factory=_mock_session_factory(session),
        producer=AsyncMock(),
    )

    assert worker.topics == ["neurogrid.task.events", "neurogrid.agent.executions"]
    assert worker.group_id == "neurogrid-workers-orchestrator"
    assert worker._coordinator is not None

    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    completed_env = EventEnvelope[AgentExecutionCompletedPayload](
        event_type="agent.execution.completed",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="agent-worker",
        payload=AgentExecutionCompletedPayload(agent_id=agent_id, output_data={"ok": True}),
    )
    failed_env = EventEnvelope[AgentExecutionFailedPayload](
        event_type="agent.execution.failed",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="agent-worker",
        payload=AgentExecutionFailedPayload(
            agent_id=agent_id, error_code="Err", error_message="boom", retryable=False
        ),
    )

    with (
        patch.object(
            worker._coordinator, "on_execution_completed", new=AsyncMock(return_value=[])
        ) as mock_comp,
        patch.object(
            worker._coordinator, "on_execution_failed", new=AsyncMock(return_value=[])
        ) as mock_fail,
    ):
        await worker.handle_event(completed_env, session)
        await worker.handle_event(failed_env, session)

    mock_comp.assert_awaited_once()
    mock_fail.assert_awaited_once()


@pytest.mark.asyncio
async def test_agent_worker_retryable_vs_terminal_failure_and_idempotency() -> None:
    """Retryable errors below max do not emit terminal failure; terminal failure persists & emits once."""
    agent_id = uuid.uuid4()
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={},
    )
    session = AsyncMock()
    session.add = MagicMock()
    producer = AsyncMock()
    settings = Settings(_env_file=None, KAFKA_MAX_RETRIES=3)

    executor = MagicMock()
    executor.execute = AsyncMock(side_effect=RetryableError("transient 503"))

    worker = AgentWorker(
        topics=["neurogrid.agent.executions"],
        group_id="neurogrid-workers-agents",
        session_factory=_mock_session_factory(session),
        producer=producer,
        settings=settings,
        executor=executor,
    )

    def _make_assigned(attempt: int):
        return EventEnvelope[AgentTaskAssignedPayload](
            event_type="agent.task.assigned",
            task_id=task_id,
            execution_id=exec_id,
            correlation_id=uuid.uuid4(),
            source="coordinator",
            attempt=attempt,
            payload=AgentTaskAssignedPayload(
                agent_id=agent_id,
                agent_name="a1",
                agent_role="analyst",
                model_provider="openai",
                model_name="gpt-4o-mini",
            ),
        )

    enqueued = []

    async def _fake_enqueue(**kwargs):
        enqueued.append(kwargs)
        return SimpleNamespace(**kwargs)

    # 1. Attempt 1 (< 3): raises RetryableError, no agent.execution.failed emitted
    with (
        patch("app.workers.agent_worker.ExecutionRepository.get_by_id", return_value=execution),
        patch("app.workers.agent_worker.OutboxRepository.enqueue", side_effect=_fake_enqueue),
    ):
        with pytest.raises(RetryableError):
            await worker.handle_event(_make_assigned(attempt=1), session)
    assert not any(e["event_type"] == "agent.execution.failed" for e in enqueued)

    # 2. Terminal failure (NonRetryableError) -> marks execution failed & emits 1 outbox event
    enqueued.clear()
    execution.status = "pending"
    executor.execute = AsyncMock(side_effect=NonRetryableError("bad schema"))
    with (
        patch("app.workers.agent_worker.ExecutionRepository.get_by_id", return_value=execution),
        patch("app.workers.agent_worker.OutboxRepository.enqueue", side_effect=_fake_enqueue),
    ):
        await worker.handle_event(_make_assigned(attempt=1), session)
    assert execution.status == "failed"
    failed_events = [e for e in enqueued if e["event_type"] == "agent.execution.failed"]
    assert len(failed_events) == 1

    # 3. Duplicate terminal failure is idempotent (no second outbox event)
    enqueued.clear()
    with (
        patch("app.workers.agent_worker.ExecutionRepository.get_by_id", return_value=execution),
        patch("app.workers.agent_worker.OutboxRepository.enqueue", side_effect=_fake_enqueue),
    ):
        await worker.handle_event(_make_assigned(attempt=1), session)
    assert not any(e["event_type"] == "agent.execution.failed" for e in enqueued)


@pytest.mark.asyncio
async def test_failure_persistence_error_prevents_offset_commit() -> None:
    """If DB/outbox fails while recording terminal failure, Kafka offset is NOT committed."""
    agent_id = uuid.uuid4()
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    execution = AgentExecution(
        id=exec_id, task_id=task_id, agent_id=agent_id, status="pending", input_data={}
    )
    session = AsyncMock()
    tp0 = TopicPartition("neurogrid.agent.executions", 0)
    raw = serialize_event(
        EventEnvelope[AgentTaskAssignedPayload](
            event_type="agent.task.assigned",
            task_id=task_id,
            execution_id=exec_id,
            source="coordinator",
            payload=AgentTaskAssignedPayload(
                agent_id=agent_id,
                agent_name="a1",
                agent_role="analyst",
                model_provider="openai",
                model_name="gpt-4o-mini",
            ),
        )
    )
    msg = SimpleNamespace(
        topic="neurogrid.agent.executions",
        partition=0,
        offset=5,
        key=str(task_id).encode(),
        value=raw,
    )
    mock_consumer = AsyncMock()
    mock_consumer.getmany.return_value = {tp0: [msg]}

    executor = MagicMock()
    executor.execute = AsyncMock(side_effect=NonRetryableError("fatal"))
    worker = AgentWorker(
        topics=["neurogrid.agent.executions"],
        group_id="neurogrid-workers-agents",
        session_factory=_mock_session_factory(session),
        producer=AsyncMock(),
        settings=Settings(_env_file=None),
        executor=executor,
    )

    with (
        patch("app.workers.base.create_kafka_consumer", return_value=mock_consumer),
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            return_value=True,
        ),
        patch("app.workers.agent_worker.ExecutionRepository.get_by_id", return_value=execution),
        patch(
            "app.workers.agent_worker.OutboxRepository.enqueue",
            side_effect=[None, RuntimeError("neon outbox write failed")],
        ),
    ):
        # First enqueue is agent.execution.started, second is agent.execution.failed -> raises
        # BaseKafkaWorker catches RuntimeError and tries to publish to events.retry; make producer fail too
        worker.producer.publish = AsyncMock(side_effect=RuntimeError("kafka down"))
        with pytest.raises(RuntimeError):
            await worker.run(asyncio.Event())

    mock_consumer.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_configured_max_concurrency_preserved_and_missing_raises() -> None:
    """WorkflowCoordinator uses configured max_concurrency=2 (not 5) and rejects missing config."""
    a1 = WorkflowAgent(
        agent_id=uuid.uuid4(), name="r1", role="researcher", capabilities=["research"]
    )
    wf = WorkflowDefinition(
        workflow_id=uuid.uuid4(),
        name="conc-2-wf",
        agents=[a1],
        steps=[
            WorkflowStep(step_id=f"s{i}", name=f"S{i}", agent_id=a1.agent_id)
            for i in range(4)
        ],
        limits=WorkflowLimits(max_steps=10, max_concurrency=2),
    )
    plan = WorkflowPlanner().build_execution_plan(wf, task_id=uuid.uuid4())
    executions = [
        AgentExecution(
            id=t.planned_task_id,
            task_id=plan.task_id,
            agent_id=t.agent_id,
            workflow_id=plan.workflow_id,
            status="pending",
            input_data={
                "step_id": t.step_id,
                "depends_on": [],
                "max_concurrency": plan.max_concurrency,
                "dispatched": t.step_id in ("s0", "s1"),
            },
        )
        for stage in plan.stages
        for t in stage
    ]
    task = Task(id=plan.task_id, title="Conc Test", status="running", priority=5)
    coordinator = WorkflowCoordinator(Settings(_env_file=None))
    session = AsyncMock()

    with (
        patch(
            "app.orchestration.coordinator.ExecutionRepository.list_by_task",
            return_value=executions,
        ),
        patch(
            "app.orchestration.coordinator.TaskRepository.get_by_id",
            return_value=task,
        ),
        patch(
            "app.orchestration.coordinator.AgentRepository.get_by_id",
            return_value=None,
        ),
        patch(
            "app.orchestration.coordinator.OutboxRepository.enqueue",
            new=AsyncMock(),
        ),
    ):
        # When s0 completes, 1 slot is still active (s1), so ONLY 1 new step (s2) can dispatch (limit=2)
        dispatched = await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=executions[0].id,
            correlation_id=plan.correlation_id,
            output_data={},
            session=session,
        )
        assert len(dispatched) == 1

        # Missing max_concurrency without workflow fallback raises explicitly
        executions[1].input_data.pop("max_concurrency", None)
        executions[1].workflow_id = None
        with pytest.raises(WorkflowValidationError, match="max_concurrency"):
            await coordinator.on_execution_completed(
                task_id=plan.task_id,
                execution_id=executions[1].id,
                correlation_id=plan.correlation_id,
                output_data={},
                session=session,
            )


@pytest.mark.asyncio
async def test_worker_runner_startup_and_shutdown_cleans_up_resources() -> None:
    """run_workers starts and cleanly disposes producer, redis, and DB engine on shutdown."""
    settings = Settings(
        _env_file=None,
        KAFKA_BOOTSTRAP_SERVERS="broker:9092",
        REDIS_URL="redis://localhost:6379/0",
    )
    mock_producer = AsyncMock()
    mock_redis = AsyncMock()
    mock_orch = MagicMock()

    async def _quick_stop(stop_event):
        stop_event.set()

    mock_orch.run = AsyncMock(side_effect=_quick_stop)

    with (
        patch("app.workers.runner.get_settings", return_value=settings),
        patch("app.workers.runner.KafkaProducerManager", return_value=mock_producer),
        patch("app.workers.runner.RedisManager", return_value=mock_redis),
        patch("app.workers.runner.get_session_factory", return_value=MagicMock()),
        patch("app.workers.runner.build_orchestrator_worker", return_value=mock_orch),
        patch("app.workers.runner.dispose_engine", new=AsyncMock()) as mock_dispose_db,
    ):
        await run_workers("orchestrator")

    mock_producer.start.assert_awaited_once()
    mock_redis.start.assert_awaited_once()
    mock_redis.stop.assert_awaited_once()
    mock_producer.stop.assert_awaited_once()
    mock_dispose_db.assert_awaited_once()
