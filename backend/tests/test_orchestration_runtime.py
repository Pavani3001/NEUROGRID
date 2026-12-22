"""Mocked unit tests for Milestone 7B multi-agent orchestration runtime."""

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.agents import (
    AgentEngine,
    EngineAgentExecutor,
    LLMResponse,
    ProviderRegistry,
    ProviderResponseError,
    ToolExecutor,
    create_default_tool_registry,
)
from app.core.config import Settings
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.task import Task
from app.orchestration import (
    WorkflowAgent,
    WorkflowCoordinator,
    WorkflowDefinition,
    WorkflowDependency,
    WorkflowLimits,
    WorkflowPlanner,
    WorkflowStep,
)
from app.workers.orchestrator_worker import OrchestratorWorker
from app.workers.retry import NonRetryableError, RetryableError


def _make_plan(*, max_concurrency: int = 2):
    a1 = WorkflowAgent(
        agent_id=uuid.uuid4(),
        name="r1",
        role="researcher",
        capabilities=["research"],
    )
    a2 = WorkflowAgent(
        agent_id=uuid.uuid4(),
        name="a1",
        role="analyst",
        capabilities=["analysis"],
    )
    wf = WorkflowDefinition(
        workflow_id=uuid.uuid4(),
        name="runtime-wf",
        agents=[a1, a2],
        steps=[
            WorkflowStep(
                step_id="root_1",
                name="Root 1",
                agent_id=a1.agent_id,
                required_capabilities=["research"],
            ),
            WorkflowStep(
                step_id="root_2",
                name="Root 2",
                agent_id=a1.agent_id,
                required_capabilities=["research"],
            ),
            WorkflowStep(
                step_id="root_3",
                name="Root 3",
                agent_id=a1.agent_id,
                required_capabilities=["research"],
            ),
            WorkflowStep(
                step_id="child_1",
                name="Child 1",
                agent_id=a2.agent_id,
                required_capabilities=["analysis"],
                dependencies=[
                    WorkflowDependency(depends_on_step_id="root_1"),
                    WorkflowDependency(depends_on_step_id="root_2"),
                ],
            ),
        ],
        limits=WorkflowLimits(max_steps=10, max_concurrency=max_concurrency),
    )
    task_id = uuid.uuid4()
    corr_id = uuid.uuid4()
    plan = WorkflowPlanner().build_execution_plan(
        wf, task_id=task_id, correlation_id=corr_id
    )
    return plan, a1, a2


@pytest.mark.asyncio
async def test_initial_dispatch_concurrency_and_duplicate_dispatch_prevention() -> None:
    """start_plan dispatches only root steps up to max_concurrency and prevents duplicates."""
    plan, _a1, _a2 = _make_plan(max_concurrency=2)
    task = Task(id=plan.task_id, title="Run WF", status="pending", priority=5)
    session = AsyncMock()
    session.add = MagicMock()

    coordinator = WorkflowCoordinator(Settings(_env_file=None))
    enqueued_events = []

    async def _fake_enqueue(**kwargs):
        enqueued_events.append(kwargs)
        return SimpleNamespace(**kwargs)

    with (
        patch(
            "app.orchestration.coordinator.ExecutionRepository.list_by_task",
            side_effect=[[], [MagicMock()]],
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
            side_effect=_fake_enqueue,
        ),
    ):
        records = await coordinator.start_plan(plan, session)
        assert len(records) == 4
        # Only 2 of 3 root steps dispatched due to max_concurrency=2, plus 1 task.dispatched
        assigned = [e for e in enqueued_events if e["event_type"] == "agent.task.assigned"]
        assert len(assigned) == 2
        assert all(
            e["payload"]["correlation_id"] == str(plan.correlation_id)
            for e in enqueued_events
        )

        # Second call with existing executions must not duplicate dispatch
        enqueued_events.clear()
        await coordinator.start_plan(plan, session)
        assert enqueued_events == []


@pytest.mark.asyncio
async def test_dependency_unblocking_completion_and_duplicate_result_idempotency() -> None:
    """Dependent step stays blocked until all prerequisites complete; duplicate results are no-ops."""
    plan, a1, a2 = _make_plan(max_concurrency=2)
    task = Task(id=plan.task_id, title="Run WF", status="running", priority=5)
    executions = [
        AgentExecution(
            id=t.planned_task_id,
            task_id=plan.task_id,
            agent_id=t.agent_id,
            workflow_id=plan.workflow_id,
            status="pending",
            input_data={
                "step_id": t.step_id,
                "depends_on": t.depends_on_step_ids,
                "dispatched": t.step_id in ("root_1", "root_2"),
            },
        )
        for stage in plan.stages
        for t in stage
    ]
    r1_id, r2_id, r3_id, child_id = [e.id for e in executions]
    session = AsyncMock()
    coordinator = WorkflowCoordinator(Settings(_env_file=None))
    enqueued = []

    async def _fake_enqueue(**kwargs):
        enqueued.append(kwargs)
        return SimpleNamespace(**kwargs)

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
            side_effect=_fake_enqueue,
        ),
    ):
        # 1. root_1 completes -> root_3 unblocks (slot freed), child_1 still waits for root_2
        dispatched_1 = await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=r1_id,
            correlation_id=plan.correlation_id,
            output_data={"ok": 1},
            session=session,
            max_concurrency=2,
        )
        assert dispatched_1 == [r3_id]

        # Duplicate completion of root_1 is idempotent
        dup = await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=r1_id,
            correlation_id=plan.correlation_id,
            output_data={"ok": 1},
            session=session,
            max_concurrency=2,
        )
        assert dup == []

        # 2. root_2 completes -> child_1 now unblocks!
        dispatched_2 = await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=r2_id,
            correlation_id=plan.correlation_id,
            output_data={"ok": 2},
            session=session,
            max_concurrency=2,
        )
        assert dispatched_2 == [child_id]

        # 3. root_3 and child_1 complete -> task.completed emitted
        await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=r3_id,
            correlation_id=plan.correlation_id,
            output_data={"ok": 3},
            session=session,
            max_concurrency=2,
        )
        await coordinator.on_execution_completed(
            task_id=plan.task_id,
            execution_id=child_id,
            correlation_id=plan.correlation_id,
            output_data={"ok": 4},
            session=session,
            max_concurrency=2,
        )
        assert task.status == "completed"
        assert any(e["event_type"] == "task.completed" for e in enqueued)


@pytest.mark.asyncio
async def test_failure_propagation_cancellation_and_redis_degraded_behavior() -> None:
    """Upstream failure cancels blocked downstream steps; cancellation and Redis errors degrade safely."""
    plan, _a1, _a2 = _make_plan(max_concurrency=2)
    task = Task(id=plan.task_id, title="Run WF", status="running", priority=5)
    executions = [
        AgentExecution(
            id=t.planned_task_id,
            task_id=plan.task_id,
            agent_id=t.agent_id,
            workflow_id=plan.workflow_id,
            status="pending",
            input_data={
                "step_id": t.step_id,
                "depends_on": t.depends_on_step_ids,
            },
        )
        for stage in plan.stages
        for t in stage
    ]
    r1_id, _r2_id, _r3_id, child_id = [e.id for e in executions]
    session = AsyncMock()

    # Failing Redis services must not break coordination
    failing_state = MagicMock()
    failing_state.set_task_state = AsyncMock(side_effect=RuntimeError("redis down"))
    failing_state.set_execution_state = AsyncMock(side_effect=RuntimeError("redis down"))
    failing_lock = MagicMock()
    failing_lock.acquire = AsyncMock(side_effect=RuntimeError("redis down"))
    failing_pubsub = MagicMock()
    failing_pubsub.publish = AsyncMock(side_effect=RuntimeError("redis down"))

    coordinator = WorkflowCoordinator(
        Settings(_env_file=None),
        state_service=failing_state,
        lock_service=failing_lock,
        pubsub_service=failing_pubsub,
    )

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
            "app.orchestration.coordinator.OutboxRepository.enqueue",
            new=AsyncMock(),
        ),
    ):
        blocked = await coordinator.on_execution_failed(
            task_id=plan.task_id,
            execution_id=r1_id,
            correlation_id=plan.correlation_id,
            error_message="provider error",
            session=session,
        )
        assert blocked == [child_id]
        assert executions[0].status == "failed"
        assert executions[3].status == "cancelled"

        cancelled = await coordinator.cancel_task(plan.task_id, session)
        assert cancelled == 2  # root_2 and root_3 were still pending
        assert task.status == "cancelled"


@pytest.mark.asyncio
async def test_engine_agent_executor_success_failure_and_timeout() -> None:
    """EngineAgentExecutor bridges AgentEngine + ToolExecutor and classifies retryable vs fatal errors."""
    agent_id = uuid.uuid4()
    db_agent = Agent(
        id=agent_id,
        name="cost-agent",
        role="estimator",
        system_prompt="Estimate.",
        model_provider="openai",
        model_name="gpt-4o-mini",
        configuration={"capabilities": ["cost_estimation"]},
        is_active=True,
    )
    execution = AgentExecution(
        id=uuid.uuid4(),
        task_id=uuid.uuid4(),
        agent_id=agent_id,
        status="running",
        input_data={"task_title": "Estimate cost"},
    )
    from app.events import AgentTaskAssignedPayload, EventEnvelope

    event = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=execution.task_id,
        execution_id=execution.id,
        correlation_id=uuid.uuid4(),
        source="neurogrid-coordinator",
        payload=AgentTaskAssignedPayload(
            agent_id=agent_id,
            agent_name="cost-agent",
            agent_role="estimator",
            model_provider="openai",
            model_name="gpt-4o-mini",
        ),
    )

    mock_provider = MagicMock()
    mock_provider.generate_text = AsyncMock(
        return_value=LLMResponse(
            content="Estimated 10 units.",
            model="gpt-4o-mini",
            provider="openai",
            usage={"total_tokens": 20},
        )
    )
    reg = ProviderRegistry()
    reg.register("openai", lambda _s: mock_provider)
    tool_exec = ToolExecutor(create_default_tool_registry())
    engine = AgentEngine(reg, Settings(_env_file=None), tool_executor=tool_exec)

    executor = EngineAgentExecutor(engine, agent_model=db_agent)
    out = await executor.execute(event, execution)
    assert out["summary"] == "Estimated 10 units."
    assert out["confidence"] is None
    assert out["evidence_refs"] == []
    assert out["authorized_tools"] == ["calculator"]
    assert out["token_usage"] == {"total_tokens": 20}

    # Retryable provider failure -> RetryableError
    mock_provider.generate_text.side_effect = ProviderResponseError("503")
    with pytest.raises(RetryableError):
        await executor.execute(event, execution)

    # Disabled agent -> NonRetryableError
    db_agent.is_active = False
    with pytest.raises(NonRetryableError):
        await executor.execute(event, execution)


@pytest.mark.asyncio
async def test_orchestrator_worker_dispatches_execution_events_to_coordinator() -> None:
    """OrchestratorWorker routes agent.execution.completed/failed to WorkflowCoordinator."""
    from app.events import AgentExecutionCompletedPayload, EventEnvelope

    coordinator = MagicMock()
    coordinator.on_execution_completed = AsyncMock(return_value=[])
    worker = OrchestratorWorker(
        coordinator=coordinator,
        topics=["neurogrid.agent.executions"],
        group_id="orch-group",
        session_factory=MagicMock(),
        producer=MagicMock(),
        settings=Settings(_env_file=None),
    )
    evt = EventEnvelope[AgentExecutionCompletedPayload](
        event_type="agent.execution.completed",
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        source="agent-worker",
        payload=AgentExecutionCompletedPayload(
            agent_id=uuid.uuid4(), output_data={"summary": "done"}, duration_ms=10.0
        ),
    )
    await worker.handle_event(evt, AsyncMock())
    coordinator.on_execution_completed.assert_awaited_once()
