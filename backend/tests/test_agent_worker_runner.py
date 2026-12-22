"""Unit tests for Milestone 11 AgentWorker runtime integration."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.agents.engine_executor import EngineAgentExecutor
from app.agents.schemas import LLMResponse
from app.core.config import Settings
from app.events import AgentTaskAssignedPayload, EventEnvelope
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.workers.runner import build_agent_worker, run_workers


def _mock_session_factory(session):
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = False
    return MagicMock(return_value=cm)


@pytest.mark.asyncio
async def test_build_agent_worker_initialization_and_distinct_group() -> None:
    """build_agent_worker subscribes to agent.executions with EngineAgentExecutor."""
    settings = Settings(
        _env_file=None,
        KAFKA_TOPIC_PREFIX="neurogrid",
        KAFKA_CONSUMER_GROUP="neurogrid-workers",
        LLM_API_KEY=None,
    )
    worker = build_agent_worker(
        settings=settings,
        session_factory=_mock_session_factory(AsyncMock()),
        producer=AsyncMock(),
    )

    assert worker.topics == ["neurogrid.agent.executions"]
    assert worker.group_id == "neurogrid-workers-agent"
    assert isinstance(worker.executor, EngineAgentExecutor)


@pytest.mark.asyncio
async def test_agent_worker_executes_via_engine_executor_with_mocked_provider() -> None:
    """AgentWorker loads Agent model, runs EngineAgentExecutor, and emits completion."""
    settings = Settings(
        _env_file=None,
        KAFKA_TOPIC_PREFIX="neurogrid",
        KAFKA_CONSUMER_GROUP="neurogrid-workers",
        LLM_PROVIDER="openai",
        LLM_API_KEY="sk-test-key-not-real",
    )
    agent_id = uuid.uuid4()
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    agent_model = Agent(
        id=agent_id,
        name="researcher-1",
        role="researcher",
        system_prompt="Analyze carefully.",
        model_provider="openai",
        model_name="gpt-4o-mini",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    execution_model = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={"task_title": "Verify runtime"},
    )

    session = AsyncMock()
    worker = build_agent_worker(
        settings=settings,
        session_factory=_mock_session_factory(session),
        producer=AsyncMock(),
    )

    event = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="coordinator",
        payload=AgentTaskAssignedPayload(
            agent_id=agent_id,
            agent_name="researcher-1",
            agent_role="researcher",
            model_provider="openai",
            model_name="gpt-4o-mini",
            input_data={},
        ),
    )

    fake_response = LLMResponse(
        content="Verified runtime output.",
        model="gpt-4o-mini",
        provider="openai",
        usage={"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
    )

    with (
        patch(
            "app.workers.agent_worker.ExecutionRepository"
        ) as mock_exec_repo_cls,
        patch("app.workers.agent_worker.AgentRepository") as mock_agent_repo_cls,
        patch("app.workers.agent_worker.OutboxRepository") as mock_outbox_cls,
        patch(
            "app.agents.providers.openai_provider.OpenAICompatibleProvider.generate_text",
            new=AsyncMock(return_value=fake_response),
        ),
    ):
        exec_repo = mock_exec_repo_cls.return_value
        exec_repo.get_by_id = AsyncMock(return_value=execution_model)
        exec_repo.update = AsyncMock()

        agent_repo = mock_agent_repo_cls.return_value
        agent_repo.get_by_id = AsyncMock(return_value=agent_model)

        outbox_repo = mock_outbox_cls.return_value
        outbox_repo.enqueue = AsyncMock()

        await worker.handle_event(event, session)

    assert outbox_repo.enqueue.await_count == 2
    completed_call = outbox_repo.enqueue.await_args_list[1].kwargs
    assert completed_call["event_type"] == "agent.execution.completed"


@pytest.mark.asyncio
async def test_agent_worker_missing_llm_key_records_terminal_failure() -> None:
    """Missing LLM_API_KEY fails execution with ProviderNotConfiguredError without fabricating output."""
    settings = Settings(
        _env_file=None,
        KAFKA_TOPIC_PREFIX="neurogrid",
        KAFKA_CONSUMER_GROUP="neurogrid-workers",
        LLM_PROVIDER="openai",
        LLM_API_KEY=None,
    )
    agent_id = uuid.uuid4()
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    agent_model = Agent(
        id=agent_id,
        name="researcher-1",
        role="researcher",
        system_prompt="Analyze carefully.",
        model_provider="openai",
        model_name="gpt-4o-mini",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    execution_model = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={"task_title": "Verify missing key"},
    )

    session = AsyncMock()
    worker = build_agent_worker(
        settings=settings,
        session_factory=_mock_session_factory(session),
        producer=AsyncMock(),
    )

    event = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="coordinator",
        payload=AgentTaskAssignedPayload(
            agent_id=agent_id,
            agent_name="researcher-1",
            agent_role="researcher",
            model_provider="openai",
            model_name="gpt-4o-mini",
            input_data={},
        ),
    )

    with (
        patch(
            "app.workers.agent_worker.ExecutionRepository"
        ) as mock_exec_repo_cls,
        patch("app.workers.agent_worker.AgentRepository") as mock_agent_repo_cls,
        patch("app.workers.agent_worker.OutboxRepository") as mock_outbox_cls,
    ):
        exec_repo = mock_exec_repo_cls.return_value
        exec_repo.get_by_id = AsyncMock(return_value=execution_model)
        exec_repo.update = AsyncMock()

        agent_repo = mock_agent_repo_cls.return_value
        agent_repo.get_by_id = AsyncMock(return_value=agent_model)

        outbox_repo = mock_outbox_cls.return_value
        outbox_repo.enqueue = AsyncMock()

        await worker.handle_event(event, session)

    assert outbox_repo.enqueue.await_count == 2
    failed_call = outbox_repo.enqueue.await_args_list[1].kwargs
    assert failed_call["event_type"] == "agent.execution.failed"


@pytest.mark.asyncio
async def test_run_workers_agent_and_all_modes_and_cleanup_on_failure() -> None:
    """run_workers supports 'agent' and 'all' modes and cleans up on worker failure."""
    settings = Settings(
        _env_file=None,
        KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
        DATABASE_URL="postgresql://user:pass@localhost:5432/db",
    )

    fake_producer = MagicMock()
    fake_producer.start = AsyncMock()
    fake_producer.stop = AsyncMock()

    # 1. 'agent' mode runs only AgentWorker
    with (
        patch("app.workers.runner.get_settings", return_value=settings),
        patch("app.workers.runner.KafkaProducerManager", return_value=fake_producer),
        patch("app.workers.runner.get_session_factory", return_value=MagicMock()),
        patch("app.workers.runner.dispose_engine", new=AsyncMock()) as mock_dispose,
        patch("app.workers.runner.build_agent_worker") as mock_build_agent,
    ):
        agent_worker = MagicMock()
        agent_worker.run = AsyncMock(return_value=None)
        mock_build_agent.return_value = agent_worker

        await run_workers("agent")

        mock_build_agent.assert_called_once()
        agent_worker.run.assert_awaited_once()
        fake_producer.stop.assert_awaited_once()
        mock_dispose.assert_awaited_once()

    # 2. 'all' mode runs relay, orchestrator, agent, and retry and cleans up on failure
    fake_producer.stop.reset_mock()
    with (
        patch("app.workers.runner.get_settings", return_value=settings),
        patch("app.workers.runner.KafkaProducerManager", return_value=fake_producer),
        patch("app.workers.runner.get_session_factory", return_value=MagicMock()),
        patch("app.workers.runner.dispose_engine", new=AsyncMock()) as mock_dispose,
        patch("app.workers.runner.OutboxRelayService") as mock_relay_cls,
        patch("app.workers.runner.build_orchestrator_worker") as mock_build_orch,
        patch("app.workers.runner.build_agent_worker") as mock_build_agent,
        patch("app.workers.runner.RetrySchedulerWorker") as mock_retry_cls,
    ):
        mock_relay_cls.return_value.run_loop = AsyncMock(return_value=None)
        mock_build_orch.return_value.run = AsyncMock(return_value=None)
        mock_build_agent.return_value.run = AsyncMock(
            side_effect=RuntimeError("boom")
        )
        mock_retry_cls.return_value.run = AsyncMock(return_value=None)

        with pytest.raises(RuntimeError, match="boom"):
            await run_workers("all")

        mock_build_orch.assert_called_once()
        mock_build_agent.assert_called_once()
        fake_producer.stop.assert_awaited_once()
        mock_dispose.assert_awaited_once()
