"""Mocked audit tests for Gemini + AgentEngine + AgentWorker + 1536-dim consistency."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.agents import (
    AgentEngine,
    AgentExecutionContext,
    GeminiProvider,
    ProviderEmbeddingAdapter,
    agent_definition_from_model,
    create_default_registry,
)
from app.core.config import Settings
from app.events import AgentTaskAssignedPayload, EventEnvelope
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.services.elasticsearch_vector_service import (
    DEFAULT_EMBEDDING_DIMENSION,
    build_vector_index_mapping,
)
from app.workers.runner import build_agent_worker


def _gemini_settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        LLM_PROVIDER="gemini",
        LLM_API_KEY="AIza-audit-secret-key",
        LLM_MODEL="gemini-flash-lite-latest",
        LLM_EMBEDDING_MODEL="gemini-embedding-001",
        LLM_EMBEDDING_DIMENSION=1536,
        KAFKA_TOPIC_PREFIX="neurogrid",
        KAFKA_CONSUMER_GROUP="neurogrid-workers",
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _mock_httpx_client(response):
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.post = AsyncMock(return_value=response)
    return client


def test_1536_embedding_dimension_consistency_across_services() -> None:
    """Default Settings, GeminiProvider, ProviderEmbeddingAdapter, and ES mapping all use 1536."""
    default_settings = Settings(_env_file=None)
    assert default_settings.LLM_EMBEDDING_DIMENSION == 1536
    assert DEFAULT_EMBEDDING_DIMENSION == 1536

    provider = create_default_registry().get("gemini", _gemini_settings())
    assert isinstance(provider, GeminiProvider)
    adapter = ProviderEmbeddingAdapter(
        provider, dimension=default_settings.LLM_EMBEDDING_DIMENSION
    )
    assert adapter.dimension == 1536

    mapping = build_vector_index_mapping(default_settings.LLM_EMBEDDING_DIMENSION)
    assert mapping["properties"]["embedding"]["dims"] == 1536


@pytest.mark.asyncio
async def test_agent_engine_structured_json_with_gemini_flash_lite() -> None:
    """AgentEngine executes structured JSON output through GeminiProvider."""
    settings = _gemini_settings()
    engine = AgentEngine(create_default_registry(), settings)
    agent_model = Agent(
        id=uuid.uuid4(),
        name="gemini-analyst",
        role="analyst",
        system_prompt="Return JSON.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["analysis"]},
        is_active=True,
    )
    definition = agent_definition_from_model(agent_model)
    context = AgentExecutionContext(
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        task_title="Audit structured output",
    )

    resp = MagicMock(status_code=200)
    resp.json.return_value = {
        "choices": [
            {
                "message": {
                    "content": '{"summary": "Structured Gemini OK", "confidence": 0.9}'
                }
            }
        ]
    }
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(resp),
    ):
        result = await engine.execute(definition, context, structured=True)

    assert result.status == "completed"
    assert result.output is not None
    assert result.output.summary == "Structured Gemini OK"
    assert result.confidence == 0.9


@pytest.mark.asyncio
async def test_agent_worker_executes_gemini_task_and_handles_auth_error_safely() -> None:
    """AgentWorker executes Gemini tasks and marks 401 auth errors non-retryable without secret leak."""
    settings = _gemini_settings()
    agent_id = uuid.uuid4()
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    agent_model = Agent(
        id=agent_id,
        name="gemini-worker-agent",
        role="researcher",
        system_prompt="Research carefully.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    execution_model = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={"task_title": "Live audit task"},
    )

    session = AsyncMock()
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = False
    worker = build_agent_worker(
        settings=settings,
        session_factory=MagicMock(return_value=cm),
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
            agent_name="gemini-worker-agent",
            agent_role="researcher",
            model_provider="gemini",
            model_name="gemini-flash-lite-latest",
            input_data={},
        ),
    )

    # 1. Success path
    ok_resp = MagicMock(status_code=200)
    ok_resp.json.return_value = {
        "model": "gemini-flash-lite-latest",
        "choices": [{"message": {"content": "Gemini worker OK."}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 4, "completion_tokens": 3, "total_tokens": 7},
    }
    with (
        patch("app.workers.agent_worker.ExecutionRepository") as mock_exec_cls,
        patch("app.workers.agent_worker.AgentRepository") as mock_agent_cls,
        patch("app.workers.agent_worker.OutboxRepository") as mock_outbox_cls,
        patch(
            "app.agents.providers.gemini_provider.httpx.AsyncClient",
            return_value=_mock_httpx_client(ok_resp),
        ),
    ):
        mock_exec_cls.return_value.get_by_id = AsyncMock(return_value=execution_model)
        mock_exec_cls.return_value.update = AsyncMock()
        mock_agent_cls.return_value.get_by_id = AsyncMock(return_value=agent_model)
        mock_outbox_cls.return_value.enqueue = AsyncMock()

        await worker.handle_event(event, session)
        completed = mock_outbox_cls.return_value.enqueue.await_args_list[1].kwargs
        assert completed["event_type"] == "agent.execution.completed"

    # 2. 401 Auth failure -> non-retryable terminal failure without secret leak
    execution_model.status = "pending"
    err_resp = MagicMock(status_code=401)
    with (
        patch("app.workers.agent_worker.ExecutionRepository") as mock_exec_cls,
        patch("app.workers.agent_worker.AgentRepository") as mock_agent_cls,
        patch("app.workers.agent_worker.OutboxRepository") as mock_outbox_cls,
        patch(
            "app.agents.providers.gemini_provider.httpx.AsyncClient",
            return_value=_mock_httpx_client(err_resp),
        ),
    ):
        mock_exec_cls.return_value.get_by_id = AsyncMock(return_value=execution_model)
        mock_exec_cls.return_value.update = AsyncMock()
        mock_agent_cls.return_value.get_by_id = AsyncMock(return_value=agent_model)
        mock_outbox_cls.return_value.enqueue = AsyncMock()

        await worker.handle_event(event, session)
        failed = mock_outbox_cls.return_value.enqueue.await_args_list[1].kwargs
        assert failed["event_type"] == "agent.execution.failed"
        assert "AIza-audit-secret-key" not in str(failed["payload"])
