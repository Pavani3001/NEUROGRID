"""Mocked unit tests for Milestone 20D Elasticsearch + Multi-Agent workflow integration."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.agents import (
    AgentEngine,
    AgentOutput,
    AgentResult,
    EngineAgentExecutor,
)
from app.core.config import Settings
from app.events import AgentTaskAssignedPayload, EventEnvelope
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.orchestration import (
    AgentFinding,
    CollaborationService,
    EvidenceEvaluator,
    EvidenceReference,
    WorkflowCoordinator,
)
from app.services.elasticsearch_index_service import SearchHit, SearchResponse
from app.workers.runner import build_agent_worker


def _sample_event(task_id: uuid.UUID, exec_id: uuid.UUID, agent_id: uuid.UUID) -> EventEnvelope[AgentTaskAssignedPayload]:
    return EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="coordinator",
        payload=AgentTaskAssignedPayload(
            agent_id=agent_id,
            agent_name="researcher",
            agent_role="researcher",
            model_provider="gemini",
            model_name="gemini-flash-lite-latest",
            input_data={},
        ),
    )


@pytest.mark.asyncio
async def test_engine_executor_retrieves_task_scoped_findings_and_projects_output() -> None:
    """Authorized agents retrieve task-scoped ES context and project deterministic findings."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    agent_model = Agent(
        id=agent_id,
        name="es-researcher",
        role="researcher",
        system_prompt="Analyze carefully.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={"task_title": "Inspect outbox reliability"},
    )

    mock_engine = MagicMock(spec=AgentEngine)
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="Outbox is transactional.", confidence=0.9),
            confidence=0.9,
            duration_ms=12.5,
        )
    )

    mock_index = MagicMock()
    mock_index.search = AsyncMock(
        return_value=SearchResponse(
            total=1,
            offset=0,
            limit=5,
            hits=[
                SearchHit(
                    id="hit-1",
                    score=1.2,
                    source={
                        "title": "Prior Finding",
                        "content": "Previous step checked Neon.",
                        "source": "agent_execution",
                    },
                )
            ],
        )
    )
    mock_index.index_finding = AsyncMock(return_value=True)

    mock_vector = MagicMock()
    mock_vector.hybrid_search = AsyncMock(
        return_value=SearchResponse(total=0, offset=0, limit=5, hits=[])
    )
    mock_vector.index_vector_document = AsyncMock(return_value=True)

    mock_embed = MagicMock()
    mock_embed.embed_text = AsyncMock(return_value=[0.1] * 1536)

    executor = EngineAgentExecutor(
        mock_engine,
        index_service=mock_index,
        vector_service=mock_vector,
        embedding_provider=mock_embed,
    )
    output = await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=agent_model,
    )

    assert output["summary"] == "Outbox is transactional."
    # Verify task_id filter was enforced on ES search
    for call in mock_index.search.await_args_list:
        assert call.kwargs["filters"] == {"task_id": str(task_id)}
    # Verify retrieved context was passed in input_data safely
    passed_ctx = mock_engine.execute.await_args.args[1]
    assert len(passed_ctx.input_data["retrieved_prior_findings"]) == 1
    assert passed_ctx.input_data["retrieved_prior_findings"][0]["unverified_reference"] is True
    # Verify deterministic indexing
    assert mock_index.index_finding.await_args.args[0].finding_id == exec_id
    assert mock_vector.index_vector_document.await_args.args[0].doc_id == exec_id


@pytest.mark.asyncio
async def test_engine_executor_skips_retrieval_for_unauthorized_capability_and_degrades_safely() -> None:
    """Agents without research/analysis/verification skip retrieval; ES outages never fail execution."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    summarizer = Agent(
        id=agent_id,
        name="summarizer-only",
        role="summarizer",
        system_prompt="Summarize.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["summarization"]},
        is_active=True,
    )
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="pending",
        input_data={"task_title": "Summarize"},
    )

    mock_engine = MagicMock(spec=AgentEngine)
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="Summary done."),
            duration_ms=10.0,
        )
    )

    mock_index = MagicMock()
    mock_index.search = AsyncMock(side_effect=RuntimeError("ES down"))
    mock_index.index_finding = AsyncMock(side_effect=RuntimeError("ES down"))

    executor = EngineAgentExecutor(mock_engine, index_service=mock_index)
    output = await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=summarizer,
    )
    assert output["summary"] == "Summary done."
    mock_index.search.assert_not_awaited()


@pytest.mark.asyncio
async def test_collaboration_record_finding_projects_to_es_and_degrades_on_es_error() -> None:
    """CollaborationService persists to Neon first and treats ES projection errors as non-fatal."""
    settings = Settings(_env_file=None)
    coord = WorkflowCoordinator(settings)

    mock_index = MagicMock()
    mock_index.index_finding = AsyncMock(side_effect=RuntimeError("ES outage"))
    mock_index.index_evidence = AsyncMock(return_value=True)

    collab = CollaborationService(coord, settings, index_service=mock_index)

    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    exec_record = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="completed",
        input_data={},
        output_data={},
    )
    session = AsyncMock()
    session.flush = AsyncMock()

    finding = AgentFinding(
        task_id=task_id,
        execution_id=exec_id,
        agent_id=agent_id,
        correlation_id=uuid.uuid4(),
        conclusion="Neon persisted this finding.",
        evidence_refs=[
            EvidenceReference(source_type="code", provenance="coordinator.py")
        ],
    )

    with pytest.MonkeyPatch.context() as mp:
        repo_mock = MagicMock()
        repo_mock.get_by_id = AsyncMock(return_value=exec_record)
        repo_mock.update = AsyncMock()
        mp.setattr(
            "app.orchestration.collaboration.ExecutionRepository",
            lambda _s: repo_mock,
        )
        recorded = await collab.record_finding(finding, session)

    assert recorded is True
    repo_mock.update.assert_awaited_once()
    mock_index.index_finding.assert_awaited_once()


def test_runner_build_agent_worker_wires_elasticsearch_when_started() -> None:
    """build_agent_worker injects ES services into EngineAgentExecutor when es_manager is started."""
    settings = Settings(
        _env_file=None,
        LLM_PROVIDER="gemini",
        LLM_API_KEY="AIza-test",
        LLM_MODEL="gemini-flash-lite-latest",
        LLM_EMBEDDING_DIMENSION=1536,
    )
    es_mgr = MagicMock()
    es_mgr.is_started = True
    worker = build_agent_worker(
        settings=settings,
        session_factory=MagicMock(),
        producer=MagicMock(),
        es_manager=es_mgr,
    )
    assert isinstance(worker.executor, EngineAgentExecutor)
    assert worker.executor._index_service is not None
    assert worker.executor._vector_service is not None
    assert worker.executor._embedding_provider is not None
