"""Regression tests for Researcher-to-Reviewer context handoff and budget-aware preservation."""

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.agents.engine_executor import (
    _MAX_ITEM_CONTENT_CHARS,
    _MAX_PRIOR_FINDINGS_TOTAL_CHARS,
    EngineAgentExecutor,
)
from app.agents.results import AgentOutput, AgentResult
from app.events import AgentTaskAssignedPayload, EventEnvelope
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.services.elasticsearch_index_service import SearchHit, SearchResponse


def _sample_event(
    task_id: uuid.UUID, exec_id: uuid.UUID, agent_id: uuid.UUID
) -> EventEnvelope[AgentTaskAssignedPayload]:
    return EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=task_id,
        execution_id=exec_id,
        correlation_id=uuid.uuid4(),
        source="test",
        payload=AgentTaskAssignedPayload(
            agent_id=agent_id,
            agent_name="Reviewer Agent",
            agent_role="reviewer",
            model_provider="gemini",
            model_name="gemini-flash-lite-latest",
            input_data={"task_title": "Analyze AI-driven multi-agent decision intelligence"},
        ),
    )


def _reviewer_agent(agent_id: uuid.UUID) -> Agent:
    return Agent(
        id=agent_id,
        name="Reviewer Agent",
        role="reviewer",
        system_prompt="Review prior findings thoroughly.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["analysis", "verification"]},
        is_active=True,
    )


def _long_researcher_summary() -> str:
    return (
        "### Research Summary\n"
        "This investigation explores AI-driven multi-agent decision intelligence systems, "
        "combining specialized LLM agents with collaborative workflows.\n\n"
        "### Key Findings\n"
        "1. Decentralized Autonomy and Specialization: Multi-agent systems break down "
        "monolithic tasks into modular roles such as Researcher and Reviewer.\n"
        "2. Emergent Collaboration Protocols: Consensus and debate improve decision quality.\n\n"
        "### Supporting Evidence\n"
        "- Industry frameworks (AutoGen, CrewAI, LangGraph) validate DAG orchestration.\n"
        "- Multi-agent critique loops reduce factual synthesis errors.\n\n"
        "### Risks and Limitations\n"
        "- Coordination overhead, cascading failures, and stochastic non-determinism.\n\n"
        "### Recommendations\n"
        "- Implement strict JSON state contracts, HITL checkpoints, and immutable audit logs.\n\n"
        "### Confidence Level\n"
        "- High (based on established agentic design patterns and failure-mode evidence)."
    )


@pytest.mark.asyncio
async def test_reviewer_receives_complete_long_researcher_summary() -> None:
    """A 1,000-3,500+ char Researcher summary must reach the Reviewer untruncated."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    full_summary = _long_researcher_summary() + ("\n\n" + "Detailed benchmark note. " * 60)
    assert len(full_summary) > 2000

    mock_engine = MagicMock()
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="APPROVED: Complete evidence verified."),
            duration_ms=42.0,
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
                    index="neurogrid-findings-v1",
                    id="research-exec-1",
                    score=1.0,
                    source={
                        "title": full_summary[:300],
                        "content": full_summary,
                        "source": "agent_execution",
                        "task_id": str(task_id),
                    },
                )
            ],
        )
    )
    mock_index.index_finding = AsyncMock(return_value=True)

    executor = EngineAgentExecutor(mock_engine, index_service=mock_index)
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="running",
        input_data={"task_title": "Analyze AI-driven multi-agent decision intelligence"},
        created_at=datetime.now(timezone.utc),
    )

    await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=_reviewer_agent(agent_id),
    )

    passed_ctx = mock_engine.execute.await_args.args[1]
    prior = passed_ctx.input_data["retrieved_prior_findings"]
    assert len(prior) == 1
    item = prior[0]
    assert item["content"] == full_summary
    assert "### Recommendations" in item["content"]
    assert "### Confidence Level" in item["content"]
    assert item["truncated"] is False
    assert item["summarized"] is False
    assert item["original_chars"] == len(full_summary)
    assert item["included_chars"] == len(full_summary)
    assert item["unverified_reference"] is True
    assert mock_index.search.await_args.kwargs["filters"] == {"task_id": str(task_id)}


@pytest.mark.asyncio
async def test_multiple_findings_preserved_within_budget() -> None:
    """Multiple prior findings are all forwarded cleanly within total budget."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    hits = [
        SearchHit(
            index="neurogrid-findings-v1",
            id=f"finding-{i}",
            score=1.0 - (i * 0.1),
            source={
                "title": f"Finding {i}",
                "content": f"### Finding {i}\n" + _long_researcher_summary(),
                "source": "agent_execution",
                "task_id": str(task_id),
            },
        )
        for i in range(5)
    ]

    mock_engine = MagicMock()
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="Reviewed 5 findings."),
            duration_ms=25.0,
        )
    )

    mock_index = MagicMock()
    mock_index.search = AsyncMock(
        return_value=SearchResponse(total=5, offset=0, limit=5, hits=hits)
    )
    mock_index.index_finding = AsyncMock(return_value=True)

    executor = EngineAgentExecutor(mock_engine, index_service=mock_index)
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="running",
        input_data={"task_title": "Multi-finding review"},
        created_at=datetime.now(timezone.utc),
    )

    await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=_reviewer_agent(agent_id),
    )

    prior = mock_engine.execute.await_args.args[1].input_data["retrieved_prior_findings"]
    assert len(prior) == 5
    total_chars = sum(len(item["content"]) for item in prior)
    assert total_chars <= _MAX_PRIOR_FINDINGS_TOTAL_CHARS
    for i, item in enumerate(prior):
        assert f"### Finding {i}" in item["content"]
        assert "### Confidence Level" in item["content"]
        assert item["truncated"] is False


@pytest.mark.asyncio
async def test_oversized_finding_uses_structured_compression_never_mid_word() -> None:
    """Content exceeding _MAX_ITEM_CONTENT_CHARS is loss-aware compressed across sections."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    huge_section = "Supporting observation with verifiable provenance. " * 120
    oversized = (
        "### Key Findings\n"
        + huge_section
        + "\n\n### Supporting Evidence\n"
        + huge_section
        + "\n\n### Risks and Limitations\n"
        + huge_section
        + "\n\n### Recommendations\n"
        "Enforce strict contracts and HITL review."
        "\n\n### Confidence Level\nHigh."
    )
    assert len(oversized) > _MAX_ITEM_CONTENT_CHARS

    mock_engine = MagicMock()
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="Reviewed compressed finding."),
            duration_ms=20.0,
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
                    index="neurogrid-findings-v1",
                    id="huge-finding",
                    score=1.0,
                    source={
                        "title": "Huge Finding",
                        "content": oversized,
                        "source": "agent_execution",
                        "task_id": str(task_id),
                    },
                )
            ],
        )
    )
    mock_index.index_finding = AsyncMock(return_value=True)

    executor = EngineAgentExecutor(mock_engine, index_service=mock_index)
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="running",
        input_data={"task_title": "Oversized review"},
        created_at=datetime.now(timezone.utc),
    )

    await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=_reviewer_agent(agent_id),
    )

    item = mock_engine.execute.await_args.args[1].input_data["retrieved_prior_findings"][0]
    assert item["truncated"] is True
    assert item["summarized"] is True
    assert item["original_chars"] == len(oversized)
    assert item["included_chars"] == len(item["content"]) <= _MAX_ITEM_CONTENT_CHARS
    # All major sections remain represented
    assert "### Key Findings" in item["content"]
    assert "### Supporting Evidence" in item["content"]
    assert "### Risks and Limitations" in item["content"]
    assert "### Recommendations" in item["content"]
    assert "### Confidence Level" in item["content"]


@pytest.mark.asyncio
async def test_elasticsearch_outage_falls_back_gracefully() -> None:
    """Reviewer still executes when Elasticsearch retrieval raises an exception."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()

    mock_engine = MagicMock()
    mock_engine.get_authorized_tools.return_value = []
    mock_engine.execute = AsyncMock(
        return_value=AgentResult(
            agent_id=agent_id,
            execution_id=exec_id,
            status="completed",
            output=AgentOutput(summary="Executed without ES."),
            duration_ms=15.0,
        )
    )

    mock_index = MagicMock()
    mock_index.search = AsyncMock(side_effect=RuntimeError("es_unavailable"))
    mock_index.index_finding = AsyncMock(side_effect=RuntimeError("es_unavailable"))

    executor = EngineAgentExecutor(mock_engine, index_service=mock_index)
    execution = AgentExecution(
        id=exec_id,
        task_id=task_id,
        agent_id=agent_id,
        status="running",
        input_data={"task_title": "ES outage test"},
        created_at=datetime.now(timezone.utc),
    )

    output = await executor.execute(
        _sample_event(task_id, exec_id, agent_id),
        execution,
        agent_model=_reviewer_agent(agent_id),
    )

    assert output["summary"] == "Executed without ES."
    assert output["retrieved_finding_ids"] == []
