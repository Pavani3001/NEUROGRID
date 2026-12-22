"""Mocked unit tests for AgentDefinition, CapabilityRegistry, AgentEngine, and DB conversion."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.agents import (
    AgentDefinition,
    AgentEngine,
    AgentExecutionContext,
    AgentOutput,
    LLMResponse,
    ProviderRegistry,
    ProviderResponseError,
    agent_definition_from_model,
    create_default_capability_registry,
    create_default_registry,
)
from app.core.config import Settings
from app.models.agent import Agent


def _sample_definition(**overrides) -> AgentDefinition:
    data = dict(
        agent_id=uuid.uuid4(),
        name="risk-analyst",
        role="analyst",
        description="Assesses operational risks.",
        system_prompt="You are a careful risk analyst.",
        provider_name="openai",
        model_name="gpt-4o-mini",
        capabilities=["analysis", "risk_assessment"],
        enabled=True,
        configuration={"temperature": 0.1},
    )
    data.update(overrides)
    return AgentDefinition(**data)


def _sample_context(**overrides) -> AgentExecutionContext:
    data = dict(
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        task_title="Review Kafka DLQ spike",
        task_description="Inspect recent failures.",
        input_data={"topic": "neurogrid.events.dlq"},
        timeout_seconds=5.0,
    )
    data.update(overrides)
    return AgentExecutionContext(**data)


def test_capability_registry_and_definition_validation() -> None:
    """Capabilities and sensitive config keys are validated strictly."""
    cap_reg = create_default_capability_registry()
    for name in (
        "research",
        "analysis",
        "engineering",
        "cost_estimation",
        "risk_assessment",
        "verification",
        "summarization",
    ):
        assert cap_reg.is_valid(name) is True

    defn = _sample_definition(capabilities=["Research", "analysis", "research"])
    assert defn.capabilities == ["research", "analysis"]

    with pytest.raises(ValueError, match="Unsupported agent capability"):
        _sample_definition(capabilities=["execute_arbitrary_shell"])

    with pytest.raises(ValueError, match="Forbidden sensitive key"):
        _sample_definition(configuration={"nested": {"api_key": "sk-secret"}})


def test_agent_definition_from_sqlalchemy_model() -> None:
    """Agent SQLAlchemy model converts cleanly into a validated AgentDefinition."""
    agent_id = uuid.uuid4()
    db_agent = Agent(
        id=agent_id,
        name="cost-estimator",
        description="Estimates cloud costs.",
        role="estimator",
        system_prompt="Estimate costs accurately.",
        model_provider="openai",
        model_name="gpt-4o",
        configuration={"capabilities": ["cost_estimation", "summarization"], "tier": "dev"},
        is_active=True,
    )
    defn = agent_definition_from_model(db_agent)
    assert defn.agent_id == agent_id
    assert defn.name == "cost-estimator"
    assert defn.provider_name == "openai"
    assert defn.model_name == "gpt-4o"
    assert defn.capabilities == ["cost_estimation", "summarization"]
    assert defn.enabled is True


@pytest.mark.asyncio
async def test_agent_engine_text_and_structured_execution_without_fabrication() -> None:
    """Successful text and structured executions capture tokens/duration and never fabricate confidence."""
    mock_provider = MagicMock()
    mock_provider.generate_text = AsyncMock(
        return_value=LLMResponse(
            content="No critical risks detected.",
            model="gpt-4o-mini",
            provider="openai",
            usage={"prompt_tokens": 12, "completion_tokens": 6, "total_tokens": 18},
        )
    )
    mock_provider.generate_structured = AsyncMock(
        return_value=AgentOutput(
            summary="Structured analysis complete.",
            findings=[{"issue": "none"}],
            confidence=0.88,
            evidence_refs=["finding-1"],
        )
    )

    registry = ProviderRegistry()
    registry.register("openai", lambda _s: mock_provider)
    engine = AgentEngine(registry, Settings(_env_file=None))

    defn = _sample_definition()
    ctx = _sample_context()

    # Text execution: confidence and evidence_refs must NOT be fabricated
    res_text = await engine.execute(defn, ctx, structured=False)
    assert res_text.status == "completed"
    assert res_text.output is not None
    assert res_text.output.summary == "No critical risks detected."
    assert res_text.confidence is None
    assert res_text.evidence_refs == []
    assert res_text.token_usage == {
        "prompt_tokens": 12,
        "completion_tokens": 6,
        "total_tokens": 18,
    }
    assert res_text.duration_ms >= 0.0

    # Structured execution: preserves validated confidence & evidence_refs
    res_struct = await engine.execute(defn, ctx, structured=True)
    assert res_struct.status == "completed"
    assert res_struct.confidence == 0.88
    assert res_struct.evidence_refs == ["finding-1"]


@pytest.mark.asyncio
async def test_agent_engine_unknown_provider_disabled_failure_and_timeout() -> None:
    """Unknown provider, disabled agent, provider errors, and timeouts return failed AgentResult."""
    engine = AgentEngine(create_default_registry(), Settings(_env_file=None))
    ctx = _sample_context(timeout_seconds=0.02)

    # 1. Disabled agent
    res_disabled = await engine.execute(_sample_definition(enabled=False), ctx)
    assert res_disabled.status == "failed"
    assert res_disabled.error is not None
    assert res_disabled.error.error_type == "AgentDisabled"
    assert res_disabled.error.retryable is False

    # 2. Unknown provider
    res_unknown = await engine.execute(
        _sample_definition(provider_name="unknown-llm"), ctx
    )
    assert res_unknown.status == "failed"
    assert res_unknown.error is not None
    assert res_unknown.error.error_type == "UnknownProviderError"

    # 3. Provider failure
    failing_provider = MagicMock()
    failing_provider.generate_text = AsyncMock(
        side_effect=ProviderResponseError("upstream 503")
    )
    reg = ProviderRegistry()
    reg.register("openai", lambda _s: failing_provider)
    eng_fail = AgentEngine(reg, Settings(_env_file=None))
    res_fail = await eng_fail.execute(_sample_definition(), ctx)
    assert res_fail.status == "failed"
    assert res_fail.output is None
    assert res_fail.error is not None
    assert res_fail.error.retryable is True

    # 4. Timeout
    async def _slow_call(_req):
        await asyncio.sleep(0.2)
        return LLMResponse(content="too late", model="m", provider="openai")

    slow_provider = MagicMock()
    slow_provider.generate_text = AsyncMock(side_effect=_slow_call)
    reg_slow = ProviderRegistry()
    reg_slow.register("openai", lambda _s: slow_provider)
    eng_slow = AgentEngine(reg_slow, Settings(_env_file=None))
    res_timeout = await eng_slow.execute(_sample_definition(), ctx)
    assert res_timeout.status == "failed"
    assert res_timeout.error is not None
    assert res_timeout.error.error_type == "ExecutionTimeout"
    assert res_timeout.error.retryable is True
