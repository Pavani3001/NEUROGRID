"""Unit tests for the capability-gated agent tool execution framework."""

import asyncio
import uuid

import pytest
from pydantic import BaseModel

from app.agents import (
    AgentDefinition,
    AgentEngine,
    BaseTool,
    CalculatorTool,
    DuplicateToolError,
    ToolDisabledError,
    ToolExecutionContext,
    ToolExecutor,
    ToolRegistry,
    UnknownToolError,
    create_default_registry,
    create_default_tool_registry,
)
from app.core.config import Settings


class _SlowInput(BaseModel):
    value: str


class _SlowOutput(BaseModel):
    value: str


class _SlowTool(BaseTool[_SlowInput, _SlowOutput]):
    name = "slow_tool"
    description = "Sleeps longer than timeout."
    input_schema = _SlowInput
    output_schema = _SlowOutput
    required_capabilities = ("analysis",)
    timeout_seconds = 0.02
    enabled = True

    async def run(self, validated_input: _SlowInput) -> _SlowOutput:
        await asyncio.sleep(0.2)
        return _SlowOutput(value=validated_input.value)


class _BrokenOutputTool(BaseTool[_SlowInput, _SlowOutput]):
    name = "broken_output_tool"
    description = "Returns invalid output shape."
    input_schema = _SlowInput
    output_schema = _SlowOutput
    required_capabilities = ("analysis",)
    timeout_seconds = 1.0
    enabled = True

    async def run(self, validated_input: _SlowInput) -> _SlowOutput:
        return {"wrong_field": 123}  # type: ignore[return-value]


def _ctx(*caps: str) -> ToolExecutionContext:
    return ToolExecutionContext(
        execution_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        agent_capabilities=list(caps),
    )


def test_tool_registry_registration_duplicates_and_disabled() -> None:
    """Registry rejects duplicate names, unknown tools, and disabled tools."""
    reg = create_default_tool_registry()
    assert len(reg.list_tools()) == 3

    with pytest.raises(DuplicateToolError):
        reg.register(CalculatorTool())

    with pytest.raises(UnknownToolError):
        reg.get("does_not_exist")

    disabled_tool = _SlowTool()
    disabled_tool.name = "disabled_tool"
    disabled_tool.enabled = False
    reg.register(disabled_tool)

    with pytest.raises(ToolDisabledError):
        reg.get("disabled_tool")
    assert all(t.name != "disabled_tool" for t in reg.list_tools())


@pytest.mark.asyncio
async def test_builtin_tools_execution_and_correlation_ids() -> None:
    """Built-in text_analysis, json_extraction, and calculator tools execute deterministically."""
    reg = create_default_tool_registry()
    executor = ToolExecutor(reg)

    ctx_analysis = _ctx("analysis")
    res_text = await executor.execute(
        "text_analysis",
        {"text": "Hello world. Second sentence!"},
        ctx_analysis,
    )
    assert res_text.status == "completed"
    assert res_text.execution_id == ctx_analysis.execution_id
    assert res_text.correlation_id == ctx_analysis.correlation_id
    assert res_text.output == {
        "char_count": 29,
        "word_count": 4,
        "line_count": 1,
        "sentence_count": 2,
    }

    ctx_research = _ctx("research")
    res_json = await executor.execute(
        "json_extraction",
        {"raw_text": '```json\n{"status": "ok", "count": 2}\n```'},
        ctx_research,
    )
    assert res_json.status == "completed"
    assert res_json.output == {"extracted": {"status": "ok", "count": 2}}

    ctx_cost = _ctx("cost_estimation")
    res_calc = await executor.execute(
        "calculator",
        {"expression": "(10 + 5) * 2 / 3"},
        ctx_cost,
    )
    assert res_calc.status == "completed"
    assert res_calc.output is not None
    assert res_calc.output["result"] == pytest.approx(10.0)


@pytest.mark.asyncio
async def test_capability_authorization_and_schema_validation() -> None:
    """Unauthorized agents and invalid inputs/outputs fail safely."""
    reg = create_default_tool_registry()
    reg.register(_BrokenOutputTool())
    executor = ToolExecutor(reg)

    # Unauthorized capability
    res_unauth = await executor.execute(
        "calculator",
        {"expression": "1 + 1"},
        _ctx("summarization"),
    )
    assert res_unauth.status == "failed"
    assert res_unauth.error is not None
    assert res_unauth.error.error_type == "ToolAuthorizationError"

    # Invalid input schema
    res_bad_in = await executor.execute(
        "calculator",
        {"wrong_key": "1 + 1"},
        _ctx("cost_estimation"),
    )
    assert res_bad_in.status == "failed"
    assert res_bad_in.error is not None
    assert res_bad_in.error.error_type == "InputValidationError"

    # Invalid output schema
    res_bad_out = await executor.execute(
        "broken_output_tool",
        {"value": "abc"},
        _ctx("analysis"),
    )
    assert res_bad_out.status == "failed"
    assert res_bad_out.error is not None
    assert res_bad_out.error.error_type == "OutputValidationError"


@pytest.mark.asyncio
async def test_calculator_blocks_arbitrary_code_and_unsafe_expressions() -> None:
    """Calculator rejects code injection, function calls, huge exponents, and division by zero."""
    executor = ToolExecutor(create_default_tool_registry())
    ctx = _ctx("cost_estimation")

    for bad_expr in (
        "__import__('os').system('echo pwned')",
        "open('/etc/passwd').read()",
        "2 ** 10000",
        "10 / 0",
        "True + 1",
    ):
        res = await executor.execute("calculator", {"expression": bad_expr}, ctx)
        assert res.status == "failed"
        assert res.output is None
        assert res.error is not None


@pytest.mark.asyncio
async def test_tool_timeout_and_agent_engine_authorized_tools() -> None:
    """Slow tools time out cleanly; AgentEngine exposes only authorized tools."""
    reg = create_default_tool_registry()
    reg.register(_SlowTool())
    executor = ToolExecutor(reg)

    res_to = await executor.execute("slow_tool", {"value": "x"}, _ctx("analysis"))
    assert res_to.status == "failed"
    assert res_to.error is not None
    assert res_to.error.error_type == "ToolTimeout"
    assert res_to.error.retryable is True

    engine = AgentEngine(
        create_default_registry(),
        Settings(_env_file=None),
        tool_executor=executor,
    )
    defn = AgentDefinition(
        agent_id=uuid.uuid4(),
        name="cost-agent",
        role="estimator",
        system_prompt="Estimate costs.",
        provider_name="openai",
        capabilities=["cost_estimation"],
    )
    authorized = engine.get_authorized_tools(defn)
    assert [t.name for t in authorized] == ["calculator"]
