"""Unit tests for workflow validation, topological planning, concurrency limits, and DB prep."""

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from app.models.agent import Agent
from app.models.workflow import Workflow
from app.orchestration import (
    WorkflowAgent,
    WorkflowDefinition,
    WorkflowDependency,
    WorkflowLimits,
    WorkflowPlanner,
    WorkflowStep,
    WorkflowValidationError,
    WorkflowValidator,
    prepare_execution_records,
    workflow_definition_from_model,
)
from app.repositories.execution_repository import ExecutionRepository


def _agent(name: str, *caps: str, enabled: bool = True) -> WorkflowAgent:
    return WorkflowAgent(
        agent_id=uuid.uuid4(),
        name=name,
        role=name,
        capabilities=list(caps),
        enabled=enabled,
    )


def _step(
    step_id: str,
    agent: WorkflowAgent,
    *caps: str,
    deps: list[str] | None = None,
) -> WorkflowStep:
    return WorkflowStep(
        step_id=step_id,
        name=f"Step {step_id}",
        agent_id=agent.agent_id,
        required_capabilities=list(caps),
        dependencies=[WorkflowDependency(depends_on_step_id=d) for d in (deps or [])],
    )


def test_valid_dag_parallel_sequential_concurrency_and_determinism() -> None:
    """Planner builds deterministic, topologically ordered, concurrency-bounded ExecutionPlan."""
    a1 = _agent("researcher", "research")
    a2 = _agent("analyst", "analysis")
    a3 = _agent("verifier", "verification")

    # 3 independent root steps (r1, r2, r3), then sequential s4 -> s5
    wf = WorkflowDefinition(
        workflow_id=uuid.uuid4(),
        name="audit-workflow",
        agents=[a1, a2, a3],
        steps=[
            _step("r1", a1, "research"),
            _step("r2", a1, "research"),
            _step("r3", a2, "analysis"),
            _step("s4", a2, "analysis", deps=["r1", "r2"]),
            _step("s5", a3, "verification", deps=["s4", "r3"]),
        ],
        limits=WorkflowLimits(max_steps=10, max_concurrency=2),
    )

    task_id = uuid.uuid4()
    corr_id = uuid.uuid4()
    planner = WorkflowPlanner()

    plan1 = planner.build_execution_plan(wf, task_id=task_id, correlation_id=corr_id)
    plan2 = planner.build_execution_plan(wf, task_id=task_id, correlation_id=corr_id)

    assert plan1.plan_id == plan2.plan_id
    assert plan1.ordered_step_ids == plan2.ordered_step_ids
    assert [t.planned_task_id for s in plan1.stages for t in s] == [
        t.planned_task_id for s in plan2.stages for t in s
    ]

    # Wave 1 (r1, r2, r3) chunked by max_concurrency=2 -> stages [r1, r2], [r3], [s4], [s5]
    assert [[t.step_id for t in stage] for stage in plan1.stages] == [
        ["r1", "r2"],
        ["r3"],
        ["s4"],
        ["s5"],
    ]
    assert all(len(stage) <= 2 for stage in plan1.stages)
    assert all(t.correlation_id == corr_id for s in plan1.stages for t in s)


def test_validation_rejects_invalid_agent_duplicates_missing_and_cycles() -> None:
    """Validator rejects unknown/disabled agents, duplicate steps, missing deps, and cycles."""
    a1 = _agent("researcher", "research")
    disabled = _agent("disabled", "analysis", enabled=False)
    validator = WorkflowValidator()

    # Unknown agent
    with pytest.raises(WorkflowValidationError, match="unknown agent_id"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="bad-agent",
                agents=[a1],
                steps=[
                    WorkflowStep(
                        step_id="s1",
                        name="S1",
                        agent_id=uuid.uuid4(),
                        required_capabilities=[],
                    )
                ],
            )
        )

    # Disabled agent
    with pytest.raises(WorkflowValidationError, match="disabled agent"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="disabled-agent",
                agents=[disabled],
                steps=[_step("s1", disabled, "analysis")],
            )
        )

    # Missing agent capability
    with pytest.raises(WorkflowValidationError, match="lacks required capabilities"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="bad-cap",
                agents=[a1],
                steps=[_step("s1", a1, "engineering")],
            )
        )

    # Duplicate steps
    with pytest.raises(WorkflowValidationError, match="Duplicate step_id"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="dup-steps",
                agents=[a1],
                steps=[_step("s1", a1), _step("s1", a1)],
            )
        )

    # Missing dependency
    with pytest.raises(WorkflowValidationError, match="missing step"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="missing-dep",
                agents=[a1],
                steps=[_step("s1", a1, deps=["nonexistent"])],
            )
        )

    # Circular dependency (A -> B -> A)
    with pytest.raises(WorkflowValidationError, match="circular"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="cycle",
                agents=[a1],
                steps=[
                    _step("a", a1, deps=["b"]),
                    _step("b", a1, deps=["a"]),
                ],
            )
        )


def test_empty_and_oversized_workflows_rejected() -> None:
    """Empty steps and workflows exceeding max_steps are rejected."""
    a1 = _agent("researcher", "research")
    with pytest.raises(ValidationError):
        WorkflowDefinition(
            workflow_id=uuid.uuid4(),
            name="empty",
            agents=[a1],
            steps=[],
        )

    validator = WorkflowValidator()
    with pytest.raises(WorkflowValidationError, match="exceeding max_steps"):
        validator.validate(
            WorkflowDefinition(
                workflow_id=uuid.uuid4(),
                name="oversized",
                agents=[a1],
                steps=[_step("s1", a1), _step("s2", a1), _step("s3", a1)],
                limits=WorkflowLimits(max_steps=2, max_concurrency=2),
            )
        )


@pytest.mark.asyncio
async def test_database_model_conversion_and_execution_preparation() -> None:
    """Workflow SQLAlchemy model converts to WorkflowDefinition and prepares AgentExecutions."""
    agent_id = uuid.uuid4()
    wf_id = uuid.uuid4()
    task_id = uuid.uuid4()

    db_agent = Agent(
        id=agent_id,
        name="planner-agent",
        role="planner",
        system_prompt="Plan.",
        model_provider="openai",
        model_name="gpt-4o",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    db_workflow = Workflow(
        id=wf_id,
        name="research-wf",
        description="DB workflow",
        status="active",
        configuration={
            "steps": [
                {
                    "step_id": "gather",
                    "name": "Gather Info",
                    "agent_id": str(agent_id),
                    "required_capabilities": ["research"],
                }
            ],
            "limits": {"max_steps": 10, "max_concurrency": 3},
        },
    )

    wf_def = workflow_definition_from_model(db_workflow, [db_agent])
    plan = WorkflowPlanner().build_execution_plan(wf_def, task_id=task_id)

    mock_session = AsyncMock()
    mock_session.add = MagicMock()
    repo = ExecutionRepository(mock_session)

    records = await prepare_execution_records(plan, execution_repo=repo)
    assert len(records) == 1
    assert records[0].task_id == task_id
    assert records[0].workflow_id == wf_id
    assert records[0].agent_id == agent_id
    assert records[0].status == "pending"
    mock_session.add.assert_called_once()
